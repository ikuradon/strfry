#include "RelayServer.h"

#include "ActiveMonitors.h"
#include "ReadRestrictor.h"



void RelayServer::runReqMonitor(ThreadPool<MsgReqMonitor>::Thread &thr) {
    auto dbChangeWatcher = hoytech::file_change_monitor(dbDir + "/data.mdb");

    dbChangeWatcher.setDebounce(100);

    dbChangeWatcher.run([&](){
        tpReqMonitor.dispatchToAll([]{ return MsgReqMonitor{MsgReqMonitor::DBChange{}}; });
    });


    Decompressor decomp;
    ActiveMonitors monitors;
    flat_hash_map<uint64_t, ReaderAuth> connIdToReader;
    const ReaderAuth noReader;
    ReadGrantTracker grants; // subscriptions relying on the privileged-reader grant

    auto getReader = [&](uint64_t connId) -> const ReaderAuth & {
        auto it = connIdToReader.find(connId);
        return it == connIdToReader.end() ? noReader : it->second;
    };

    auto revokeGrant = [&](uint64_t connId, const SubId &subId, uint64_t generation) {
        LI << "event=privileged_read_revoked conn=" << connId
           << " pubkey=" << to_hex(getReader(connId).pubkey.sv()).substr(0, 8);
        sendSubClosed(connId, subId, generation, "restricted: read grant revoked");
    };

    // Removes the monitor of (connId, subId) if older than beforeGen
    auto removeSub = [&](uint64_t connId, const SubId &subId, uint64_t beforeGen) {
        monitors.removeSubBefore(connId, subId, beforeGen);
        grants.remove(connId, subId, beforeGen);
    };

    uint64_t currEventId = MAX_U64;

    while (1) {
        auto newMsgs = thr.inbox.pop_all();

        auto txn = env.txn_ro();

        uint64_t latestEventId = getMostRecentLevId(txn);
        if (currEventId > latestEventId) currEventId = latestEventId;

        for (auto &newMsg : newMsgs) {
            if (auto msg = std::get_if<MsgReqMonitor::NewSub>(&newMsg.msg)) {
                auto connId = msg->sub.connId;
                auto subId = msg->sub.subId;
                auto generation = msg->sub.generation;
                auto &reader = getReader(connId);

                removeSub(connId, subId, generation); // a REQ re-using a subId replaces it

                if (msg->sub.usesReadGrant) {
                    // revoked by a reload between its grant decision and here?
                    if (!grants.admit(connId, subId, generation, msg->sub.grantPolicyVer, reader, *ReadRestrictor::policy())) {
                        revokeGrant(connId, subId, generation);
                        continue;
                    }
                }

                env.foreach_Event(txn, [&](auto &ev){
                    PackedEventView packed(ev.buf);
                    if (msg->sub.filterGroup.doesMatch(packed)) {
                        auto pol = ReadRestrictor::policy();
                        auto d = pol->decide(packed, reader, msg->sub.usesReadGrant);
                        if (d.allowed) {
                            if (d.viaGrant) PrometheusMetrics::getInstance().privilegedReadEventsTotal.inc();
                            sendEvent(msg->sub, getEventJson(txn, decomp, ev.primaryKeyId), pol->version, packed.kind(), d.involved);
                        }
                    }

                    return true;
                }, false, msg->sub.latestEventId + 1);

                msg->sub.latestEventId = latestEventId;

                if (!monitors.addSub(txn, std::move(msg->sub), latestEventId)) {
                    grants.remove(connId, subId);
                    sendSubNoticeError(connId, subId, generation, std::string("too many concurrent REQs"));
                }
            } else if (auto msg = std::get_if<MsgReqMonitor::SetAuth>(&newMsg.msg)) {
                connIdToReader[msg->connId] = std::move(msg->reader);
            } else if (auto msg = std::get_if<MsgReqMonitor::RemoveSub>(&newMsg.msg)) {
                removeSub(msg->connId, msg->subId, msg->beforeGen);
            } else if (auto msg = std::get_if<MsgReqMonitor::CloseConn>(&newMsg.msg)) {
                connIdToReader.erase(msg->connId);
                grants.closeConn(msg->connId);
                monitors.closeConn(msg->connId);
            } else if (std::get_if<MsgReqMonitor::DBChange>(&newMsg.msg)) {
                env.foreach_Event(txn, [&](auto &ev){
                    monitors.process(txn, ev, [&](RecipientList &&recipients, uint64_t levId){
                        PackedEventView packed(ev.buf);
                        auto pol = ReadRestrictor::policy(); // one snapshot for all recipients of this event
                        if (pol->isRestricted(packed.kind())) {
                            RecipientList filteredRecipients;
                            for (auto &recipient : recipients) {
                                bool grantSub = grants.uses(recipient.connId, recipient.subId, recipient.generation);
                                auto d = pol->decide(packed, getReader(recipient.connId), grantSub);
                                if (d.allowed) {
                                    if (d.viaGrant) PrometheusMetrics::getInstance().privilegedReadEventsTotal.inc();
                                    recipient.involved = d.involved;
                                    recipient.grantSub = grantSub;
                                    filteredRecipients.emplace_back(recipient);
                                }
                            }
                            if (!filteredRecipients.empty()) {
                                sendEventToBatch(std::move(filteredRecipients), std::string(getEventJson(txn, decomp, levId)), pol->version, packed.kind());
                            }
                        } else {
                            sendEventToBatch(std::move(recipients), std::string(getEventJson(txn, decomp, levId)), pol->version, packed.kind());
                        }
                    });
                    return true;
                }, false, currEventId + 1);

                currEventId = latestEventId;
            } else if (auto msg = std::get_if<MsgReqMonitor::ReadGrantCheck>(&newMsg.msg)) {
                // Config reloaded: close subscriptions whose grant this config
                // revoked, judged by the snapshot of that reload
                for (auto &[connId, subId, generation] : grants.onReload(msg->policy, getReader)) {
                    monitors.removeSub(connId, subId);
                    revokeGrant(connId, subId, generation);
                }
            }
        }
    }
}
