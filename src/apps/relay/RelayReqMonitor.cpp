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

    auto getReader = [&](uint64_t connId) -> const ReaderAuth & {
        auto it = connIdToReader.find(connId);
        return it == connIdToReader.end() ? noReader : it->second;
    };

    // Subscriptions relying on the privileged-reader grant (Subscription::usesReadGrant)
    flat_hash_map<uint64_t, flat_hash_set<SubId>> grantSubs;

    auto usesReadGrant = [&](uint64_t connId, const SubId &subId) {
        auto it = grantSubs.find(connId);
        return it != grantSubs.end() && it->second.contains(subId);
    };

    auto eraseGrantSub = [&](uint64_t connId, const SubId &subId) {
        auto it = grantSubs.find(connId);
        if (it == grantSubs.end()) return;
        it->second.erase(subId);
        if (it->second.empty()) grantSubs.erase(it);
    };

    auto mayRead = [&](const PackedEventView &packed, uint64_t connId, bool grant) {
        auto &reader = getReader(connId);
        bool viaGrant = false;
        bool ok = ReadRestrictor::shouldSendToSubscriber(packed, reader.pubkey, grant && ReadRestrictor::isPrivilegedReader(reader), &viaGrant);
        if (viaGrant) PrometheusMetrics::getInstance().privilegedReadEventsTotal.inc();
        return ok;
    };

    auto revokeGrant = [&](uint64_t connId, const SubId &subId) {
        LI << "event=privileged_read_revoked conn=" << connId
           << " pubkey=" << to_hex(getReader(connId).pubkey.sv()).substr(0, 8);
        sendClosed(connId, subId, "restricted: read grant revoked");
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

                eraseGrantSub(connId, msg->sub.subId); // a REQ re-using a subId replaces it

                if (msg->sub.usesReadGrant) {
                    if (!ReadRestrictor::isPrivilegedReader(getReader(connId))) {
                        monitors.removeSub(connId, msg->sub.subId);
                        revokeGrant(connId, msg->sub.subId); // revoked between EOSE and here
                        continue;
                    }
                    grantSubs[connId].insert(msg->sub.subId);
                }

                env.foreach_Event(txn, [&](auto &ev){
                    PackedEventView packed(ev.buf);
                    if (msg->sub.filterGroup.doesMatch(packed)) {
                        if (mayRead(packed, connId, msg->sub.usesReadGrant)) {
                            sendEvent(connId, msg->sub.subId, getEventJson(txn, decomp, ev.primaryKeyId));
                        }
                    }

                    return true;
                }, false, msg->sub.latestEventId + 1);

                msg->sub.latestEventId = latestEventId;

                auto subId = msg->sub.subId;
                if (!monitors.addSub(txn, std::move(msg->sub), latestEventId)) {
                    eraseGrantSub(connId, subId);
                    sendNoticeError(connId, std::string("too many concurrent REQs"));
                }
            } else if (auto msg = std::get_if<MsgReqMonitor::SetAuth>(&newMsg.msg)) {
                connIdToReader[msg->connId] = std::move(msg->reader);
            } else if (auto msg = std::get_if<MsgReqMonitor::RemoveSub>(&newMsg.msg)) {
                monitors.removeSub(msg->connId, msg->subId);
                eraseGrantSub(msg->connId, msg->subId);
            } else if (auto msg = std::get_if<MsgReqMonitor::CloseConn>(&newMsg.msg)) {
                connIdToReader.erase(msg->connId);
                grantSubs.erase(msg->connId);
                monitors.closeConn(msg->connId);
            } else if (std::get_if<MsgReqMonitor::DBChange>(&newMsg.msg)) {
                env.foreach_Event(txn, [&](auto &ev){
                    monitors.process(txn, ev, [&](RecipientList &&recipients, uint64_t levId){
                        PackedEventView packed(ev.buf);
                        if (ReadRestrictor::restrictedKinds().contains(packed.kind())) {
                            RecipientList filteredRecipients;
                            for (const auto &recipient : recipients) {
                                if (mayRead(packed, recipient.connId, usesReadGrant(recipient.connId, recipient.subId))) {
                                    filteredRecipients.emplace_back(recipient);
                                }
                            }
                            if (!filteredRecipients.empty()) {
                                sendEventToBatch(std::move(filteredRecipients), std::string(getEventJson(txn, decomp, levId)));
                            }
                        } else {
                            sendEventToBatch(std::move(recipients), std::string(getEventJson(txn, decomp, levId)));
                        }
                    });
                    return true;
                }, false, currEventId + 1);

                currEventId = latestEventId;
            } else if (std::get_if<MsgReqMonitor::ReadGrantCheck>(&newMsg.msg)) {
                // Config reloaded: close subscriptions whose grant was revoked
                std::vector<uint64_t> connIds;
                for (auto &[connId, subIds] : grantSubs) {
                    if (!ReadRestrictor::isPrivilegedReader(getReader(connId))) connIds.push_back(connId);
                }
                for (auto connId : connIds) {
                    for (auto &subId : grantSubs[connId]) {
                        monitors.removeSub(connId, subId);
                        revokeGrant(connId, subId);
                    }
                    grantSubs.erase(connId);
                }
            }
        }
    }
}
