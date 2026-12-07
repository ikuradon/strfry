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

                monitors.removeSubBefore(connId, subId, generation); // a REQ re-using a subId replaces it

                env.foreach_Event(txn, [&](auto &ev){
                    PackedEventView packed(ev.buf);
                    if (msg->sub.filterGroup.doesMatch(packed)) {
                        auto d = ReadRestrictor::policy().decide(packed, reader, msg->sub.usesReadGrant);
                        if (d.allowed) {
                            if (d.viaGrant) PrometheusMetrics::getInstance().privilegedReadEventsTotal.inc();
                            sendEvent(msg->sub, getEventJson(txn, decomp, ev.primaryKeyId));
                        }
                    }

                    return true;
                }, false, msg->sub.latestEventId + 1);

                msg->sub.latestEventId = latestEventId;

                if (!monitors.addSub(txn, std::move(msg->sub), latestEventId)) {
                    sendSubNoticeError(connId, subId, generation, std::string("too many concurrent REQs"));
                }
            } else if (auto msg = std::get_if<MsgReqMonitor::SetAuth>(&newMsg.msg)) {
                connIdToReader[msg->connId] = std::move(msg->reader);
            } else if (auto msg = std::get_if<MsgReqMonitor::RemoveSub>(&newMsg.msg)) {
                monitors.removeSubBefore(msg->connId, msg->subId, msg->beforeGen);
            } else if (auto msg = std::get_if<MsgReqMonitor::CloseConn>(&newMsg.msg)) {
                connIdToReader.erase(msg->connId);
                monitors.closeConn(msg->connId);
            } else if (std::get_if<MsgReqMonitor::DBChange>(&newMsg.msg)) {
                env.foreach_Event(txn, [&](auto &ev){
                    monitors.process(txn, ev, [&](RecipientList &&recipients, uint64_t levId){
                        PackedEventView packed(ev.buf);
                        const auto &pol = ReadRestrictor::policy();
                        if (pol.isRestricted(packed.kind())) {
                            RecipientList filteredRecipients;
                            for (auto &recipient : recipients) {
                                auto d = pol.decide(packed, getReader(recipient.connId), recipient.grantSub);
                                if (d.allowed) {
                                    if (d.viaGrant) PrometheusMetrics::getInstance().privilegedReadEventsTotal.inc();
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
            }
        }
    }
}
