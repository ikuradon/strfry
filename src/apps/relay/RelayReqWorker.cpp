#include "RelayServer.h"
#include "QueryScheduler.h"
#include "ReadRestrictor.h"


void RelayServer::runReqWorker(ThreadPool<MsgReqWorker>::Thread &thr) {
    Decompressor decomp;
    QueryScheduler queries;
    flat_hash_map<uint64_t, ReaderAuth> connIdToReader;
    const ReaderAuth noReader;

    // REQs that rely on the privileged-reader grant (Subscription::usesReadGrant)
    // while still in the initial scan: connId -> subId -> events sent only
    // because of the grant. Logged once, at EOSE or when the REQ ends before it.
    struct PrivilegedRead {
        std::string filterShape;
        uint64_t results = 0;
    };
    flat_hash_map<uint64_t, flat_hash_map<SubId, PrivilegedRead>> privilegedReads;

    auto getReader = [&](uint64_t connId) -> const ReaderAuth & {
        auto it = connIdToReader.find(connId);
        return it == connIdToReader.end() ? noReader : it->second;
    };

    auto auditPrivilegedRead = [&](uint64_t connId, const SubId &subId, std::string_view end) {
        auto f1 = privilegedReads.find(connId);
        if (f1 == privilegedReads.end()) return;
        auto f2 = f1->second.find(subId);
        if (f2 == f1->second.end()) return;

        // Fixed fields only: never content, tag values or recipient pubkeys.
        LI << "event=privileged_read conn=" << connId
           << " pubkey=" << to_hex(getReader(connId).pubkey.sv()).substr(0, 8)
           << " filters=\"" << f2->second.filterShape << "\""
           << " results=" << f2->second.results
           << " end=" << end;

        f1->second.erase(f2);
        if (f1->second.empty()) privilegedReads.erase(f1);
    };

    auto privilegedSubIds = [&](uint64_t connId) {
        std::vector<SubId> subIds;
        auto f1 = privilegedReads.find(connId);
        if (f1 != privilegedReads.end()) {
            for (auto &[subId, pr] : f1->second) subIds.push_back(subId);
        }
        return subIds;
    };

    queries.onEvent = [&](lmdb::txn &txn, const auto &sub, uint64_t levId, std::string_view eventPayload){
        if (sub.countOnly) return;
        auto ev = lookupEventByLevId(txn, levId);
        PackedEventView packed(ev.buf);
        auto &reader = getReader(sub.connId);
        bool privileged = sub.usesReadGrant && ReadRestrictor::isPrivilegedReader(reader);
        bool viaGrant = false;
        if (!ReadRestrictor::shouldSendToSubscriber(packed, reader.pubkey, privileged, &viaGrant)) {
            return; 
        }

        if (viaGrant) {
            privilegedReads[sub.connId][sub.subId].results++;
            PrometheusMetrics::getInstance().privilegedReadEventsTotal.inc();
        }
        
        sendEvent(sub.connId, sub.subId, decodeEventPayload(txn, decomp, eventPayload, nullptr, nullptr));
    };

    queries.onComplete = [&](lmdb::txn &, Subscription &sub, uint64_t total){
        if (sub.countOnly) {
            bool limited = false;

            if (total > cfg().relay__maxFilterLimitCount) {
                total = cfg().relay__maxFilterLimitCount;
                limited = true;
            }

            tao::json::value countBody = tao::json::value({
                { "count", total },
            });

            if (limited) countBody["limited"] = true;

            sendToConn(sub.connId, tao::json::to_string(tao::json::value::array({ "COUNT", sub.subId.str(), countBody })));
        } else {
            auditPrivilegedRead(sub.connId, sub.subId, "eose");
            PROM_INC_RELAY_MSG("EOSE");
            sendToConn(sub.connId, tao::json::to_string(tao::json::value::array({ "EOSE", sub.subId.str() })));
            tpReqMonitor.dispatch(sub.connId, MsgReqMonitor{MsgReqMonitor::NewSub{std::move(sub)}});
        }
    };

    while(1) {
        auto newMsgs = queries.running.empty() ? thr.inbox.pop_all() : thr.inbox.pop_all_no_wait();

        auto txn = env.txn_ro();

        for (auto &newMsg : newMsgs) {
            if (auto msg = std::get_if<MsgReqWorker::NewSub>(&newMsg.msg)) {
                auto connId = msg->sub.connId;

                auditPrivilegedRead(connId, msg->sub.subId, "replaced"); // REQ re-using a subId replaces it
                auto &reader = getReader(connId);
                if (!msg->sub.countOnly && ReadRestrictor::isPrivilegedReader(reader) && ReadRestrictor::filterGroupNeedsGrant(msg->sub.filterGroup, reader.pubkey)) {
                    msg->sub.usesReadGrant = true;
                    privilegedReads[connId][msg->sub.subId].filterShape = ReadRestrictor::describeFilterShape(msg->sub.filterGroup);
                    PrometheusMetrics::getInstance().privilegedReadReqsTotal.inc();
                }

                auto subId = msg->sub.subId;
                if (!queries.addSub(txn, std::move(msg->sub))) {
                    auditPrivilegedRead(connId, subId, "rejected");
                    sendNoticeError(connId, std::string("too many concurrent REQs"));
                }

                queries.process(txn);
            } else if (auto msg = std::get_if<MsgReqWorker::SetAuth>(&newMsg.msg)) {
                connIdToReader[msg->connId] = std::move(msg->reader);
            } else if (auto msg = std::get_if<MsgReqWorker::RemoveSub>(&newMsg.msg)) {
                auditPrivilegedRead(msg->connId, msg->subId, "close");
                queries.removeSub(msg->connId, msg->subId);
                tpReqMonitor.dispatch(msg->connId, MsgReqMonitor{MsgReqMonitor::RemoveSub{msg->connId, msg->subId}});
            } else if (auto msg = std::get_if<MsgReqWorker::CloseConn>(&newMsg.msg)) {
                for (auto &subId : privilegedSubIds(msg->connId)) auditPrivilegedRead(msg->connId, subId, "disconnect");
                connIdToReader.erase(msg->connId);
                queries.closeConn(msg->connId);
                tpReqMonitor.dispatch(msg->connId, MsgReqMonitor{MsgReqMonitor::CloseConn{msg->connId}});
            } else if (std::get_if<MsgReqWorker::ReadGrantCheck>(&newMsg.msg)) {
                // Config reloaded: close REQs whose grant was revoked. Those
                // that already reached EOSE are handled by the ReqMonitor.
                std::vector<uint64_t> connIds;
                for (auto &[connId, subs] : privilegedReads) {
                    if (!ReadRestrictor::isPrivilegedReader(getReader(connId))) connIds.push_back(connId);
                }
                for (auto connId : connIds) {
                    for (auto &subId : privilegedSubIds(connId)) {
                        queries.removeSub(connId, subId);
                        auditPrivilegedRead(connId, subId, "revoked");
                        sendClosed(connId, subId, "restricted: read grant revoked");
                    }
                }
            }
        }

        queries.process(txn);

        txn.abort();
    }
}
