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
        uint64_t generation;
        std::string filterShape;
        uint64_t results = 0;
    };
    flat_hash_map<uint64_t, flat_hash_map<SubId, PrivilegedRead>> privilegedReads;
    ReadGrantTracker grants; // the same REQs, for revocation on reload

    // COUNTs whose filters may match restricted kinds: only the events the
    // client may read are counted. connId -> subId -> (generation, count)
    flat_hash_map<uint64_t, flat_hash_map<SubId, std::pair<uint64_t, uint64_t>>> filteredCounts;

    auto getReader = [&](uint64_t connId) -> const ReaderAuth & {
        auto it = connIdToReader.find(connId);
        return it == connIdToReader.end() ? noReader : it->second;
    };

    // Logs and forgets the audit record of (connId, subId) if older than beforeGen
    auto auditPrivilegedRead = [&](uint64_t connId, const SubId &subId, std::string_view end, uint64_t beforeGen = MAX_U64) {
        auto f1 = privilegedReads.find(connId);
        if (f1 == privilegedReads.end()) return;
        auto f2 = f1->second.find(subId);
        if (f2 == f1->second.end() || f2->second.generation >= beforeGen) return;

        // Fixed fields only: never content, tag values or recipient pubkeys.
        LI << "event=privileged_read conn=" << connId
           << " pubkey=" << to_hex(getReader(connId).pubkey.sv()).substr(0, 8)
           << " filters=\"" << f2->second.filterShape << "\""
           << " results=" << f2->second.results
           << " end=" << end;

        f1->second.erase(f2);
        if (f1->second.empty()) privilegedReads.erase(f1);
    };

    auto eraseFilteredCount = [&](uint64_t connId, const SubId &subId) {
        auto f1 = filteredCounts.find(connId);
        if (f1 == filteredCounts.end()) return;
        f1->second.erase(subId);
        if (f1->second.empty()) filteredCounts.erase(f1);
    };

    auto findFilteredCount = [&](const Subscription &sub) -> uint64_t * {
        auto f1 = filteredCounts.find(sub.connId);
        if (f1 == filteredCounts.end()) return nullptr;
        auto f2 = f1->second.find(sub.subId);
        if (f2 == f1->second.end() || f2->second.first != sub.generation) return nullptr;
        return &f2->second.second;
    };

    queries.onEvent = [&](lmdb::txn &txn, const auto &sub, uint64_t levId, std::string_view eventPayload){
        if (sub.countOnly) {
            auto *count = findFilteredCount(sub);
            if (!count) return;
            auto ev = lookupEventByLevId(txn, levId);
            if (ReadRestrictor::policy()->decide(PackedEventView(ev.buf), getReader(sub.connId), false).allowed) (*count)++;
            return;
        }

        auto ev = lookupEventByLevId(txn, levId);
        PackedEventView packed(ev.buf);
        auto pol = ReadRestrictor::policy(); // one snapshot for the whole decision
        auto d = pol->decide(packed, getReader(sub.connId), sub.usesReadGrant);
        if (!d.allowed) return;

        if (d.viaGrant) {
            if (auto f1 = privilegedReads.find(sub.connId); f1 != privilegedReads.end()) {
                if (auto f2 = f1->second.find(sub.subId); f2 != f1->second.end()) f2->second.results++;
            }
            PrometheusMetrics::getInstance().privilegedReadEventsTotal.inc();
        }

        sendEvent(sub, decodeEventPayload(txn, decomp, eventPayload, nullptr, nullptr), pol->version, packed.kind(), d.involved);
    };

    queries.onComplete = [&](lmdb::txn &, Subscription &sub, uint64_t total){
        if (sub.countOnly) {
            bool limited = false;

            if (total > cfg().relay__maxFilterLimitCount) {
                total = cfg().relay__maxFilterLimitCount;
                limited = true;
            }

            if (auto *count = findFilteredCount(sub)) {
                total = std::min(total, *count);
                eraseFilteredCount(sub.connId, sub.subId);
            }

            tao::json::value countBody = tao::json::value({
                { "count", total },
            });

            if (limited) countBody["limited"] = true;

            sendToSub(sub.connId, SubOutput{ sub.subId, sub.generation, true }, tao::json::to_string(tao::json::value::array({ "COUNT", sub.subId.str(), countBody })));
        } else {
            auditPrivilegedRead(sub.connId, sub.subId, "eose");
            grants.remove(sub.connId, sub.subId); // the ReqMonitor takes over
            sendEose(sub);
            tpReqMonitor.dispatch(sub.connId, MsgReqMonitor{MsgReqMonitor::NewSub{std::move(sub)}});
        }
    };

    while(1) {
        auto newMsgs = queries.running.empty() ? thr.inbox.pop_all() : thr.inbox.pop_all_no_wait();

        auto txn = env.txn_ro();

        for (auto &newMsg : newMsgs) {
            if (auto msg = std::get_if<MsgReqWorker::NewSub>(&newMsg.msg)) {
                auto &sub = msg->sub;
                auto connId = sub.connId;
                auto subId = sub.subId;
                auto generation = sub.generation;

                // A REQ re-using a subId replaces it: retire the older generation
                // everywhere now, not when this one reaches EOSE
                auditPrivilegedRead(connId, subId, "replaced", generation);
                grants.remove(connId, subId, generation);
                eraseFilteredCount(connId, subId);
                tpReqMonitor.dispatch(connId, MsgReqMonitor{MsgReqMonitor::RemoveSub{connId, subId, generation}});

                auto pol = ReadRestrictor::policy();
                auto &reader = getReader(connId);

                if (sub.countOnly) {
                    if (pol->mayMatchRestricted(sub.filterGroup)) filteredCounts[connId].insert_or_assign(subId, std::make_pair(generation, uint64_t(0)));
                } else if (pol->isPrivilegedReader(reader) && pol->filterGroupNeedsGrant(sub.filterGroup, reader.pubkey)) {
                    sub.usesReadGrant = true;
                    sub.grantPolicyVer = pol->version;
                    grants.add(connId, subId, generation, pol->version);
                    privilegedReads[connId].insert_or_assign(subId, PrivilegedRead{ generation, ReadPolicy::describeFilterShape(sub.filterGroup) });
                    PrometheusMetrics::getInstance().privilegedReadReqsTotal.inc();
                }

                if (!queries.addSub(txn, std::move(sub))) {
                    auditPrivilegedRead(connId, subId, "rejected");
                    grants.remove(connId, subId);
                    eraseFilteredCount(connId, subId);
                    sendSubNoticeError(connId, subId, generation, std::string("too many concurrent REQs"));
                }

                queries.process(txn);
            } else if (auto msg = std::get_if<MsgReqWorker::SetAuth>(&newMsg.msg)) {
                connIdToReader[msg->connId] = std::move(msg->reader);
            } else if (auto msg = std::get_if<MsgReqWorker::RemoveSub>(&newMsg.msg)) {
                auditPrivilegedRead(msg->connId, msg->subId, "close");
                grants.remove(msg->connId, msg->subId);
                eraseFilteredCount(msg->connId, msg->subId);
                queries.removeSub(msg->connId, msg->subId);
                tpReqMonitor.dispatch(msg->connId, MsgReqMonitor{MsgReqMonitor::RemoveSub{msg->connId, msg->subId}});
            } else if (auto msg = std::get_if<MsgReqWorker::CloseConn>(&newMsg.msg)) {
                std::vector<SubId> subIds;
                if (auto f1 = privilegedReads.find(msg->connId); f1 != privilegedReads.end()) {
                    for (auto &[subId, pr] : f1->second) subIds.push_back(subId);
                }
                for (auto &subId : subIds) auditPrivilegedRead(msg->connId, subId, "disconnect");
                grants.closeConn(msg->connId);
                filteredCounts.erase(msg->connId);
                connIdToReader.erase(msg->connId);
                queries.closeConn(msg->connId);
                tpReqMonitor.dispatch(msg->connId, MsgReqMonitor{MsgReqMonitor::CloseConn{msg->connId}});
            } else if (auto msg = std::get_if<MsgReqWorker::ReadGrantCheck>(&newMsg.msg)) {
                // Config reloaded: close REQs whose grant this config revoked,
                // judged by the snapshot of that reload. Those that already
                // reached EOSE are handled by the ReqMonitor.
                for (auto &[connId, subId, generation] : grants.onReload(msg->policy, getReader)) {
                    queries.removeSub(connId, subId);
                    auditPrivilegedRead(connId, subId, "revoked");
                    sendSubClosed(connId, subId, generation, "restricted: read grant revoked");
                }
            }
        }

        queries.process(txn);

        txn.abort();
    }
}
