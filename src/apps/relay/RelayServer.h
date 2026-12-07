#pragma once

#include <iostream>
#include <memory>
#include <algorithm>

#include <hoytech/time.h>
#include <hoytech/hex.h>
#include <hoytech/file_change_monitor.h>
#include <SessionToken.h>
#include <uWebSockets/src/uWS.h>
#include <tao/json.hpp>

#include "golpe.h"

#include "Subscription.h"
#include "ThreadPool.h"
#include "events.h"
#include "filters.h"
#include "jsonParseUtils.h"
#include "Decompressor.h"
#include "PrometheusMetrics.h"
#include "AuthSession.h"
#include "ReadRestrictor.h"




// Output that belongs to one generation of a subscription. The websocket
// thread drops it unless that generation is still the connection's current
// one for the subId (see MsgWebsocket::SubOpen).
struct SubOutput {
    SubId subId;
    uint64_t generation;
    bool terminal = false; // the subscription ends with this message (COUNT, CLOSED, ...)

    // For an EVENT: the read decision is re-made at send time if the read
    // policy changed since it was taken (see ReadPolicy::allows())
    bool isEvent = false;
    uint64_t policyVer = 0;
    uint64_t kind = 0;
    int8_t involved = -1;
    bool grantSub = false;
};

struct MsgWebsocket : NonCopyable {
    struct Send {
        uint64_t connId;
        std::string payload;
        std::optional<SubOutput> sub;
    };

    struct SendBinary {
        uint64_t connId;
        std::string payload;
    };

    struct SendEventToBatch {
        RecipientList list;
        std::string evJson;
        uint64_t policyVer;
        uint64_t kind;
    };

    struct GracefulShutdown {
    };

    // From the ingester, before the REQ/COUNT reaches a ReqWorker
    struct SubOpen {
        uint64_t connId;
        SubId subId;
        uint64_t generation;
    };

    // From the ingester, on CLOSE
    struct SubClose {
        uint64_t connId;
        SubId subId;
    };

    struct SetAuth {
        uint64_t connId;
        Bytes32 authed;
    };

    using Var = std::variant<Send, SendBinary, SendEventToBatch, GracefulShutdown, SubOpen, SubClose, SetAuth>;
    Var msg;
    MsgWebsocket(Var &&msg_) : msg(std::move(msg_)) {}
};

struct MsgIngester : NonCopyable {
    struct ClientMessage {
        uint64_t connId;
        std::string ipAddr;
        PeerAddr peer; // socket peer address, never from relay.realIpHeader
        std::string payload;
    };

    struct CloseConn {
        uint64_t connId;
    };

    using Var = std::variant<ClientMessage, CloseConn>;
    Var msg;
    MsgIngester(Var &&msg_) : msg(std::move(msg_)) {}
};

struct MsgWriter : NonCopyable {
    struct AddEvent {
        uint64_t connId;
        std::string ipAddr;
        std::string packedStr;
        std::string jsonStr;
        Bytes32 authed;
    };

    struct CloseConn {
        uint64_t connId;
    };

    using Var = std::variant<AddEvent, CloseConn>;
    Var msg;
    MsgWriter(Var &&msg_) : msg(std::move(msg_)) {}
};

struct MsgReqWorker : NonCopyable {
    struct NewSub {
        Subscription sub;
    };

    struct SetAuth {
        uint64_t connId;
        ReaderAuth reader;
    };

    struct RemoveSub {
        uint64_t connId;
        SubId subId;
    };

    struct CloseConn {
        uint64_t connId;
    };

    struct ReadGrantCheck { // config reloaded
        std::shared_ptr<const ReadPolicy> policy;
    };

    using Var = std::variant<NewSub, SetAuth, RemoveSub, CloseConn, ReadGrantCheck>;
    Var msg;
    MsgReqWorker(Var &&msg_) : msg(std::move(msg_)) {}
};

struct MsgReqMonitor : NonCopyable {
    struct NewSub {
        Subscription sub;
    };

    struct SetAuth {
        uint64_t connId;
        ReaderAuth reader;
    };

    struct RemoveSub {
        uint64_t connId;
        SubId subId;
        uint64_t beforeGen = MAX_U64; // only remove an older generation
    };

    struct CloseConn {
        uint64_t connId;
    };

    struct DBChange {
    };

    struct ReadGrantCheck { // config reloaded
        std::shared_ptr<const ReadPolicy> policy;
    };

    using Var = std::variant<NewSub, SetAuth, RemoveSub, CloseConn, DBChange, ReadGrantCheck>;
    Var msg;
    MsgReqMonitor(Var &&msg_) : msg(std::move(msg_)) {}
};

struct MsgNegentropy : NonCopyable {
    struct NegOpen {
        Subscription sub;
        std::string filterStr;
        std::string negPayload;
    };

    struct NegMsg {
        uint64_t connId;
        SubId subId;
        std::string negPayload;
    };

    struct SetAuth {
        uint64_t connId;
        Bytes32 authed;
    };

    struct NegClose {
        uint64_t connId;
        SubId subId;
    };

    struct CloseConn {
        uint64_t connId;
    };

    using Var = std::variant<NegOpen, SetAuth, NegMsg, NegClose, CloseConn>;
    Var msg;
    MsgNegentropy(Var &&msg_) : msg(std::move(msg_)) {}
};

struct RelayServerCtx {
    secp256k1_context *secpCtx = secp256k1_context_create(SECP256K1_CONTEXT_VERIFY);
    FilterValidator filterValidator;
    SessionToken::Generator challengeGenerator;
    flat_hash_map<uint64_t, AuthSession> connIdToAuthSession;
    uint64_t nextSubGeneration = 1; // a connection always maps to the same ingester
};

struct RelayServer {
    uS::Async *hubTrigger = nullptr;

    // Thread Pools

    ThreadPool<MsgWebsocket> tpWebsocket;
    ThreadPool<MsgIngester> tpIngester;
    ThreadPool<MsgWriter> tpWriter;
    ThreadPool<MsgReqWorker> tpReqWorker;
    ThreadPool<MsgReqMonitor> tpReqMonitor;
    ThreadPool<MsgNegentropy> tpNegentropy;
    std::thread cronThread;
    std::thread signalHandlerThread;

    void run();

    void runWebsocket(ThreadPool<MsgWebsocket>::Thread &thr);

    void runIngester(ThreadPool<MsgIngester>::Thread &thr);
    void ingesterProcessEvent(lmdb::txn &txn, uint64_t connId, flat_hash_map<uint64_t, AuthSession*> &connIdToAuthStatus, std::string ipAddr, secp256k1_context *secpCtx, const tao::json::value &origJson, std::vector<MsgWriter> &output);
    void ingesterProcessEvent(lmdb::txn &txn, RelayServerCtx &rsctx, uint64_t connId, std::string ipAddr, const tao::json::value &origJson, std::vector<MsgWriter> &output);
    void ingesterProcessReq(lmdb::txn &txn, RelayServerCtx &rsctx, uint64_t connId, const tao::json::value &arr, bool countOnly, std::string &outSubIdStr);
    void ingesterProcessClose(lmdb::txn &txn, uint64_t connId, const tao::json::value &arr);
    void ingesterProcessAuth(RelayServerCtx &rsctx, uint64_t connId, const PeerAddr &peer, const tao::json::value &eventJson);
    void ingesterProcessNegentropy(lmdb::txn &txn, RelayServerCtx &rsctx, uint64_t connId, const tao::json::value &origJson);

    void runWriter(ThreadPool<MsgWriter>::Thread &thr);

    void runReqWorker(ThreadPool<MsgReqWorker>::Thread &thr);

    void runReqMonitor(ThreadPool<MsgReqMonitor>::Thread &thr);

    void runNegentropy(ThreadPool<MsgNegentropy>::Thread &thr);

    void runCron();

    void runSignalHandler();

    // Utils (can be called by any thread)

    void sendToConn(uint64_t connId, std::string &&payload) {
        tpWebsocket.dispatch(0, MsgWebsocket{MsgWebsocket::Send{connId, std::move(payload)}});
        hubTrigger->send();
    }

    void sendToConnBinary(uint64_t connId, std::string &&payload) {
        tpWebsocket.dispatch(0, MsgWebsocket{MsgWebsocket::SendBinary{connId, std::move(payload)}});
        hubTrigger->send();
    }

    void sendEvent(const Subscription &sub, std::string_view evJson, uint64_t policyVer, uint64_t kind, int8_t involved) {
        PROM_INC_RELAY_MSG("EVENT");
        auto subIdSv = sub.subId.sv();

        std::string reply;
        reply.reserve(13 + subIdSv.size() + evJson.size());

        reply += "[\"EVENT\",\"";
        reply += subIdSv;
        reply += "\",";
        reply += evJson;
        reply += "]";

        SubOutput out{ sub.subId, sub.generation };
        out.isEvent = true;
        out.policyVer = policyVer;
        out.kind = kind;
        out.involved = involved;
        out.grantSub = sub.usesReadGrant;
        sendToSub(sub.connId, out, std::move(reply));
    }

    void sendEventToBatch(RecipientList &&list, std::string &&evJson, uint64_t policyVer, uint64_t kind) {
        tpWebsocket.dispatch(0, MsgWebsocket{MsgWebsocket::SendEventToBatch{std::move(list), std::move(evJson), policyVer, kind}});
        hubTrigger->send();
    }

    void sendToSub(uint64_t connId, const SubOutput &out, std::string &&payload) {
        tpWebsocket.dispatch(0, MsgWebsocket{MsgWebsocket::Send{connId, std::move(payload), out}});
        hubTrigger->send();
    }

    void sendEose(const Subscription &sub) {
        PROM_INC_RELAY_MSG("EOSE");
        sendToSub(sub.connId, SubOutput{ sub.subId, sub.generation }, tao::json::to_string(tao::json::value::array({ "EOSE", sub.subId.str() })));
    }

    // NOTICE that ends one generation of a subscription
    void sendSubNoticeError(uint64_t connId, const SubId &subId, uint64_t generation, std::string &&payload) {
        PROM_INC_RELAY_MSG("NOTICE");
        LI << "sending error to [" << connId << "]: " << payload;
        auto reply = tao::json::value::array({ "NOTICE", std::string("ERROR: ") + payload });
        sendToSub(connId, SubOutput{ subId, generation, true }, tao::json::to_string(reply));
    }

    // CLOSED that ends one generation of a subscription, with a NIP-01
    // machine-readable reason (no "ERROR: " prefix)
    void sendSubClosed(uint64_t connId, const SubId &subId, uint64_t generation, std::string_view reason) {
        PROM_INC_RELAY_MSG("CLOSED");
        auto reply = tao::json::value::array({ "CLOSED", subId.str(), reason });
        sendToSub(connId, SubOutput{ subId, generation, true }, tao::json::to_string(reply));
    }

    void sendNoticeError(uint64_t connId, std::string &&payload) {
        PROM_INC_RELAY_MSG("NOTICE");
        LI << "sending error to [" << connId << "]: " << payload;
        auto reply = tao::json::value::array({ "NOTICE", std::string("ERROR: ") + payload });
        tpWebsocket.dispatch(0, MsgWebsocket{MsgWebsocket::Send{connId, std::move(tao::json::to_string(reply))}});
        hubTrigger->send();
    }

    void sendClosedError(uint64_t connId, const std::string &subId, std::string &&payload) {
        PROM_INC_RELAY_MSG("CLOSED");
        LI << "sending closed to [" << connId << "]: " << payload;
        auto reply = tao::json::value::array({ "CLOSED", subId, std::string("ERROR: ") + payload });
        tpWebsocket.dispatch(0, MsgWebsocket{MsgWebsocket::Send{connId, std::move(tao::json::to_string(reply))}});
        hubTrigger->send();
    }

    // CLOSED with a NIP-01 machine-readable reason (no "ERROR: " prefix)
    void sendClosed(uint64_t connId, const std::string &subId, std::string_view reason) {
        PROM_INC_RELAY_MSG("CLOSED");
        LI << "sending closed to [" << connId << "]: " << reason;
        auto reply = tao::json::value::array({ "CLOSED", subId, reason });
        tpWebsocket.dispatch(0, MsgWebsocket{MsgWebsocket::Send{connId, std::move(tao::json::to_string(reply))}});
        hubTrigger->send();
    }

    void sendOKResponse(uint64_t connId, std::string_view eventIdHex, bool written, std::string_view message) {
        PROM_INC_RELAY_MSG("OK");
        auto reply = tao::json::value::array({ "OK", eventIdHex, written, message });
        tpWebsocket.dispatch(0, MsgWebsocket{MsgWebsocket::Send{connId, std::move(tao::json::to_string(reply))}});
        hubTrigger->send();
    }

    void sendAuthChallenge(uint64_t connId, std::string_view challenge) {
        PROM_INC_RELAY_MSG("AUTH");
        PrometheusMetrics::getInstance().authChallengesSentTotal.inc();
        auto reply = tao::json::value::array({ "AUTH", challenge });
        tpWebsocket.dispatch(0, MsgWebsocket{MsgWebsocket::Send{connId, std::move(tao::json::to_string(reply))}});
        hubTrigger->send();
    }
};
