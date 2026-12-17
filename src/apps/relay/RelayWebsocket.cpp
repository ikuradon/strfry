#include "RelayServer.h"

#include "StrfryTemplates.h"
#include "app_git_version.h"
#include "Favicon.h"
#include "Bech32Utils.h"
#include "PrometheusMetrics.h"
#include "SharedDeflate.h"


// uWS keeps a connection's own compressor (the server side of its sliding window)
// in a protected member. relay.compression.floodSharedDeflate has to reset it; a
// pointer to the member formed through a derived class is the standard way to
// reach a protected member without changing uWS.
namespace {
struct UwsSlidingWindow : uWS::WebSocket<uWS::SERVER> {
    static z_stream *of(uWS::WebSocket<uWS::SERVER> *ws) {
        return static_cast<z_stream *>(ws->*(&UwsSlidingWindow::slidingDeflateWindow));
    }
};
}



static std::string preGenerateHttpResponse(const std::string &contentType, const std::string &content, const std::string &extraHeaders = "") {
    std::string output = "HTTP/1.1 200 OK\r\n";
    output += std::string("Content-Type: ") + contentType + "\r\n";
    output += "Access-Control-Allow-Origin: *\r\n";
    output += "Connection: keep-alive\r\n";
    output += "Server: strfry\r\n";
    output += std::string("Content-Length: ") + std::to_string(content.size()) + "\r\n";
    output += extraHeaders;
    output += "\r\n";
    output += content;
    return output;
};



void RelayServer::runWebsocket(ThreadPool<MsgWebsocket>::Thread &thr) {
    struct Connection {
        uWS::WebSocket<uWS::SERVER> *websocket;
        uint64_t connId;
        uint64_t connectedTimestamp;
        std::string ipAddr;
        PeerAddr peer; // socket peer address (ipAddr may come from relay.realIpHeader)
        flat_hash_map<SubId, uint64_t> subGenerations; // current generation of each open subscription
        struct Stats {
            uint64_t bytesUp = 0;
            uint64_t bytesUpCompressed = 0;
            uint64_t bytesDown = 0;
            uint64_t bytesDownCompressed = 0;
            // Application bytes handed to uWS that have not yet been fully drained
            // to the kernel (either still queued in uWS or in-flight in a partial
            // send). Useful for diagnosing slow or stalled clients.
            uint64_t pendingOutbound = 0;
        } stats;
        // Set when the slow-client cap has scheduled this connection for
        // termination (see deferredTerminate below). No more sends are queued.
        bool terminating = false;
        // permessage-deflate negotiated without a server sliding window: new events
        // can be sent from one shared compressed copy (see SharedDeflate.h)
        bool sharedDeflate = false;
        // permessage-deflate with a server sliding window (uWS compresses each message
        // with this connection's own compressor)
        bool slidingWindow = false;
        // A shared compressed message went out on this sliding-window connection
        // (floodSharedDeflate). The client has its bytes in its window, the server's
        // compressor does not, so the compressor's history no longer matches the
        // client's: it is reset before its next use.
        bool windowStale = false;

        Connection(uWS::WebSocket<uWS::SERVER> *p, uint64_t connId_)
            : websocket(p), connId(connId_), connectedTimestamp(hoytech::curr_time_us()) { }
        Connection(const Connection &) = delete;
        Connection(Connection &&) = delete;
    };

    uWS::Hub hub;
    uWS::Group<uWS::SERVER> *hubGroup = nullptr;
    flat_hash_map<uint64_t, Connection*> connIdToConnection;
    uint64_t nextConnectionId = 1;
    bool gracefulShutdown = false;

    // Work that closes a poll (a client socket or the listen socket) must not
    // run inside the uS::Async callback. Closing runs the teardown at once and
    // defers only the delete, but the closed poll may still have an event later
    // in the same epoll_wait() batch, and uWS dispatches it anyway:
    //   - a terminated websocket runs onEnd a second time (onDisconnection on a
    //     deleted Connection, double removeWebSocket, double delete);
    //   - a closed listen socket gets accept(-1) -> EBADF, and uWS then arms a
    //     retry timer holding the ListenSocket*, which is deleted next loop.
    // uWS runs timers only after it has dispatched the whole batch, so this
    // work is done from a zero-delay one-shot timer instead (the same context in
    // which uWS's own auto-ping timeout terminates sockets).
    std::vector<uint64_t> pendingTerminations; // slow clients over maxPendingOutboundBytes
    bool pendingStopListening = false;         // graceful shutdown requested
    bool deferredTimerArmed = false;
    uS::Timer *deferredTimer = nullptr;
    std::function<void()> deferredCb;
    auto armDeferred = [&]{
        if (deferredTimerArmed) return;
        deferredTimerArmed = true;
        deferredTimer->start([](uS::Timer *t){
            // One-shot: stop() first so uWS drops this entry itself and
            // recomputes loop->delay (otherwise it stays 0 and the idle loop
            // spins with epoll_wait(..., 0) when no other timer exists).
            t->stop();
            (*static_cast<std::function<void()> *>(t->getData()))();
        }, 0, 0);
    };
    uint64_t serverStart = ::time(nullptr);

    std::string tempBuf;
    tempBuf.reserve(cfg().events__maxEventSize + MAX_SUBID_SIZE + 100);

    // New events waiting to be delivered to subscribers. They are delivered in
    // timeslices of relay.fanoutTimesliceMicroseconds, after all other queued
    // output, so that a large burst of new events cannot keep the websocket
    // thread away from reads, pings, OK, EOSE and new REQs for long.
    struct PendingFanout {
        MsgWebsocket::SendEventToBatch batch;
        size_t next = 0; // index of the next recipient in batch.list
    };
    std::deque<PendingFanout> pendingFanout;
    uint64_t pendingFanoutRecipients = 0;

    SharedDeflate sharedDeflate;
    std::string sharedDeflateBody; // the compressed event (and closing bracket) for sharedDeflate connections
    std::string sharedDeflateFrame;

    // relay.compression.floodSharedDeflate: while on, sliding-window connections get
    // new events from the shared compressed copy too. It starts when the fan-out
    // backlog reaches floodEnterBacklog and the deliveries queued in the current
    // window would need floodEnterLoadPercent of a window (see updateFlood). Every floodHoldMilliseconds it estimates how
    // much of the websocket thread the deliveries queued in that time would need with
    // each connection's own compressor (count x measured cost of such a delivery), and
    // stops below floodExitLoadPercent once the backlog is under floodEnterBacklog.
    // The estimate errs towards staying on: the measured cost includes the send
    // itself (which the shared path pays too), every queued delivery is counted
    // (also those to connections without a sliding window), and the cost is not
    // measured again while it is on.
    struct {
        bool on = false;
        uint64_t windowStartUs = 0;
        uint64_t arrivals = 0;        // deliveries queued in this window
        uint64_t ownUs = 0, ownN = 0; // time and count of deliveries through a connection's own compressor in this window
        double ownCostUs = 50;        // estimated time of one such delivery (measured; this is a first guess)
    } flood;
    // While on and idle, check again after floodHoldMilliseconds (the check
    // otherwise only runs when the websocket thread gets work)
    auto floodHoldMs = []{ return std::clamp<uint64_t>(cfg().relay__compression__floodHoldMilliseconds, 1, 3600000); };
    bool floodTimerArmed = false;
    uS::Timer *floodTimer = nullptr;
    std::function<void()> floodTimerCb;


    auto supportedNips = [](const ConfigValues &c){
        tao::json::value output = tao::json::value::array({ 1, 2, 4, 9, 11, 28, 40, 59, 70 });

        if (c.relay__auth__enabled && c.relay__auth__serviceUrl.size() > 0) output.push_back(42);
        if (c.relay__maxFilterLimitCount > 0) output.push_back(45);
        if (c.relay__negentropy__enabled) output.push_back(77);

        std::sort(output.get_array().begin(), output.get_array().end());

        if (c.relay__info__nips.size() == 0) return output;

        try {
            auto parsed = tao::json::from_string(c.relay__info__nips);
            if (!parsed.is_array()) throw herr("not an array");
            output = parsed;
        } catch (std::exception &e) {
            LE << "Unable to parse config param relay.info.nips, using default: " << e.what();
        }

        return output;
    };

    auto getServerInfoHttpResponse = [&supportedNips, ver = uint64_t(0), rendered = std::string("")]() mutable {
        // render and stamp from one config snapshot (old ones are never freed)
        const auto &c = cfg();
        if (ver != c.version()) {
            auto maybeNpub = [](std::string_view sv){
                if (sv.starts_with("npub1")) {
                    return to_hex(decodeBech32Simple(sv));
                } else {
                    return std::string(sv);
                }
            };

            tao::json::value nip11 = tao::json::value({
                { "supported_nips", supportedNips(c) },
                { "software", "git+https://github.com/hoytech/strfry.git" },
                { "version", APP_GIT_VERSION },
                { "negentropy", negentropy::PROTOCOL_VERSION - 0x60 },
                { "limitation", tao::json::value({
                    { "max_message_length", c.relay__maxWebsocketPayloadSize },
                    { "max_subscriptions", c.relay__maxSubsPerConnection },
                    { "max_limit", c.relay__maxFilterLimit },
                }) },
            });

            if (c.relay__info__name.size()) nip11["name"] = c.relay__info__name;
            if (c.relay__info__description.size()) nip11["description"] = c.relay__info__description;
            if (c.relay__info__contact.size()) nip11["contact"] = c.relay__info__contact;
            if (c.relay__info__pubkey.size()) nip11["pubkey"] = maybeNpub(c.relay__info__pubkey);
            if (c.relay__info__icon.size()) nip11["icon"] = c.relay__info__icon;
            if (c.relay__info__banner.size()) nip11["banner"] = c.relay__info__banner;
            if (c.relay__info__self.size()) nip11["self"] = maybeNpub(c.relay__info__self);
            if (c.relay__info__privacy.size()) nip11["privacy_policy"] = c.relay__info__privacy;
            if (c.relay__info__terms.size()) nip11["terms_of_service"] = c.relay__info__terms;
            if (c.relay__info__pushGateway.size()) nip11["push_gateway"] = c.relay__info__pushGateway;

            rendered = preGenerateHttpResponse("application/json", tao::json::to_string(nip11));
            ver = c.version();
        }

        return std::string_view(rendered); // memory only valid until next call
    };

    auto getLandingPageHttpResponse = [&supportedNips, &serverStart, ver = uint64_t(0), lastUpdate = uint64_t(0), rendered = std::string("")]() mutable {
        if (ver != cfg().version() || (uint64_t)::time(nullptr) - lastUpdate > 3600) {
            auto maybeUrl = [](std::string_view inp){
                if (inp.starts_with("http://") || inp.starts_with("https://")) {
                    std::string output = "<a href=\"";
                    output += templarInternal::htmlEscape(inp, true);
                    output += "\">";
                    output += templarInternal::htmlEscape(inp, false);
                    output += "</a>";
                    return output;
                }
                return templarInternal::htmlEscape(inp, false);
            };

            auto maybeNpub = [](std::string_view inp){
                try {
                    if (inp.size() != 64) throw herr("invalid length for pubkey");
                    return encodeBech32Simple("npub", hoytech::from_hex(inp));
                } catch(...) {
                }

                return std::string(inp);
            };

            struct {
                std::string supportedNips;
                std::string version;
                uint64_t negentropy;
                std::function<std::string(std::string_view)> maybeUrl;
                std::function<std::string(std::string_view)> maybeNpub;
                uint64_t uptime;
            } ctx = { tao::json::to_string(supportedNips(cfg())), APP_GIT_VERSION, negentropy::PROTOCOL_VERSION - 0x60, maybeUrl, maybeNpub, (uint64_t)::time(nullptr) - serverStart };

            rendered = preGenerateHttpResponse("text/html", ::strfrytmpl::landing(ctx).str);
            ver = cfg().version();
            lastUpdate = ::time(nullptr);
        }

        return std::string_view(rendered); // memory only valid until next call
    };

    auto getNodeInfoHttpResponse = [ver = uint64_t(0), rendered = std::string("")](std::string host) mutable {
        if (ver != cfg().version()) {
            tao::json::value nodeinfo = tao::json::value({
                { "links", tao::json::value::array({
                    tao::json::value({
                        { "rel", "http://nodeinfo.diaspora.software/ns/schema/2.1" },
                        { "href", "https://" + host + "/nodeinfo/2.1" },
                    }),
                }) },
            });

            rendered = preGenerateHttpResponse("application/json", tao::json::to_string(nodeinfo));
            ver = cfg().version();
        }

        return std::string_view(rendered); // memory only valid until next call
    };

    auto getNodeInfo21HttpResponse = [ver = uint64_t(0), rendered = std::string("")]() mutable {
        if (ver != cfg().version()) {
            // https://github.com/jhass/nodeinfo/blob/main/schemas/2.1/schema.json
            tao::json::value nodeinfo = tao::json::value({
                { "version", "2.1" },
                { "software", tao::json::value({
                    { "name", "strfry" },
                    { "version", APP_GIT_VERSION },
                    { "repository", "https://github.com/hoytech/strfry"},
                    { "homepage", "https://github.com/hoytech/strfry"},
                }) },
                { "protocols", tao::json::value::array({
                    "nostr",
                }) },
                { "services", tao::json::value({
                    { "inbound", tao::json::value::array({}) },
                    { "outbound", tao::json::value::array({}) },
                }) },
                { "openRegistrations", false },
                { "usage", tao::json::value({
                    { "users", tao::json::value({}) },
                }) },
                { "metadata", tao::json::value({
                    { "features", tao::json::value::array({
                        "nostr_relay",
                    }) },
                }) },
            });

            rendered = preGenerateHttpResponse("application/json", tao::json::to_string(nodeinfo));
            ver = cfg().version();
        }

        return std::string_view(rendered); // memory only valid until next call
    };

    std::string faviconResponse = preGenerateHttpResponse("image/x-icon", favicon(), "Cache-Control: public, max-age=31536000\r\n");


    {
        int extensionOptions = 0;

        if (cfg().relay__compression__enabled) extensionOptions |= uWS::PERMESSAGE_DEFLATE;
        if (cfg().relay__compression__slidingWindow) extensionOptions |= uWS::SLIDING_DEFLATE_WINDOW;

        hubGroup = hub.createGroup<uWS::SERVER>(extensionOptions, cfg().relay__maxWebsocketPayloadSize);
    }

    if (cfg().relay__autoPingSeconds) hubGroup->startAutoPing(cfg().relay__autoPingSeconds * 1'000);

    hubGroup->onHttpRequest([&](uWS::HttpResponse *res, uWS::HttpRequest req, char *data, size_t length, size_t remainingBytes){
        LI << "HTTP request for [" << req.getUrl().toString() << "]";

        std::string host = req.getHeader("host").toString();
        std::string url = req.getUrl().toString();

        if (url == "/metrics") {
            auto metrics = PrometheusMetrics::getInstance().render();
            auto response = preGenerateHttpResponse("text/plain; version=0.0.4", metrics);
            res->write(response.data(), response.size());
        } else if (url == "/.well-known/nodeinfo") {
            auto nodeInfo = getNodeInfoHttpResponse(host);
            res->write(nodeInfo.data(), nodeInfo.size());
        } else if (url == "/nodeinfo/2.1") {
            auto nodeInfo = getNodeInfo21HttpResponse();
            res->write(nodeInfo.data(), nodeInfo.size());
        } else if (url == "/favicon.ico") {
            res->write(faviconResponse.data(), faviconResponse.size());
        } else if (req.getHeader("accept").toStringView() == "application/nostr+json") {
            auto info = getServerInfoHttpResponse();
            res->write(info.data(), info.size());
        } else {
            auto landing = getLandingPageHttpResponse();
            res->write(landing.data(), landing.size());
        }
    });

    hubGroup->onConnection([&](uWS::WebSocket<uWS::SERVER> *ws, uWS::HttpRequest req) {
        uint64_t connId = nextConnectionId++;

        Connection *c = new Connection(ws, connId);

        if (cfg().relay__realIpHeader.size()) {
            auto header = req.getHeader(cfg().relay__realIpHeader.c_str()).toString(); // not string_view: parseIP needs trailing 0 byte

            c->ipAddr = parseIP(header);
            if (c->ipAddr.size() == 0) LW << "Couldn't parse IP from header " << cfg().relay__realIpHeader << ": " << header;
        }

        auto peerAddr = ws->getAddressBytes(); // empty if the lookup failed
        if (peerAddr.empty()) LW << "[" << connId << "] Couldn't get the peer address";
        c->peer = PeerAddr(peerAddr);
        if (c->ipAddr.size() == 0) c->ipAddr = peerAddr;

        ws->setUserData((void*)c);
        connIdToConnection.emplace(connId, c);

        bool compEnabled, compSlidingWindow;
        ws->getCompressionState(compEnabled, compSlidingWindow);
        c->sharedDeflate = compEnabled && !compSlidingWindow;
        c->slidingWindow = compEnabled && compSlidingWindow;
        LI << "[" << connId << "] Connect from " << renderIP(c->ipAddr)
           << " compression=" << (compEnabled ? 'Y' : 'N')
           << " sliding=" << (compSlidingWindow ? 'Y' : 'N')
        ;

        PrometheusMetrics::getInstance().activeConnections.inc();

        if (cfg().relay__enableTcpKeepalive) {
            int optval = 1;
            if (setsockopt(ws->getFd(), SOL_SOCKET, SO_KEEPALIVE, &optval, sizeof(optval))) {
                LW << "Failed to enable TCP keepalive: " << strerror(errno);
            }
        }
    });

    hubGroup->onDisconnection([&](uWS::WebSocket<uWS::SERVER> *ws, int code, char *message, size_t length) {
        auto *c = (Connection*)ws->getUserData();
        if (!c) return; // already torn down (defensive: never run the teardown twice)
        uint64_t connId = c->connId;

        auto upComp = renderPercent(1.0 - (double)c->stats.bytesUpCompressed / c->stats.bytesUp);
        auto downComp = renderPercent(1.0 - (double)c->stats.bytesDownCompressed / c->stats.bytesDown);

        LI << "[" << connId << "] Disconnect from " << renderIP(c->ipAddr)
           << " (" << code << "/" << (message ? std::string_view(message, length) : "-") << ")"
           << " UP: " << renderSize(c->stats.bytesUp) << " (" << upComp << " compressed)"
           << " DN: " << renderSize(c->stats.bytesDown) << " (" << downComp << " compressed)"
           << " Pending: " << renderSize(c->stats.pendingOutbound)
        ;

        tpIngester.dispatch(connId, MsgIngester{MsgIngester::CloseConn{connId}});

        connIdToConnection.erase(connId);
        ws->setUserData(nullptr); // uWS may still hold ws (close handshake): never leave a dangling Connection*
        delete c;

        PrometheusMetrics::getInstance().activeConnections.dec();

        if (gracefulShutdown) {
            LI << "Graceful shutdown in progress: " << connIdToConnection.size() << " connections remaining";
            if (connIdToConnection.size() == 0) {
                LW << "All connections closed, shutting down";
                ::exit(0);
            }
        }
    });

    hubGroup->onMessage2([&](uWS::WebSocket<uWS::SERVER> *ws, char *message, size_t length, uWS::OpCode opCode, size_t compressedSize) {
        auto &c = *(Connection*)ws->getUserData();

        c.stats.bytesDown += length;
        c.stats.bytesDownCompressed += compressedSize;

        tpIngester.dispatch(c.connId, MsgIngester{MsgIngester::ClientMessage{c.connId, c.ipAddr, c.peer, std::string(message, length)}});
    });


    std::function<void()> asyncCb = [&]{
        auto newMsgs = thr.inbox.pop_all_no_wait();

        // uWS invokes this exactly once per send() on every path:
        //   - immediate send success          (ws != nullptr, cancelled=false)
        //   - immediate send failure          (ws != nullptr, cancelled=true)
        //   - queued drain success            (ws != nullptr, cancelled=false)
        //   - socket teardown (onEnd flush)   (ws == nullptr, cancelled=true)
        // The teardown path runs after our onDisconnection handler has
        // already logged and deleted the Connection, so we must not
        // dereference anything via ws in that case. Gate on ws.
        //
        // ws is also non-null after a close handshake: WebSocket::close()
        // (client sent CLOSE) calls onDisconnection, which deletes the
        // Connection, and then keeps draining the queued sends, calling
        // us with a live ws. At that point the user data is no longer a
        // Connection: close() -> startTimeout() overwrites it with a
        // uS::Timer*. Once onDisconnection has run, the socket is either
        // closed (callbacks get ws == nullptr) or shutting down, so
        // gating on both means we only touch live Connections.
        //
        // sendPrepared() calls it the same way, with its callbackData as data.
        static constexpr auto sendCompleted = [](uWS::WebSocket<uWS::SERVER> *ws, void *data, bool /*cancelled*/, void * /*reserved*/){
            if (!ws) return;
            if (ws->isShuttingDown()) return;
            auto *conn = static_cast<Connection*>(ws->getUserData());
            if (!conn) return;
            conn->stats.pendingOutbound -= reinterpret_cast<uintptr_t>(data);
        };

        // Track bytes still inside uWS's outbound path (either queued or
        // partially sent). Increment before send(), decrement in the
        // completion callback. The payload size is smuggled through the
        // callback's user-data pointer so the callback captures nothing and
        // decays to a plain function pointer. sendFn performs the send and
        // returns the number of bytes on the wire (after compression).
        auto sendTracked = [&](Connection &c, size_t payloadSize, auto &&sendFn){
            c.stats.pendingOutbound += payloadSize;

            size_t compressedSize = sendFn(reinterpret_cast<void*>(static_cast<uintptr_t>(payloadSize)));
            c.stats.bytesUp += payloadSize;
            c.stats.bytesUpCompressed += compressedSize;

            // Back-pressure: if a client is too slow to read and the outbound
            // backlog inside uWS exceeds the configured cap, drop the connection
            // to bound memory. The terminate() itself is deferred to a timer
            // (see pendingTerminations above); until then nothing more is
            // queued for this connection.
            const uint64_t maxPending = cfg().relay__maxPendingOutboundBytes;
            if (maxPending > 0 && c.stats.pendingOutbound > maxPending) {
                LW << "[" << c.connId << "] Slow client: pendingOutbound "
                   << renderSize(c.stats.pendingOutbound)
                   << " exceeds relay.maxPendingOutboundBytes "
                   << renderSize(maxPending) << ", terminating";
                PrometheusMetrics::getInstance().slowClientTerminations.inc();
                c.terminating = true;
                pendingTerminations.push_back(c.connId);
                armDeferred();
            }
        };

        auto doSend = [&](uint64_t connId, std::string_view payload, uWS::OpCode opCode){
            auto it = connIdToConnection.find(connId);
            if (it == connIdToConnection.end()) return;
            auto &c = *it->second;
            if (c.terminating) return;

            if (c.windowStale) {
                c.windowStale = false;
                if (auto *w = UwsSlidingWindow::of(c.websocket)) deflateReset(w);
            }

            sendTracked(c, payload.size(), [&](void *cbData){
                size_t compressedSize;
                c.websocket->send(payload.data(), payload.size(), opCode, sendCompleted, cbData, true, &compressedSize);
                return compressedSize;
            });
        };

        // Is output of this subscription generation still wanted? Output of a
        // subscription closed or replaced by the time this thread sees it is dropped.
        auto subOutputAllowed = [&](uint64_t connId, const SubId &subId, uint64_t generation, bool terminal) {
            auto it = connIdToConnection.find(connId);
            if (it == connIdToConnection.end()) return false;
            auto &c = *it->second;
            auto g = c.subGenerations.find(subId);
            if (g == c.subGenerations.end() || g->second != generation) return false; // closed or replaced
            if (terminal) c.subGenerations.erase(g);
            return true;
        };

        // Delivers pending new events to their subscribers until the timeslice is
        // used up. Returns true if some are left for later.
        auto deliverFanout = [&]{
            const uint64_t budgetUs = cfg().relay__fanoutTimesliceMicroseconds;
            const bool measure = cfg().relay__compression__floodSharedDeflate;
            const bool floodShared = flood.on;
            const uint64_t startUs = hoytech::curr_time_us();
            uint64_t numSent = 0;
            bool more = false;

            // For floodSharedDeflate: the time from one recipient to the next is
            // charged to the previous one if it went through its own compressor
            uint64_t lastUs = startUs;
            bool lastOwn = false;
            auto charge = [&](uint64_t nowUs){
                if (lastOwn) {
                    flood.ownUs += nowUs - lastUs;
                    flood.ownN++;
                }
                lastUs = nowUs;
                lastOwn = false;
            };

            while (!pendingFanout.empty()) {
                auto &pf = pendingFanout.front();
                auto &batch = pf.batch;
                const auto &evJson = batch.evJson;
                bool bodyCompressed = false, bodyCompressFailed = false;

                // tempBuf holds the message with room for the longest subId in front
                tempBuf.reserve(13 + MAX_SUBID_SIZE + evJson.size());
                tempBuf.resize(10 + MAX_SUBID_SIZE);
                tempBuf += "\",";
                tempBuf += evJson;
                tempBuf += "]";

                for (; pf.next < batch.list.size(); pf.next++) {
                    if (budgetUs || measure) {
                        uint64_t nowUs = hoytech::curr_time_us();
                        if (measure) charge(nowUs);
                        if (budgetUs && numSent && nowUs - startUs >= budgetUs) {
                            more = true;
                            break;
                        }
                    }

                    auto &item = batch.list[pf.next];
                    pendingFanoutRecipients--;

                    if (!subOutputAllowed(item.connId, item.subId, item.generation, false)) continue;

                    auto it = connIdToConnection.find(item.connId);
                    if (it == connIdToConnection.end()) continue;
                    auto &c = *it->second;
                    if (c.terminating) continue;

                    numSent++;
                    auto subIdSv = item.subId.sv();
                    size_t payloadSize = 13 + subIdSv.size() + evJson.size();

                    if ((c.sharedDeflate || (floodShared && c.slidingWindow)) && !bodyCompressFailed) {
                        if (!bodyCompressed) {
                            bodyCompressed = true;
                            std::string_view body(tempBuf.data() + 10 + MAX_SUBID_SIZE + 2, evJson.size() + 1); // event + "]"
                            bodyCompressFailed = !sharedDeflate.compress(body, sharedDeflateBody);
                        }

                        if (!bodyCompressFailed) {
                            std::string_view prefix(tempBuf.data() + MAX_SUBID_SIZE - subIdSv.size(), 12 + subIdSv.size());
                            memcpy((char*)prefix.data(), "[\"EVENT\",\"", 10);
                            memcpy((char*)prefix.data() + 10, subIdSv.data(), subIdSv.size());

                            sharedDeflateFrame.clear();
                            SharedDeflate::appendStoredBlock(sharedDeflateFrame, prefix);
                            sharedDeflateFrame += sharedDeflateBody;

                            sendTracked(c, payloadSize, [&](void *cbData){
                                auto *prepared = uWS::WebSocket<uWS::SERVER>::prepareMessage(sharedDeflateFrame.data(), sharedDeflateFrame.size(), uWS::OpCode::TEXT, true, sendCompleted);
                                c.websocket->sendPrepared(prepared, cbData);
                                uWS::WebSocket<uWS::SERVER>::finalizeMessage(prepared);
                                return sharedDeflateFrame.size();
                            });
                            if (c.slidingWindow) c.windowStale = true;
                            continue;
                        }
                    }

                    auto *p = tempBuf.data() + MAX_SUBID_SIZE - subIdSv.size();
                    memcpy(p, "[\"EVENT\",\"", 10);
                    memcpy(p + 10, subIdSv.data(), subIdSv.size());
                    doSend(item.connId, std::string_view(p, payloadSize), uWS::OpCode::TEXT);
                    lastOwn = c.slidingWindow;
                }

                if (more) break;
                pendingFanout.pop_front();
            }

            if (measure) charge(hoytech::curr_time_us());

            if (numSent) PrometheusMetrics::getInstance().nostrRelayMessages.inc("EVENT", numSent);
            PrometheusMetrics::getInstance().fanoutBacklog.set(pendingFanoutRecipients);

            return more;
        };

        auto setFlood = [&](bool on, const char *why){
            flood.on = on;
            PrometheusMetrics::getInstance().fanoutSharedCompression.set(on ? 1 : 0);
            LI << (on ? "Fan-out: sharing compressed events with sliding-window connections" : "Fan-out: back to per-connection compression")
               << " (" << why << ", " << pendingFanoutRecipients << " deliveries waiting, "
               << (uint64_t)flood.ownCostUs << " us per delivery with its own compressor)";
        };

        auto updateFlood = [&]{
            if (!cfg().relay__compression__floodSharedDeflate) {
                if (flood.on) setFlood(false, "disabled");
                flood = {};
                return;
            }

            const uint64_t nowUs = hoytech::curr_time_us();
            const uint64_t enter = cfg().relay__compression__floodEnterBacklog;
            if (!flood.windowStartUs) flood.windowStartUs = nowUs;

            // Start only if the deliveries queued so far in this window would also need
            // at least floodEnterLoadPercent of a whole window with per-connection
            // compression: a single large batch (one event to very many subscribers)
            // makes a backlog but no lasting load, and must not switch it on and off.
            const uint64_t holdUs = floodHoldMs() * 1000;
            const double queuedPercent = 100.0 * flood.arrivals * flood.ownCostUs / holdUs;
            if (!flood.on && enter && pendingFanoutRecipients >= enter && queuedPercent >= cfg().relay__compression__floodEnterLoadPercent) {
                setFlood(true, "backlog");
                flood.windowStartUs = nowUs;
                flood.arrivals = 0;
                return;
            }

            const uint64_t elapsedUs = nowUs - flood.windowStartUs;
            if (elapsedUs < holdUs) return;

            if (flood.ownN >= 100) flood.ownCostUs = (double)flood.ownUs / flood.ownN;
            double loadPercent = 100.0 * flood.arrivals * flood.ownCostUs / elapsedUs;

            // floodEnterBacklog = 0 means never start; if it is set to 0 while on, stop on load alone
            if (flood.on && loadPercent < cfg().relay__compression__floodExitLoadPercent && (enter == 0 || pendingFanoutRecipients < enter)) {
                setFlood(false, "load");
            }

            flood.windowStartUs = nowUs;
            flood.arrivals = 0;
            flood.ownUs = flood.ownN = 0;
        };

        for (auto &newMsg : newMsgs) {
            if (auto msg = std::get_if<MsgWebsocket::Send>(&newMsg.msg)) {
                if (msg->sub && !subOutputAllowed(msg->connId, msg->sub->subId, msg->sub->generation, msg->sub->terminal)) continue;
                doSend(msg->connId, msg->payload, uWS::OpCode::TEXT);
            } else if (auto msg = std::get_if<MsgWebsocket::SendBinary>(&newMsg.msg)) {
                doSend(msg->connId, msg->payload, uWS::OpCode::BINARY);
            } else if (auto msg = std::get_if<MsgWebsocket::SendEventToBatch>(&newMsg.msg)) {
                // Delivered below, after the other messages (see PendingFanout)
                pendingFanoutRecipients += msg->list.size();
                flood.arrivals += msg->list.size();
                pendingFanout.push_back(PendingFanout{ std::move(*msg) });
            } else if (auto msg = std::get_if<MsgWebsocket::SubOpen>(&newMsg.msg)) {
                auto it = connIdToConnection.find(msg->connId);
                if (it != connIdToConnection.end()) it->second->subGenerations.insert_or_assign(msg->subId, msg->generation);
            } else if (auto msg = std::get_if<MsgWebsocket::SubClose>(&newMsg.msg)) {
                auto it = connIdToConnection.find(msg->connId);
                if (it != connIdToConnection.end()) it->second->subGenerations.erase(msg->subId);
            } else if (std::get_if<MsgWebsocket::GracefulShutdown>(&newMsg.msg)) {
                if (gracefulShutdown) continue;
                LW << "Initiating graceful shutdown: " << connIdToConnection.size() << " connections remaining";
                gracefulShutdown = true;
                pendingStopListening = true; // stopListening() closes the listen poll: defer it
                armDeferred();
            }
        }

        updateFlood();

        // Out of time: let the event loop serve the sockets, then come back here
        if (deliverFanout()) {
            hubTrigger->send();
        } else if (flood.on && !floodTimerArmed) {
            floodTimerArmed = true;
            floodTimer->start([](uS::Timer *t){
                t->stop(); // one-shot (see armDeferred)
                (*static_cast<std::function<void()> *>(t->getData()))();
            }, (int) floodHoldMs() + 1, 0);
        }
    };

    deferredCb = [&]{
        deferredTimerArmed = false;
        auto connIds = std::move(pendingTerminations);
        pendingTerminations.clear();

        for (auto connId : connIds) {
            auto it = connIdToConnection.find(connId);
            if (it == connIdToConnection.end()) continue; // already disconnected meanwhile
            // terminate() invokes onDisconnection (which deletes the Connection)
            // and then drains the queued sends with ws == nullptr callbacks.
            it->second->websocket->terminate();
        }

        if (pendingStopListening) {
            pendingStopListening = false;
            hubGroup->stopListening();
            // onDisconnection exits once the last connection is gone; if there
            // are none left already, no onDisconnection will ever come.
            LI << "Graceful shutdown in progress: " << connIdToConnection.size() << " connections remaining";
            if (connIdToConnection.size() == 0) {
                LW << "All connections closed, shutting down";
                ::exit(0);
            }
        }
    };

    deferredTimer = new uS::Timer(hub.getLoop());
    deferredTimer->setData(&deferredCb);

    floodTimerCb = [&]{
        floodTimerArmed = false;
        hubTrigger->send();
    };
    floodTimer = new uS::Timer(hub.getLoop());
    floodTimer->setData(&floodTimerCb);

    hubTrigger = new uS::Async(hub.getLoop());
    hubTrigger->setData(&asyncCb);

    hubTrigger->start([](uS::Async *a){
        auto *r = static_cast<std::function<void()> *>(a->getData());
        (*r)();
    });



    int port = cfg().relay__port;

    std::string bindHost = cfg().relay__bind;

    if (!hub.listen(bindHost.c_str(), port, nullptr, uS::REUSE_PORT, hubGroup)) throw herr("unable to listen on port ", port);

    LI << "Started websocket server on " << bindHost << ":" << port;

    hub.run();

    deferredTimer->stop();
    deferredTimer->close();
    floodTimer->stop();
    floodTimer->close();
}
