// Checks that SharedDeflate payloads inflate to the original message, both for a
// client that resets its window per message and for one that keeps it (context
// takeover on the client side is allowed even when the server does not use it).
#include "apps/relay/SharedDeflate.h"

#include <cstdlib>
#include <iostream>
#include <random>
#include <string>

namespace {

[[noreturn]] void failTest(const std::string &msg) {
    std::cerr << "FAIL: " << msg << "\n";
    std::exit(EXIT_FAILURE);
}

struct Inflater {
    z_stream strm{};
    Inflater() { if (inflateInit2(&strm, -15) != Z_OK) failTest("inflateInit2"); }
    ~Inflater() { inflateEnd(&strm); }

    // RFC 7692 7.2.2: append 00 00 ff ff, then inflate
    std::string inflateMessage(std::string payload, bool resetFirst) {
        if (resetFirst && inflateReset(&strm) != Z_OK) failTest("inflateReset");
        payload.append("\x00\x00\xff\xff", 4);
        strm.next_in = (Bytef *) payload.data();
        strm.avail_in = (uInt) payload.size();
        std::string out;
        char buf[4096];
        while (true) {
            strm.next_out = (Bytef *) buf;
            strm.avail_out = sizeof(buf);
            int err = inflate(&strm, Z_SYNC_FLUSH);
            if (err != Z_OK && err != Z_BUF_ERROR) failTest("inflate error " + std::to_string(err));
            out.append(buf, sizeof(buf) - strm.avail_out);
            if (strm.avail_in == 0 && strm.avail_out != 0) break;
            if (err == Z_BUF_ERROR) failTest("inflate made no progress");
        }
        return out;
    }
};

std::string makeEvent(std::mt19937 &rng, size_t contentSize) {
    static const char hex[] = "0123456789abcdef";
    auto hexStr = [&](size_t n){ std::string s; for (size_t i = 0; i < n; i++) s += hex[rng() % 16]; return s; };
    std::string content;
    for (size_t i = 0; i < contentSize; i++) content += (char) ('a' + rng() % 26);
    return "{\"id\":\"" + hexStr(64) + "\",\"pubkey\":\"" + hexStr(64) + "\",\"created_at\":1765400000,\"kind\":20001,\"tags\":[[\"g\",\"xn76u\"]],\"content\":\"" + content + "\",\"sig\":\"" + hexStr(128) + "\"}";
}

}

int main() {
    SharedDeflate sd;
    std::mt19937 rng(20261210);
    Inflater perMessage, keepsWindow;
    size_t checked = 0;

    for (size_t contentSize : {0, 1, 20, 300, 5000, 70000}) {
        for (int rep = 0; rep < 20; rep++) {
            std::string evJson = makeEvent(rng, contentSize);
            std::string body;
            if (!sd.compress(evJson + "]", body)) failTest("compress");

            for (std::string subId : std::initializer_list<std::string>{"a", "flood", std::string(64, 'x'), "sub:with\"quote"}) {
                std::string prefix = "[\"EVENT\",\"" + subId + "\",";
                std::string payload;
                SharedDeflate::appendStoredBlock(payload, prefix);
                payload += body;

                std::string expected = prefix + evJson + "]";
                if (perMessage.inflateMessage(payload, true) != expected) failTest("per-message inflate mismatch");
                if (keepsWindow.inflateMessage(payload, false) != expected) failTest("context-takeover inflate mismatch");
                checked++;
            }
        }
    }

    // an empty prefix and an empty body still form valid payloads
    std::string body;
    if (!sd.compress("", body)) failTest("compress empty");
    std::string payload;
    SharedDeflate::appendStoredBlock(payload, "");
    payload += body;
    if (perMessage.inflateMessage(payload, true) != "") failTest("empty");

    std::cout << "SharedDeflate: " << checked << " payloads OK\n";
    return 0;
}
