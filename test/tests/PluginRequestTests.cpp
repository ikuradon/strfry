// pluginRequestFromJsonStr() must give the same bytes as pluginRequestFromValue()
// for any event as normalised by parseAndVerifyEvent (tao::json output).
#include "PluginRequest.h"

#include <cstdlib>
#include <iostream>
#include <random>
#include <string>
#include <vector>

namespace {

std::string normalise(const std::string &rawEventJson) {
    // as parseAndVerifyEvent() builds jsonStr
    auto origJson = tao::json::from_string(rawEventJson);
    return tao::json::to_string(tao::json::value({
        { "content", &origJson.at("content") },
        { "created_at", &origJson.at("created_at") },
        { "id", &origJson.at("id") },
        { "kind", &origJson.at("kind") },
        { "pubkey", &origJson.at("pubkey") },
        { "sig", &origJson.at("sig") },
        { "tags", &origJson.at("tags") },
    }));
}

}

int main() {
    std::mt19937 rng(20261210);
    const std::vector<std::string> pieces = {
        "a", "Z", " ", "\\\"", "\\\\", "\\/", "\\n", "\\t", "\\r", "\\b", "\\f", "\\u0000", "\\u001f", "\\u00e9",
        "\\ud83d\\ude00", "\xe3\x81\x82", "\xf0\x9f\x98\x80", "<script>", "{}", "[]", ",", ":", "'", "\x7f",
    };
    auto randStr = [&](size_t maxLen){
        std::string s;
        size_t n = rng() % (maxLen + 1);
        for (size_t i = 0; i < n; i++) s += pieces[rng() % pieces.size()];
        return s;
    };
    const std::vector<std::string> sourceInfos = { "192.0.2.1", "2001:db8::1", "", "wss://relay.example/\"x\"\\", "\xe3\x81\x82" };

    size_t checked = 0;
    for (int i = 0; i < 5000; i++) {
        std::string tags = "[";
        size_t nt = rng() % 4;
        for (size_t t = 0; t < nt; t++) {
            if (t) tags += ",";
            tags += "[\"" + randStr(3) + "\",\"" + randStr(6) + "\"]";
        }
        tags += "]";
        // ids as clients may write them: from_hex() also accepts upper case and a 0x prefix
        std::string idStr = (i % 4 == 0) ? std::string(64, 'A') : (i % 4 == 1) ? "0x" + std::string(64, 'a') : (i % 4 == 2) ? "aBcD" + std::string(60, 'e') : std::string(64, 'a');
        // content that looks like the id key: ","id":"fake (escaped in JSON)
        std::string content = randStr(10) + ((i % 5 == 0) ? std::string("\\\",\\\"id\\\":\\\"fake") : std::string()) + randStr(10);
        std::string raw = "{\"sig\":\"" + std::string(128, 'f') + "\",\"kind\":" + std::to_string(rng() % 40000) +
            ",\"extra\":1,\"content\":\"" + content + "\",\"tags\":" + tags + ",\"pubkey\":\"" + std::string(64, 'b') +
            "\",\"id\":\"" + idStr + "\",\"created_at\":" + std::to_string(1700000000 + (rng() % 100000000)) + "}";

        std::string jsonStr = normalise(raw);
        auto evJson = tao::json::from_string(jsonStr);
        int64_t receivedAt = 1765400000 + (int64_t)(rng() % 1000);
        std::string sourceType = (i % 3 == 0) ? "IP4" : (i % 3 == 1) ? "IP6" : "Stream";
        const std::string &sourceInfo = sourceInfos[rng() % sourceInfos.size()];
        std::string authed = (i % 2) ? std::string(64, 'c') : "";

        auto a = pluginRequestFromValue(evJson, receivedAt, sourceType, sourceInfo, authed);
        auto b = pluginRequestFromJsonStr(jsonStr, receivedAt, sourceType, sourceInfo, authed);
        auto idFromStr = eventIdFromJsonStr(jsonStr);
        if (!idFromStr || *idFromStr != evJson.at("id").get_string() || *idFromStr != idStr) {
            std::cerr << "FAIL: id extraction: " << (idFromStr ? *idFromStr : "(none)") << " vs " << idStr << "\n  " << jsonStr << "\n";
            return EXIT_FAILURE;
        }
        if (a != b) {
            std::cerr << "FAIL: request mismatch\n  value:   " << a << "\n  jsonStr: " << b << "\n";
            return EXIT_FAILURE;
        }
        checked++;
    }

    std::cout << "PluginRequest: " << checked << " requests identical, ids extracted\n";
    return 0;
}
