#pragma once

#include <string>
#include <string_view>
#include <optional>

#include <tao/json.hpp>


// The "new" request line for a writePolicy plugin (without the trailing newline).
//
// pluginRequestFromValue() is the general form. pluginRequestFromJsonStr() produces
// the same bytes from an event that is already normalised JSON (as made by
// parseAndVerifyEvent: tao::json output of a value, so re-parsing and
// re-serialising it gives the same string), without parsing it again. The keys
// are written in the order tao::json uses for objects (sorted).

inline std::string pluginRequestFromValue(const tao::json::value &evJson, int64_t receivedAt, const std::string &sourceType, const std::string &sourceInfo, const std::string &authedHex) {
    auto request = tao::json::value({
        { "type", "new" },
        { "event", evJson },
        { "receivedAt", receivedAt },
        { "sourceType", sourceType },
        { "sourceInfo", sourceInfo },
    });

    if (authedHex.size()) request["authed"] = authedHex;

    return tao::json::to_string(request);
}

inline std::string pluginRequestFromJsonStr(std::string_view evJsonStr, int64_t receivedAt, const std::string &sourceType, const std::string &sourceInfo, const std::string &authedHex) {
    std::string out;
    out.reserve(evJsonStr.size() + sourceInfo.size() + authedHex.size() + 100);

    out += '{';
    if (authedHex.size()) {
        out += "\"authed\":";
        out += tao::json::to_string(tao::json::value(authedHex));
        out += ',';
    }
    out += "\"event\":";
    out += evJsonStr;
    out += ",\"receivedAt\":";
    out += tao::json::to_string(tao::json::value(receivedAt));
    out += ",\"sourceInfo\":";
    out += tao::json::to_string(tao::json::value(sourceInfo));
    out += ",\"sourceType\":";
    out += tao::json::to_string(tao::json::value(sourceType));
    out += ",\"type\":\"new\"}";

    return out;
}


// The "id" string of an event in normalised JSON, exactly as the client sent it
// (the id check against the plugin's answer compares strings, and hex in any case
// or with a 0x prefix is accepted for the event itself). Keys are sorted, so "id"
// follows "content" and "created_at"; a quote inside a string value is always
// escaped, so ,"id":" cannot occur inside one. Returns nullopt if not found.
inline std::optional<std::string> eventIdFromJsonStr(std::string_view evJsonStr) {
    static constexpr std::string_view key = ",\"id\":\"";
    auto start = evJsonStr.find(key);
    if (start == std::string_view::npos) return std::nullopt;
    start += key.size();
    auto end = evJsonStr.find('"', start);
    if (end == std::string_view::npos) return std::nullopt;
    auto id = evJsonStr.substr(start, end - start);
    if (id.find('\\') != std::string_view::npos) return std::nullopt;
    return std::string(id);
}
