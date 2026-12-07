#pragma once

// Read policy for restricted kinds (relay.auth.restrictedReadKinds and
// relay.auth.privilegedReaders). Built once at startup: these settings are
// not reloaded.
// No dependency on cfg() or logging, so it can be unit tested.

#include <arpa/inet.h>

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "golpe.h"

#include "Bytes32.h"
#include "PackedEvent.h"
#include "filters.h"


// Raw socket peer address: 4 or 16 bytes, or empty if unknown (peer lookup
// failed, unsupported address family). Never derived from a header.
struct PeerAddr {
    uint8_t len = 0;
    char buf[16] = {};

    PeerAddr() {}
    explicit PeerAddr(std::string_view raw) {
        if (raw.size() != 4 && raw.size() != 16) return;
        len = (uint8_t)raw.size();
        ::memcpy(buf, raw.data(), len);
    }

    std::string_view sv() const { return std::string_view(buf, len); }
};

// What the read path knows about a connection: its NIP-42 pubkey (null if not
// AUTHed) and the socket peer address.
struct ReaderAuth {
    Bytes32 pubkey;
    PeerAddr peer;
};


struct Cidr {
    std::string net; // 4 or 16 bytes
    uint64_t bits;

    static std::string_view foldV4Mapped(std::string_view addr) {
        static const char v4Mapped[12] = { 0,0,0,0, 0,0,0,0, 0,0,(char)0xff,(char)0xff };
        if (addr.size() == 16 && ::memcmp(addr.data(), v4Mapped, 12) == 0) return addr.substr(12);
        return addr;
    }

    // "addr/bits" or a bare "addr" (one host), validated in the address's own
    // family. An IPv4-mapped IPv6 prefix (::ffff:a.b.c.d/96..128) becomes the
    // IPv4 prefix /0..32; a shorter one would mix families and is rejected.
    // Returns false with err set on any invalid input.
    static bool parse(std::string_view item, Cidr &out, std::string &err) {
        if (item.empty() || item.size() > 64) { err = "bad length"; return false; }
        for (char c : item) {
            bool ok = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') || c == '.' || c == ':' || c == '/';
            if (!ok) { err = "invalid character"; return false; }
        }

        auto slash = item.find('/');
        std::string addrStr(item.substr(0, slash));
        bool v6 = addrStr.find(':') != std::string::npos;

        unsigned char buf[16];
        if (inet_pton(v6 ? AF_INET6 : AF_INET, addrStr.c_str(), buf) != 1) { err = "invalid address"; return false; }
        std::string net((char*)buf, v6 ? 16 : 4);
        uint64_t maxBits = net.size() * 8, bits = maxBits;

        if (slash != std::string_view::npos) {
            auto bitsStr = item.substr(slash + 1);
            if (bitsStr.empty() || bitsStr.size() > 3) { err = "invalid prefix length"; return false; }
            bits = 0;
            for (char c : bitsStr) {
                if (c < '0' || c > '9') { err = "invalid prefix length"; return false; }
                bits = bits * 10 + (c - '0');
            }
            if (bits > maxBits) { err = "prefix length too long"; return false; }
        }

        if (v6 && foldV4Mapped(net).size() == 4) {
            if (bits < 96) { err = "IPv4-mapped prefix shorter than /96 is ambiguous"; return false; }
            net = net.substr(12);
            bits -= 96;
        }

        out = Cidr{ std::move(net), bits };
        return true;
    }

    bool contains(std::string_view addr) const {
        addr = foldV4Mapped(addr);
        if (addr.size() != net.size()) return false;
        uint64_t full = bits / 8, rem = bits % 8;
        if (::memcmp(addr.data(), net.data(), full) != 0) return false;
        if (rem == 0) return true;
        uint8_t mask = (uint8_t)(0xFF << (8 - rem));
        return ((uint8_t)addr[full] & mask) == ((uint8_t)net[full] & mask);
    }
};


struct ReadPolicy {
    flat_hash_set<uint64_t> restrictedKinds;
    bool restrictReadToInvolvedPubkey = true;
    flat_hash_set<Bytes32> privilegedReaders;
    std::vector<Cidr> privilegedReaderSources;

    // Invalid list entries are skipped (they never widen the grant) and
    // reported in warnings.
    static std::shared_ptr<const ReadPolicy> make(flat_hash_set<uint64_t> restrictedKinds, bool restrictReadToInvolvedPubkey,
                                                  std::string_view privilegedReaders, std::string_view privilegedReaderSources,
                                                  std::vector<std::string> *warnings = nullptr) {
        auto p = std::make_shared<ReadPolicy>();
        p->restrictedKinds = std::move(restrictedKinds);
        p->restrictReadToInvolvedPubkey = restrictReadToInvolvedPubkey;

        forEachListItem(privilegedReaders, [&](std::string_view item){
            bool ok = item.size() == 64 && std::all_of(item.begin(), item.end(), [](char c){
                return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
            });
            if (ok) p->privilegedReaders.insert(Bytes32(from_hex(item)));
            else if (warnings) warnings->push_back("relay.auth.privilegedReaders: ignoring invalid pubkey (not 64 hex chars)");
        });

        forEachListItem(privilegedReaderSources, [&](std::string_view item){
            Cidr c;
            std::string err;
            if (Cidr::parse(item, c, err)) p->privilegedReaderSources.push_back(std::move(c));
            else if (warnings) warnings->push_back(std::string("relay.auth.privilegedReaderSources: ignoring invalid entry: ") + err);
        });

        return p;
    }

    static void forEachListItem(std::string_view str, const std::function<void(std::string_view)> &cb) {
        size_t pos = 0;
        while (pos < str.size()) {
            size_t end = str.find_first_of(", \t\n", pos);
            if (end == std::string_view::npos) end = str.size();
            if (end > pos) cb(str.substr(pos, end - pos));
            pos = end + 1;
        }
    }

    bool isRestricted(uint64_t kind) const {
        return restrictedKinds.contains(kind);
    }

    // True if this connection may read restricted kinds of any recipient.
    // Only the socket peer address counts (never relay.realIpHeader), and an
    // unknown peer is never privileged.
    bool isPrivilegedReader(const Bytes32 &pubkey, const PeerAddr &peer) const {
        if (pubkey.isNull() || peer.len == 0) return false;
        if (!privilegedReaders.contains(pubkey)) return false;
        for (const auto &c : privilegedReaderSources) {
            if (c.contains(peer.sv())) return true;
        }
        return false;
    }

    bool isPrivilegedReader(const ReaderAuth &reader) const {
        return isPrivilegedReader(reader.pubkey, reader.peer);
    }

    static bool isInvolved(const PackedEventView &packed, const Bytes32 &pubkey) {
        if (pubkey == packed.pubkey()) return true;
        bool involved = false;
        packed.foreachTag([&](char tagName, std::string_view tagVal) {
            if (tagName == 'p' && tagVal.size() == 32 && pubkey == Bytes32(tagVal)) {
                involved = true;
                return false;
            }
            return true;
        });
        return involved;
    }

    // involved: -1 unknown, 0 no, 1 yes (the reader is the author or in a p tag).
    // grantSub: the subscription was admitted as relying on the grant.
    bool allows(uint64_t kind, int8_t involved, const ReaderAuth &reader, bool grantSub, bool *viaGrant = nullptr) const {
        if (!isRestricted(kind)) return true;
        if (reader.pubkey.isNull()) return false;
        if (!restrictReadToInvolvedPubkey) return true;
        if (involved == 1) return true;
        if (involved == 0 && grantSub && isPrivilegedReader(reader)) {
            if (viaGrant) *viaGrant = true;
            return true;
        }
        return false; // includes unknown involvement: fail closed
    }

    struct Decision {
        bool allowed;
        bool viaGrant;
        int8_t involved;
    };

    Decision decide(const PackedEventView &packed, const ReaderAuth &reader, bool grantSub) const {
        Decision d{ true, false, -1 };
        if (!isRestricted(packed.kind())) return d;
        if (!reader.pubkey.isNull()) d.involved = isInvolved(packed, reader.pubkey) ? 1 : 0;
        d.allowed = allows(packed.kind(), d.involved, reader, grantSub, &d.viaGrant);
        return d;
    }

    // Could a filter of this group match an event of a restricted kind?
    bool mayMatchRestricted(const NostrFilterGroup &fg) const {
        if (restrictedKinds.empty()) return false;
        for (const auto &f : fg.filters) {
            if (!f.kinds) return true;
            for (size_t i = 0; i < f.kinds->size(); ++i) {
                if (isRestricted(f.kinds->at(i))) return true;
            }
        }
        return false;
    }

    static bool allPubkeysMatch(const FilterSetBytes &set, const Bytes32 &pubkey) {
        if (set.size() == 0) return false;
        for (size_t i = 0; i < set.size(); ++i) {
            if (Bytes32(set.at(i)) != pubkey) return false;
        }
        return true;
    }

    // True if some filter could match restricted events that don't involve
    // the reader, ie a privileged reader receiving them relies on the grant.
    bool filterGroupNeedsGrant(const NostrFilterGroup &fg, const Bytes32 &pubkey) const {
        if (restrictedKinds.empty() || !restrictReadToInvolvedPubkey) return false;

        for (const auto &f : fg.filters) {
            bool hasRestrictedKind = !f.kinds;
            for (size_t i = 0; f.kinds && i < f.kinds->size(); ++i) {
                if (isRestricted(f.kinds->at(i))) { hasRestrictedKind = true; break; }
            }
            if (!hasRestrictedKind) continue;
            bool authorScoped = f.authors && allPubkeysMatch(*f.authors, pubkey);
            bool pScoped = false;
            if (auto it = f.tags.find('p'); it != f.tags.end()) pScoped = allPubkeysMatch(it->second, pubkey);
            if (!authorScoped && !pScoped) return true;
        }
        return false;
    }

    // Shape of a filter group for the audit log: kinds, and only the counts
    // of authors / #p values.
    static std::string describeFilterShape(const NostrFilterGroup &fg) {
        std::string out;
        for (const auto &f : fg.filters) {
            if (out.size()) out += ";";
            out += "kinds=";
            if (!f.kinds) {
                out += "*";
            } else {
                for (size_t i = 0; i < f.kinds->size(); ++i) {
                    if (i) out += ",";
                    out += std::to_string(f.kinds->at(i));
                }
            }
            out += " authors=";
            out += std::to_string(f.authors ? f.authors->size() : 0);
            out += " #p=";
            auto it = f.tags.find('p');
            out += std::to_string(it == f.tags.end() ? 0 : it->second.size());
        }
        return out;
    }
};

