#pragma once

#include <functional>
#include <string>
#include <string_view>
#include <vector>

#include "PackedEvent.h"
#include "config.h"
#include "filters.h"

#include "golpe.h"

// What the read path knows about a connection: its NIP-42 pubkey (null if not
// AUTHed) and the TCP peer address of its socket (binary, 4 or 16 bytes).
struct ReaderAuth {
    Bytes32 pubkey;
    std::string peerAddr;
};

struct ReadRestrictor {
private:
    struct Cidr {
        std::string net; // 4 or 16 bytes
        uint64_t bits;
    };

    struct Cache {
        uint64_t configVer = 0;
        flat_hash_set<uint64_t> restrictedKinds;
        flat_hash_set<Bytes32> privilegedReaders;
        std::vector<Cidr> privilegedReaderSources;
    };

    static Cache &cache() {
        // Per-thread cache: these are read concurrently from every ingester /
        // reqWorker / reqMonitor thread, and the lazy (re)initialisation below
        // mutates them. A shared static cache is a data race (heap corruption) on
        // the first REQs after startup and after every config reload.
        thread_local Cache cache_;

        // Take the strings and the version from the same ConfigValues snapshot
        // (old snapshots are never freed), so a reload landing between parsing
        // and recording the version can't tag the old values with the new version.
        const auto &c = cfg();
        if (cache_.configVer != c.version()) {
            parseCommaSeparatedKinds(c.relay__auth__restrictedReadKinds, cache_.restrictedKinds);
            parsePrivilegedReaders(c.relay__auth__privilegedReaders, cache_.privilegedReaders);
            parseCidrs(c.relay__auth__privilegedReaderSources, cache_.privilegedReaderSources);
            cache_.configVer = c.version();
        }
        return cache_;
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

    // Invalid entries are skipped (never widen the grant) with a warning.
    static void parsePrivilegedReaders(std::string_view str, flat_hash_set<Bytes32> &out) {
        out.clear();
        forEachListItem(str, [&](std::string_view item){
            try {
                if (item.size() != 64) throw herr("not 64 hex chars");
                out.insert(Bytes32(from_hex(item)));
            } catch (std::exception &e) {
                LW << "relay.auth.privilegedReaders: ignoring invalid pubkey: " << e.what();
            }
        });
    }

    // "addr/bits" or a bare "addr" (single host). IPv4-mapped IPv6 is folded to IPv4.
    static void parseCidrs(std::string_view str, std::vector<Cidr> &out) {
        out.clear();
        forEachListItem(str, [&](std::string_view item){
            auto slash = item.find('/');
            std::string net = parseIP(std::string(item.substr(0, slash)));
            net = normaliseAddr(net);
            uint64_t bits = net.size() * 8;
            bool ok = net.size() != 0;
            if (ok && slash != std::string_view::npos) {
                auto bitsStr = item.substr(slash + 1);
                ok = !bitsStr.empty() && bitsStr.size() <= 3 && std::all_of(bitsStr.begin(), bitsStr.end(), ::isdigit);
                if (ok) bits = std::stoull(std::string(bitsStr));
                ok = ok && bits <= net.size() * 8;
            }
            if (!ok) {
                LW << "relay.auth.privilegedReaderSources: ignoring invalid CIDR: " << item;
                return;
            }
            out.push_back({ std::move(net), bits });
        });
    }

    static std::string normaliseAddr(std::string addr) {
        static const char v4Mapped[12] = { 0,0,0,0, 0,0,0,0, 0,0,(char)0xff,(char)0xff };
        if (addr.size() == 16 && ::memcmp(addr.data(), v4Mapped, 12) == 0) return addr.substr(12);
        return addr;
    }

    static bool cidrContains(const Cidr &c, const std::string &addr) {
        if (addr.size() != c.net.size()) return false;
        uint64_t full = c.bits / 8, rem = c.bits % 8;
        if (::memcmp(addr.data(), c.net.data(), full) != 0) return false;
        if (rem == 0) return true;
        uint8_t mask = (uint8_t)(0xFF << (8 - rem));
        return ((uint8_t)addr[full] & mask) == ((uint8_t)c.net[full] & mask);
    }


public:
    static flat_hash_set<uint64_t>& restrictedKinds() {
        return cache().restrictedKinds;
    }

    // True if this connection may read restricted kinds of any recipient
    // (relay.auth.privilegedReaders), checked against the current config.
    //
    // Only the TCP peer address counts, never relay.realIpHeader: that header
    // is whatever the client (or anything on the path) sent. So the sources
    // must never cover a reverse proxy's address, or every client it forwards
    // would qualify.
    static bool isPrivilegedReader(const ReaderAuth &reader) {
        if (reader.pubkey.isNull()) return false;
        auto &c = cache();
        if (c.privilegedReaders.empty() || c.privilegedReaderSources.empty()) return false;
        if (!c.privilegedReaders.contains(reader.pubkey)) return false;
        auto addr = normaliseAddr(reader.peerAddr);
        for (const auto &cidr : c.privilegedReaderSources) {
            if (cidrContains(cidr, addr)) return true;
        }
        return false;
    }

    // True if some filter could match restricted events that don't involve
    // the reader, ie a privileged reader receiving them relies on the grant.
    static bool filterGroupNeedsGrant(const NostrFilterGroup &fg, Bytes32 pubkey) {
        if (restrictedKinds().empty() || !cfg().relay__auth__restrictReadToInvolvedPubkey) return false;

        for (const auto &f : fg.filters) {
            bool hasRestrictedKind = !f.kinds;
            for (size_t i = 0; f.kinds && i < f.kinds->size(); ++i) {
                if (restrictedKinds().contains(f.kinds->at(i))) { hasRestrictedKind = true; break; }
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

    static bool isFilterGroupFullyRestricted(const NostrFilterGroup &fg) {
        if (restrictedKinds().empty() || fg.filters.empty()) return false;
        for (const auto& f : fg.filters) {
            if (!isFilterFullyRestricted(f)) return false;
        }
        return true;
    }

    static bool isFilterFullyRestricted(const NostrFilter &filter) {
        if (!filter.kinds) return false;

        for (size_t i = 0; i < filter.kinds->size(); ++i) {
            uint64_t kind = filter.kinds->at(i);

            if (!restrictedKinds().contains(kind)) {
                return false;
            }
        }
        return true;
    }

    static bool isFilterAllowedToCount(const NostrFilterGroup &fg, Bytes32 pubkey) {
        if (restrictedKinds().empty()) return true;

        bool pubkeyIsNull = pubkey.isNull();

        for (const auto &f: fg.filters) {
            if (!f.kinds) continue;
            bool hasSomeRestrictedKind = false;
            for (size_t i = 0; i < f.kinds->size(); ++i) {
                uint64_t kind = f.kinds->at(i);
                if (restrictedKinds().contains(kind)) {
                    hasSomeRestrictedKind = true;
                    break;
                }
            }
            if (hasSomeRestrictedKind) {
                if (pubkeyIsNull) {
                    return false;
                }
                if (!cfg().relay__auth__restrictReadToInvolvedPubkey) {
                    continue;
                }
                bool authorScoped = f.authors && allPubkeysMatch(*f.authors, pubkey);
                bool pScoped = false;
                if (auto it = f.tags.find('p'); it != f.tags.end()) {
                    pScoped = allPubkeysMatch(it->second, pubkey);
                }
                if (!authorScoped && !pScoped) return false;
            }
        }
        return true;
    }

    static bool allPubkeysMatch(const FilterSetBytes& set, Bytes32 authed) {
        if (set.size() == 0) return false;

        for (size_t i = 0; i < set.size(); ++i) {
            Bytes32 val(set.at(i));
            if (val != authed) return false;
        }
        return true;
    }

    // Returns true if the event should be sent to the subscriber.
    // privileged: the subscription may use the privileged-reader grant (the
    // caller has checked isPrivilegedReader()); viaGrant is then set when only
    // the grant allowed this event.
    static bool shouldSendToSubscriber(const PackedEventView &packed, const Bytes32 &subscriberAuthedPubkey, bool privileged = false, bool *viaGrant = nullptr) {
        if (!restrictedKinds().contains(packed.kind())) {
            return true;
        }

        if (subscriberAuthedPubkey.isNull()) {
            return false;
        }

        if(!cfg().relay__auth__restrictReadToInvolvedPubkey) return true;

        bool involved = subscriberAuthedPubkey == packed.pubkey();

        packed.foreachTag([&](char tagName, std::string_view tagVal) {
            if (tagName == 'p' && tagVal.size() == 32) {
                if (subscriberAuthedPubkey == Bytes32(tagVal)) {
                    involved = true;
                    return false;
                }
            }

            return true;
        });

        if (!involved && privileged) {
            if (viaGrant) *viaGrant = true;
            return true;
        }

        return involved;
    }
};
