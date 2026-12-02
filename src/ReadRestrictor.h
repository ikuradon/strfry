#pragma once

#include <string_view>

#include "PackedEvent.h"
#include "config.h"
#include "filters.h"

#include "golpe.h"

struct ReadRestrictor {
private:
    // Per-thread cache: restrictedKinds() is called concurrently from every
    // ingester / reqWorker / reqMonitor thread, and the lazy (re)initialisation
    // below mutates the set. A shared static set is a data race (heap
    // corruption) on the first REQs after startup and after every config reload.
    inline static thread_local uint64_t configVer = 0;
    inline static thread_local flat_hash_set<uint64_t> restrictedKinds_;

public:
    static flat_hash_set<uint64_t>& restrictedKinds() {
        // Take the string and the version from the same ConfigValues snapshot
        // (old snapshots are never freed), so a reload landing between parsing
        // and recording the version can't tag the old set with the new version.
        const auto &c = cfg();
        if (configVer != c.version()) {
            parseCommaSeparatedKinds(c.relay__auth__restrictedReadKinds, restrictedKinds_);
            configVer = c.version();
        }
        return restrictedKinds_;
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

    // Returns true if the event should be sent to the subscriber
    static bool shouldSendToSubscriber(const PackedEventView &packed, const Bytes32 &subscriberAuthedPubkey) {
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

        return involved;
    }
};
