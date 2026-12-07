#pragma once

#include <memory>
#include <string>
#include <vector>

#include "PackedEvent.h"
#include "ReadPolicy.h"
#include "config.h"
#include "filters.h"

#include "golpe.h"

struct ReadRestrictor {
    static std::shared_ptr<const ReadPolicy> buildPolicy(const ConfigValues &c, std::vector<std::string> *warnings = nullptr) {
        flat_hash_set<uint64_t> kinds;
        parseCommaSeparatedKinds(c.relay__auth__restrictedReadKinds, kinds);
        return ReadPolicy::make(c.version(), std::move(kinds), c.relay__auth__restrictReadToInvolvedPubkey,
                                c.relay__auth__privilegedReaders, c.relay__auth__privilegedReaderSources, warnings);
    }

    // The read policy of the current config, as one immutable snapshot: take
    // it once per decision and use it for every predicate of that decision.
    //
    // Per-thread cache, rebuilt when the config version changes. The version
    // and the strings come from the same ConfigValues (old ones are never
    // freed), so a snapshot is never tagged with a version it wasn't built from.
    static std::shared_ptr<const ReadPolicy> policy() {
        thread_local std::shared_ptr<const ReadPolicy> cached;
        const auto &c = cfg();
        if (!cached || cached->version != c.version()) cached = buildPolicy(c);
        return cached;
    }

    // True if every filter only matches restricted kinds
    static bool isFilterGroupFullyRestricted(const NostrFilterGroup &fg) {
        auto pol = policy();
        if (pol->restrictedKinds.empty() || fg.filters.empty()) return false;
        for (const auto &f : fg.filters) {
            if (!f.kinds) return false;
            for (size_t i = 0; i < f.kinds->size(); ++i) {
                if (!pol->isRestricted(f.kinds->at(i))) return false;
            }
        }
        return true;
    }

    // COUNT of filters naming restricted kinds must be scoped to the AUTHed
    // pubkey. Other restricted events (eg kindless filters) are excluded per
    // event by the ReqWorker.
    static bool isFilterAllowedToCount(const NostrFilterGroup &fg, Bytes32 pubkey) {
        auto pol = policy();
        if (pol->restrictedKinds.empty()) return true;

        for (const auto &f: fg.filters) {
            if (!f.kinds) continue;
            bool hasSomeRestrictedKind = false;
            for (size_t i = 0; i < f.kinds->size(); ++i) {
                if (pol->isRestricted(f.kinds->at(i))) {
                    hasSomeRestrictedKind = true;
                    break;
                }
            }
            if (hasSomeRestrictedKind) {
                if (pubkey.isNull()) return false;
                if (!pol->restrictReadToInvolvedPubkey) continue;
                bool authorScoped = f.authors && ReadPolicy::allPubkeysMatch(*f.authors, pubkey);
                bool pScoped = false;
                if (auto it = f.tags.find('p'); it != f.tags.end()) {
                    pScoped = ReadPolicy::allPubkeysMatch(it->second, pubkey);
                }
                if (!authorScoped && !pScoped) return false;
            }
        }
        return true;
    }

    // Ordinary read check (no grant), with one policy snapshot
    static bool shouldSendToSubscriber(const PackedEventView &packed, const Bytes32 &subscriberAuthedPubkey) {
        return policy()->decide(packed, ReaderAuth{ subscriberAuthedPubkey, PeerAddr() }, false).allowed;
    }
};
