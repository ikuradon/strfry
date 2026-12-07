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
        return ReadPolicy::make(std::move(kinds), c.relay__auth__restrictReadToInvolvedPubkey,
                                c.relay__auth__privilegedReaders, c.relay__auth__privilegedReaderSources, warnings);
    }

    // The read policy, built from the config the relay started with. Its
    // fields are noReload: a changed config file only takes effect on restart.
    // Intentionally never freed (like old configs): threads that are never
    // joined may still use it while static destructors run at exit.
    static const ReadPolicy &policy() {
        static const ReadPolicy *p = new ReadPolicy(*buildPolicy(cfg()));
        return *p;
    }

    // True if every filter only matches restricted kinds
    static bool isFilterGroupFullyRestricted(const NostrFilterGroup &fg) {
        const auto &pol = policy();
        if (pol.restrictedKinds.empty() || fg.filters.empty()) return false;
        for (const auto &f : fg.filters) {
            if (!f.kinds) return false;
            for (size_t i = 0; i < f.kinds->size(); ++i) {
                if (!pol.isRestricted(f.kinds->at(i))) return false;
            }
        }
        return true;
    }

    // Ordinary read check (no grant)
    static bool shouldSendToSubscriber(const PackedEventView &packed, const Bytes32 &subscriberAuthedPubkey) {
        return policy().decide(packed, ReaderAuth{ subscriberAuthedPubkey, PeerAddr() }, false).allowed;
    }
};
