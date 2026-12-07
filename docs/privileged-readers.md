# Privileged readers (read grant for an attached push gateway)

By default `relay.auth.restrictedReadKinds` (default `4, 1059`) are only sent to
a NIP-42 authenticated client involved in the event (its author, or named in a
`p` tag) when `relay.auth.restrictReadToInvolvedPubkey` is on.

A push gateway run by the relay operator needs to see these events for all of
its registered users. `relay.auth.privilegedReaders` grants exactly that, to
named pubkeys connecting from named addresses, and nothing else. The feature is
off unless both lists are set.

This relaxes the expectation that DMs are visible only to their participants
(gift wraps stay encrypted, but the gateway learns recipients and timing).
Disclose it in the relay's terms and NIP-11 `description` before enabling it.

## Configuration

    relay {
        auth {
            # hex pubkeys, separated by commas and/or spaces (npub is not accepted)
            privilegedReaders = "<64 hex chars>"

            # CIDRs or single addresses, separated by commas and/or spaces
            privilegedReaderSources = "192.0.2.10/32, 2001:db8::10"
        }

        info {
            # optional: published as "push_gateway" in NIP-11 (empty: omitted)
            pushGateway = "https://push.example.com"
        }
    }

* `privilegedReaders`: default `""` (feature off). Invalid entries are skipped
  with a warning in the log.
* `privilegedReaderSources`: default `""` (never). Each entry is `addr/bits`
  or a bare address (one host), validated in the address's own family
  (`192.0.2.0/24`, `2001:db8::/48`). IPv4-mapped IPv6 peers
  (`::ffff:192.0.2.10`) match IPv4 entries. An IPv4-mapped entry is accepted
  only with a prefix of `/96` to `/128` and then means the IPv4 prefix `/0` to
  `/32` (`::ffff:192.0.2.0/120` is `192.0.2.0/24`); a shorter one would mix
  families and is rejected. Invalid entries are skipped with a warning.
* `info.pushGateway`: default `""`. Adds a top-level `push_gateway` string to
  the NIP-11 document.

All three are reloaded with the rest of the config file; no restart needed.

## What the grant allows

A connection is privileged when, at the time of the check:

1. it has completed NIP-42 AUTH as a pubkey listed in `privilegedReaders`, and
2. the TCP peer address of its socket is inside `privilegedReaderSources`.

A privileged connection's `REQ` receives events of `restrictedReadKinds`
whether or not it is involved, for any filter (`{"kinds":[1059],"#p":[...]}`
for other users, or no `authors`/`#p` at all). Everything else is unchanged:

* Without AUTH, or from any other address, the key gets the ordinary behaviour.
* `COUNT` and negentropy (`NEG-OPEN`) are not covered: they keep the
  ordinary rules (for both, restricted events are only counted or listed for
  a client that may read them).
* Writes are not affected.

### Source address

Only the socket's TCP peer address is checked. `relay.realIpHeader`
(`X-Real-IP`, `X-Forwarded-For`, ...) is never used for this check, even if
configured: anything that can reach the listener can send that header. If the
peer address can't be determined (lookup failure, unsupported address family)
the connection is never privileged.

**Never configure a range that contains a reverse proxy's address** (for
example the network a proxy shares with strfry). Every client the proxy
forwards would then connect from an allowed peer address. The gateway should
connect to strfry directly, and the range should be as narrow as possible:
ideally the gateway's own address (`/32` or `/128`), or a network that only
the gateway and strfry are attached to.

## Revocation

Whether a `REQ` relies on the grant is decided when it arrives. After that the
grant is checked again, against one snapshot of the current config per
decision:

* for every restricted event of such a subscription, when it is selected, and
* again when it is handed to the socket library, if the config changed since
  it was selected. Output handed to the socket library before the new config
  was installed may still reach the client; nothing after.

When a config reload removes the key, or narrows `privilegedReaderSources` so
that the connection's address no longer qualifies, every open subscription of
that connection that relies on the grant is closed with

    ["CLOSED", "<subscription id>", "restricted: read grant revoked"]

Each reload is judged by its own config, so a removal followed quickly by a
restoration still closes the subscriptions opened before the removal.
Subscriptions that do not rely on the grant (for example a filter scoped to the
gateway's own pubkey, or one with no restricted kinds) stay open. The
connection itself stays open; new `REQ`s get the ordinary behaviour.

A `REQ` that re-uses a subscription id replaces the old subscription at once:
nothing of the old one (events, `EOSE`, `CLOSED`) is sent after the new `REQ`
was received, and a revocation of the old one never closes the new one.

## Audit and metrics

Each `REQ` that relies on the grant writes one log line when its stored-event
query ends (`EOSE`), or earlier if it is closed, replaced, revoked or the
connection drops:

    event=privileged_read conn=42 pubkey=1a2b3c4d filters="kinds=4,1059 authors=0 #p=2" results=17 end=eose

* `pubkey`: the first 8 hex characters of the privileged reader's pubkey.
* `filters`: per filter (separated by `;`), the kinds (`*` if none) and the
  number of `authors` and `#p` values. The values themselves are never logged.
* `results`: stored events sent only because of the grant.
* `end`: `eose`, `close`, `replaced`, `revoked`, `rejected` (too many REQs) or
  `disconnect`.

A revocation logs `event=privileged_read_revoked conn=... pubkey=...` per closed
subscription. These audit lines never contain event content, tag values or
recipient pubkeys. This is not true of strfry's log as a whole: the opt-in
`relay.logging.dumpIn*` options log whole messages, including filters and
event payloads.

Prometheus counters (`/metrics`):

* `strfry_privileged_read_reqs_total`: REQs that relied on the grant.
* `strfry_privileged_read_events_total`: events (stored and live) sent only
  because of the grant.

## NIP-70 protected events

Events with a `["-"]` tag are restricted on write only (they must be published
by their authenticated author). strfry does not restrict reading them, so they
need no extra grant and this feature does not change how they are handled.
