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

`privilegedReaders`, `privilegedReaderSources`, `restrictedReadKinds` and
`restrictReadToInvolvedPubkey` are read once, at startup, and are **not**
reloaded: a change takes effect when strfry is restarted. If one of them
differs in the config file at a reload, strfry keeps the startup value and
logs a warning (the values themselves are never logged):

    relay.auth.privilegedReaders changed in the config file; restart strfry to apply it (still using the startup value)

(The check compares the file with the file strfry started with, so `--set`
overrides don't trigger it.) `info.pushGateway` is reloaded with the rest of
the config file.

## What the grant allows

A connection is privileged when:

1. it has completed NIP-42 AUTH as a pubkey listed in `privilegedReaders`, and
2. the TCP peer address of its socket is inside `privilegedReaderSources`.

A privileged connection's `REQ` receives events of `restrictedReadKinds`
whether or not it is involved, for any filter (`{"kinds":[1059],"#p":[...]}`
for other users, or no `authors`/`#p` at all). Everything else is unchanged:

* Without AUTH, or from any other address, the key gets the ordinary behaviour.
* `COUNT` and negentropy (`NEG-OPEN`) are not covered. A `COUNT` or
  `NEG-OPEN` whose filter can match a restricted kind (it names one, or has no
  `kinds` at all, eg `{}` or `{"authors":[...]}`) is rejected for everyone,
  privileged, involved or not:

      ["CLOSED", "<id>", "restricted: count of restricted kinds is not supported"]
      ["NEG-ERR", "<id>", "restricted: negentropy of restricted kinds is not supported"]

  A count or a set reconciliation can't leave events out without disclosing
  something about them (limits, totals), so they are not offered. With the
  default `restrictedReadKinds` this includes full-database negentropy sync
  (`{}`): sync named non-restricted kinds instead. This is an intentional
  difference from upstream strfry, which serves full-database sync (and
  counts) regardless of `restrictedReadKinds`. Negentropy never sees
  `AUTH` either, so it could not serve restricted kinds to anybody.
* Writes are not affected.

### `REQ` and `limit`

For every reader (not only privileged ones), a restricted event the reader
may not see is skipped before the filter's `limit` is counted: it takes no
slot, so the stored results of `{"authors":[A],"limit":1}` are A's newest
event *that reader may see*, and the number of results doesn't reveal hidden
events.

Hidden events are skipped however many there are: there is no count-based
cut-off, since where a scan stops would itself be observable. A filter whose
range is mostly hidden events therefore costs scan time, like any other filter
the indexes can't fully answer (strfry checks such candidates one by one);
the scan is time-sliced as usual, so it doesn't block other queries. As a
result, how long a `REQ` takes can reflect how many hidden events lie in the
scanned range, at roughly the same granularity as other post-filtered scans
in upstream strfry.

Live events after `EOSE` have no `limit`, so they aren't affected.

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

There is no revocation at runtime. To revoke a key (or narrow
`privilegedReaderSources`), change the config file and restart strfry; the
restart closes every connection. A reload never widens or narrows the grant.

## Subscription ids, `CLOSE` and replacement

`REQ` and `COUNT` share one subscription-id namespace per connection. A `REQ`
or `COUNT` that re-uses the id of an open subscription replaces it, and a
`CLOSE` ends it. This also holds when the new `REQ`/`COUNT` is rejected
(`auth-required:`, `restricted:`, `bad req:`): the old subscription ends all
the same.

The cutoff is the moment strfry's ingester thread processes the new message
(`CLOSE`, or the replacing `REQ`/`COUNT`) and queues the subscription's end
for the websocket thread. Output of the old subscription (events, `EOSE`,
`CLOSED`, `NOTICE`) that other threads queued for the websocket thread before
that point is still sent, and may reach the client after it sent the message;
output queued after it is dropped.
## Audit and metrics

Each `REQ` that relies on the grant writes one log line when its stored-event
query ends (`EOSE`), or earlier if it is closed, replaced or the
connection drops:

    event=privileged_read conn=42 pubkey=1a2b3c4d filters="kinds=4,1059 authors=0 #p=2" results=17 end=eose

* `pubkey`: the first 8 hex characters of the privileged reader's pubkey.
* `filters`: per filter (separated by `;`), the kinds (`*` if none) and the
  number of `authors` and `#p` values. The values themselves are never logged.
* `results`: stored events selected for the client only because of the
  grant. These are selections: an event that is selected and then dropped
  (the subscription was closed or replaced before it was sent, or the
  connection went away) is still counted, so `results` can exceed what the
  client received.
* `end`: `eose`, `close` (also a rejected replacement), `replaced`, `rejected`
  (too many REQs) or `disconnect`.

These audit lines never contain event content, tag values or
recipient pubkeys. This is not true of strfry's log as a whole: the opt-in
`relay.logging.dumpIn*` options log whole messages, including filters and
event payloads.

Prometheus counters (`/metrics`):

* `strfry_privileged_read_reqs_total`: REQs that relied on the grant.
* `strfry_privileged_read_events_total`: events (stored and live) selected
  only because of the grant. Like `results`, these are selections, not
  deliveries.

## NIP-70 protected events

Events with a `["-"]` tag are restricted on write only (they must be published
by their authenticated author). strfry does not restrict reading them, so they
need no extra grant and this feature does not change how they are handled.
