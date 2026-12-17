# strfry testing docs

Tests should be run from the *root* of the project.

## Tests for event writing, including replacements, deletions, etc:

    node test/writeTest.js

## Restricted read tests (REQ/COUNT/negentropy + ReadRestrictor logic):

    node test/readRestrictTest.js

## Privileged reader tests (relay.auth.privilegedReaders, NIP-11 push_gateway):

    node test/tests/privilegedReadTest.js

Unit tests of the read policy (CIDR parsing, privileged-reader matching):

    make test-readpolicy

## Restricted COUNT / negentropy tests:

    node test/tests/restrictedCountNegTest.js

## Restricted REQ limit tests (hidden events don't take limit slots):

    node test/tests/restrictedLimitTest.js

## Fan-out chunking tests (writer batch cap, fan-out timeslices, shared compression):

    node test/tests/fanoutChunkingTest.js

Unit tests of the shared permessage-deflate payloads:

    make test-shareddeflate

## Client message nesting depth (messages nested deeper than the limit get a NOTICE):

    node test/tests/jsonDepthTest.js

## dict compress with an event larger than events.maxEventSize (left uncompressed, every event stays readable):

    node test/tests/dictCompressTest.js

## A deletion request against a deletion request has no effect (NIP-09):

    node test/tests/deletionOfDeletionTest.js

## Relay log lines name the connection and its address ([connId IP]):

    node test/tests/relayLogIpTest.js

Unit tests of renderIP (an address of unexpected length renders as "unknown"):

    make test-renderip

## The write policy plugin gets the authenticated key for every event on an AUTHed connection:

    node test/tests/pluginAuthedTest.js

## LMDB meta pages are synced at commit (`strfry info` reports it):

    node test/tests/metaSyncTest.js

## Fuzz tests

Note that these tests need a well populated DB. For best coverage, use the [wellordered 500k](https://wiki.wellorder.net/wiki/nostr-datasets/) data-set:

    zstdcat ../nostr-dumps/nostr-wellorder-early-500k-v1.jsonl.zst | ./strfry import

If successful, these tests will run forever, so you can run them overnight to see if any errors occur.

The tests are deterministic, but you can change the seed by setting the `SEED` env variable.

These commands test the query engine, with and without `limit`:

    perl test/filterFuzzTest.pl scan-limit
    perl test/filterFuzzTest.pl scan

These commands test the monitor engine:

    perl test/filterFuzzTest.pl monitor
