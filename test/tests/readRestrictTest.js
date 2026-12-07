import os from "node:os";
import path from "node:path";
import { openWebSocket, WsClient } from "../utils/websocketClient.js";
import {
  writeConfig,
  addEvent,
  cleanDb,
  runStrfry,
  runRelaySuite,
  config,
} from "../utils/relay.js";
import ids from "../utils/dummyIds.json" with { type: "json" };
import { signEvent } from "../utils/events.js";

const workDir = path.join(os.tmpdir(), "strfry-tests");
const relayDbDir = path.join(workDir, "relay-db");
const syncDbDir = path.join(workDir, "sync-db");
const relayCfgPath = path.join(workDir, "readRestrictRelay.conf");
const syncCfgPath = path.join(workDir, "readRestrictSync.conf");
const relayPort = 40553;

let authChallengeString = null;

const pass = (msg) => console.log(`Pass: ${msg}`);

// pre auth
async function testRestrictedReqAndCountRequireAuth({ wsUrl, client }) {
  client.send(["REQ", "restricted-req", { kinds: [4] }]);
  const authReq = await client.waitFor((m) => m[0] === "AUTH");
  expect(
    typeof authReq[1] === "string" && authReq[1].length > 0,
    "REQ must return AUTH challenge",
  );

  authChallengeString = authReq[1];

  const closedReq = await client.waitFor(
    (m) => m[0] === "CLOSED" && m[1] === "restricted-req",
  );
  expect(
    String(closedReq[2]).startsWith("auth-required:"),
    "REQ must be closed with auth-required",
  );

  client.send(["COUNT", "restricted-count", { kinds: [4] }]);

  const closedCount = await client.waitFor(
    (m) => m[0] === "CLOSED" && m[1] === "restricted-count",
  );
  expect(
    String(closedCount[2]).startsWith("restricted:"),
    "COUNT of restricted kinds must be closed with restricted",
  );
  pass("testRestrictedReqAndCountRequireAuth");
}

async function testCountUnrestrictedAllowed({ wsUrl, client }) {
  client.send(["COUNT", "count-open", { kinds: [1] }]);
  const count = await client.waitFor(
    (m) => m[0] === "COUNT" && m[1] === "count-open",
    4_000,
  );
  expect(
    typeof count[2]?.count === "number",
    "COUNT on unrestricted kinds should return a count body",
  );
  pass("testCountUnrestrictedAllowed");
}

async function testReqWorkerFiltersRestrictedInitialScan({ wsUrl, client }) {
  client.send(["REQ", "mixed-initial", { kinds: [1, 4] }]);
  let msgs = await client.collectUntil(
    (m) => m[0] === "EOSE" && m[1] === "mixed-initial",
    4_000,
  );

  let events = msgs
    .filter((m) => m[0] === "EVENT" && m[1] === "mixed-initial")
    .map((m) => m[2]);
  let kinds = events.map((ev) => ev.kind);
  expect(
    kinds.length >= 1,
    "mixed initial REQ should return at least one event",
  );
  expect(
    kinds.every((k) => k === 1),
    "mixed initial REQ should not return restricted kind 4",
  );

  client.send(["REQ", "omitted-kinds", {}]);
  msgs = await client.collectUntil(
    (m) => m[0] === "EOSE" && m[1] === "omitted-kinds",
    4_000,
  );

  events = msgs
    .filter((m) => m[0] === "EVENT" && m[1] === "omitted-kinds")
    .map((m) => m[2]);
  kinds = events.map((ev) => ev.kind);
  expect(
    kinds.length >= 1,
    "REQ with omitted kinds should return at least one event",
  );
  expect(
    kinds.every((k) => k !== 4),
    "REQ with omitted kinds should not return restricted kind 4",
  );
  pass("testReqWorkerFiltersRestrictedInitialScan");
}

async function testReqMonitorFiltersRestrictedLiveEvents({ wsUrl, client }) {
  client.send(["REQ", "mixed-live", { kinds: [1, 4] }]);
  await client.waitFor((m) => m[0] === "EOSE" && m[1] === "mixed-live", 4_000);

  addEvent(relayCfgPath, {
    kind: 4,
    from: 0,
    tags: [["p", ids[1].pub]],
    content: "live-restricted",
  });
  addEvent(relayCfgPath, { kind: 1, from: 0, content: "live-public" });

  const firstLiveEvent = await client.waitFor(
    (m) =>
      m[0] === "EVENT" &&
      m[1] === "mixed-live" &&
      m[2].content === "live-public",
    5_000,
  );
  expect(
    firstLiveEvent[2].kind === 1,
    "live mixed REQ should deliver kind 1 event",
  );

  pass("testReqMonitorFiltersRestrictedLiveEvents");
}

function syncRejected(filter, wsUrl) {
  cleanDb(syncDbDir);
  writeConfig(config(syncDbDir, 40555), syncCfgPath);

  const syncRes = runStrfry(
    [
      "--config",
      syncCfgPath,
      "sync",
      wsUrl,
      "--filter",
      filter,
      "--print-missing",
      "--timeout",
      "10",
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  const logs = `${syncRes.stdout}\n${syncRes.stderr}`;
  return syncRes.status !== 0 && logs.includes("NEG-ERR") && logs.includes("restricted:");
}

function testNegentropyOfRestrictedKindsRejected({ wsUrl }) {
  // a filter that can match a restricted kind is rejected outright
  for (const filter of ['{"kinds":[1,4]}', '{"kinds":[4]}', '{"authors":["' + ids[0].pub + '"]}']) {
    expect(syncRejected(filter, wsUrl), `negentropy ${filter} should fail with a restricted NEG-ERR`);
  }
  pass("testNegentropyOfRestrictedKindsRejected");
}

// post auth

async function testRestrictedFilterReturnsAllIfAuthenticatedAndInvolvementNotRequired({
  wsUrl,
  client,
}) {
  // send AUTH message with challenge string
  const authEvent = signEvent(
    authChallengeString,
    "wss://relay.test",
    ids[0].sec,
  );
  client.send(["AUTH", authEvent]);

  const authOk = await client.waitFor(
    (m) => m[3] === "successfully authenticated",
    10000,
  );

  expect(
    authOk[0] === "OK",
    "AUTH should return 'successfully authenticated' with 'ok' status",
  );

  // send REQ with mixed filter
  client.send(["REQ", "restricted-auth", { kinds: [4] }]);
  const msgs = await client.collectUntil(
    (m) => m[0] === "EOSE" && m[1] === "restricted-auth",
    4_000,
  );

  const events = msgs
    .filter((m) => m[0] === "EVENT" && m[1] === "restricted-auth")
    .map((m) => m[2]);

  const kinds = events.map((ev) => ev.kind);
  expect(
    kinds.length >= 1,
    "restricted authenticated REQ should return at least one event",
  );
  expect(
    kinds.includes(4),
    "restricted authenticated REQ should return restricted kind 4 events",
  );
  pass(
    "testRestrictedFilterReturnsAllIfAuthenticatedAndInvolvementNotRequired",
  );
}

async function testRestrictedFilterCountAuthenticatedNotScoped({
  wsUrl,
  client,
}) {
  client.send(["COUNT", "count-restricted-unscoped", { kinds: [4] }]);
  const count = await client.waitFor(
    (m) => m[1] === "count-restricted-unscoped",
    4_000,
  );
  expect(
    count[0] === "CLOSED" && String(count[2]).startsWith("restricted:"),
    "COUNT of restricted kinds is rejected even when authenticated",
  );
  pass("testRestrictedFilterCountAuthenticatedNotScoped");
}

async function testOnlyReturnsMyOwnEventsIfInvolvedRequired({ wsUrl, client }) {
  client.send(["REQ", "only-my-own", {}]);
  const msgs = await client.collectUntil(
    (m) => m[0] === "EOSE" && m[1] === "only-my-own",
    4_000,
  );

  const events = msgs
    .filter((m) => m[0] === "EVENT" && m[1] === "only-my-own")
    .map((m) => m[2]);

  expect(
    events.every((ev) => ev.pubkey === ids[0].pub),
    "Must only return my own events when restrictReadToInvolvedPubkey is set",
  );

  pass("testOnlyReturnsMyOwnEventsIfInvolvedRequired");
}

async function testCountRejectedEvenWhenFullyScoped({ wsUrl, client }) {
  for (const filter of [{ kinds: [4] }, { kinds: [4], authors: [ids[0].pub] }, {}]) {
    client.send(["COUNT", "scoped-count", filter]);
    const msg = await client.waitFor((m) => m[1] === "scoped-count");
    expect(
      msg[0] === "CLOSED" && String(msg[2]).startsWith("restricted:"),
      `COUNT ${JSON.stringify(filter)} must be rejected`,
    );
  }
  pass("testCountRejectedEvenWhenFullyScoped");
}

async function testCountUnrestrictedKindsStillWork({ wsUrl, client }) {
  client.send(["COUNT", "public-count", { kinds: [1], authors: [ids[0].pub] }]);
  const msg = await client.waitFor((m) => m[1] === "public-count");
  expect(Number.isFinite(msg[2]?.count), "COUNT of unrestricted kinds returns a number");
  pass("testCountUnrestrictedKindsStillWork");
}

async function authenticate(client) {
  client.send(["REQ", "trigger-auth", { kinds: [4] }]);
  const challenge = await client.waitFor((m) => m[0] === "AUTH");
  await client.waitFor((m) => m[0] === "CLOSED" && m[1] === "trigger-auth");
  client.send(["AUTH", signEvent(challenge[1], "wss://relay.test", ids[0].sec)]);
  const ok = await client.waitFor((m) => m[0] === "OK");
  expect(ok[2] === true, `AUTH failed: ${ok[3]}`);
}

function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

async function main() {
  console.log("* read restriction relay integration tests");

  cleanDb(syncDbDir);
  writeConfig(config(syncDbDir, 40555), syncCfgPath);
  writeConfig(config(relayDbDir, relayPort, false), relayCfgPath);

  await runRelaySuite({
    relayConfigPath: relayCfgPath,
    relayPort: relayPort,
    relayDbPath: relayDbDir,
    tests: async ({ wsUrl, client }) => {
      await testRestrictedReqAndCountRequireAuth({ wsUrl, client });
      await testCountUnrestrictedAllowed({ wsUrl, client });
      await testReqWorkerFiltersRestrictedInitialScan({ wsUrl, client });
      await testReqMonitorFiltersRestrictedLiveEvents({ wsUrl, client });
      testNegentropyOfRestrictedKindsRejected({ wsUrl });
      await testRestrictedFilterReturnsAllIfAuthenticatedAndInvolvementNotRequired(
        { wsUrl, client },
      );
      await testRestrictedFilterCountAuthenticatedNotScoped({ wsUrl, client });
    },
  });

  // the read policy is read at startup only: a different one needs a restart
  writeConfig(config(relayDbDir, relayPort, true), relayCfgPath);
  await runRelaySuite({
    relayConfigPath: relayCfgPath,
    relayPort: relayPort,
    relayDbPath: relayDbDir,
    tests: async ({ wsUrl, client }) => {
      await authenticate(client);
      await testOnlyReturnsMyOwnEventsIfInvolvedRequired({ wsUrl, client });
      await testCountRejectedEvenWhenFullyScoped({ wsUrl, client });
      await testCountUnrestrictedKindsStillWork({ wsUrl, client });
    },
  });
  console.log("All read restriction tests passed!");
}

main().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});
