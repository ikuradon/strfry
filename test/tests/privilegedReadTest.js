// relay.auth.privilegedReaders / privilegedReaderSources and relay.info.pushGateway
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import WebSocket from "ws";
import { generateSecretKey, getPublicKey } from "@nostr/tools";
import { WsClient, waitForRelay } from "../utils/websocketClient.js";
import { writeConfig, addEvent, cleanDb } from "../utils/relay.js";
import { signEvent, bytesToHex, buildEvent } from "../utils/events.js";
import ids from "../utils/dummyIds.json" with { type: "json" };

const workDir = path.join(os.tmpdir(), "strfry-tests");
const dbDir = path.join(workDir, "privileged-read-db");
const cfgPath = path.join(workDir, "privilegedRead.conf");
const port = 40557;
const wsUrl = `ws://127.0.0.1:${port}`;
const httpUrl = `http://127.0.0.1:${port}`;

const pass = (msg) => console.log(`Pass: ${msg}`);
function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

function newKey() {
  const sk = generateSecretKey();
  return { sec: bytesToHex(sk), pub: getPublicKey(sk) };
}

const gateway = newKey(); // the privileged reader
const other = newKey(); // an ordinary AUTHed client
const alice = newKey(); // DM recipients, never involve gateway/other
const bob = newKey();

const SECRET = "secret-dm-content";

function config({
  readers = "",
  sources = "",
  realIpHeader = "",
  pushGateway = "",
} = {}) {
  return `
db = "${dbDir}/"

relay {
  bind = "127.0.0.1"
  port = ${port}
  nofiles = 0
  autoPingSeconds = 0
  realIpHeader = "${realIpHeader}"

  auth {
    enabled = true
    serviceUrl = "wss://relay.test"
    restrictedReadKinds = "4, 1059"
    restrictReadToInvolvedPubkey = true
    privilegedReaders = "${readers}"
    privilegedReaderSources = "${sources}"
  }

  info {
    pushGateway = "${pushGateway}"
  }

  numThreads {
    ingester = 1
    reqWorker = 1
    reqMonitor = 1
    negentropy = 1
  }
}
`;
}

let relayLogs = "";
let reloads = 0;

async function reload(cfg) {
  const before = (relayLogs.match(/CONFIG: successfully installed/g) || [])
    .length;
  writeConfig(config(cfg), cfgPath);
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const n = (relayLogs.match(/CONFIG: successfully installed/g) || []).length;
    if (n > before) {
      reloads++;
      await delay(200); // let the ReadGrantCheck messages be processed
      return;
    }
    await delay(50);
  }
  throw new Error("config reload not applied");
}

async function connect(headers = {}) {
  const ws = await new Promise((resolve, reject) => {
    const ws = new WebSocket(wsUrl, { headers });
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });
  return new WsClient(ws);
}

// AUTH via the challenge a restricted REQ triggers
async function authed(key, headers = {}) {
  const client = await connect(headers);
  client.send(["REQ", "trigger-auth", { kinds: [4] }]);
  const challenge = await client.waitFor((m) => m[0] === "AUTH");
  await client.waitFor((m) => m[0] === "CLOSED" && m[1] === "trigger-auth");
  client.send(["AUTH", signEvent(challenge[1], "wss://relay.test", key.sec)]);
  const ok = await client.waitFor((m) => m[0] === "OK");
  expect(ok[2] === true, `AUTH failed: ${ok[3]}`);
  return client;
}

async function reqEvents(client, subId, filter) {
  client.send(["REQ", subId, filter]);
  const msgs = await client.collectUntil(
    (m) => (m[0] === "EOSE" || m[0] === "CLOSED") && m[1] === subId,
    4_000,
  );
  const last = msgs[msgs.length - 1];
  return {
    closed: last[0] === "CLOSED" ? last : null,
    events: msgs.filter((m) => m[0] === "EVENT" && m[1] === subId).map((m) => m[2]),
  };
}

const dmFilter = { kinds: [4, 1059] };
const restrictedSeedCount = 3;

async function nip11() {
  const res = await fetch(httpUrl, {
    headers: { Accept: "application/nostr+json" },
  });
  return await res.json();
}

function auditLines() {
  return relayLogs
    .split("\n")
    .filter((l) => l.includes("event=privileged_read"));
}

async function testOffByDefault() {
  const gw = await authed(gateway);
  let r = await reqEvents(gw, "off-default", dmFilter);
  expect(r.events.length === 0, "no privileged read with default config");

  const info = await nip11();
  expect(!("push_gateway" in info), "NIP-11 push_gateway omitted by default");

  // a key without any source is still off
  await reload({ readers: gateway.pub });
  r = await reqEvents(gw, "off-no-sources", dmFilter);
  expect(r.events.length === 0, "privilegedReaders without sources is off");
  await gw.close();
  expect(auditLines().length === 0, "no audit line while off");
  pass("testOffByDefault");
}

async function testForgedForwardedForRejected() {
  // only 192.0.2.0/24 is allowed; the client is really 127.0.0.1 but claims
  // to be 192.0.2.10 in the header strfry uses as the client IP
  await reload({
    readers: gateway.pub,
    sources: "192.0.2.0/24",
    realIpHeader: "x-forwarded-for",
  });
  const gw = await authed(gateway, { "X-Forwarded-For": "192.0.2.10" });
  const r = await reqEvents(gw, "forged-xff", dmFilter);
  expect(r.events.length === 0, "forged X-Forwarded-For must not grant reads");
  await gw.close();
  expect(auditLines().length === 0, "no audit line without grant");
  pass("testForgedForwardedForRejected");
}

async function testAuthRequired() {
  // invalid entries are skipped, a bare address is a single host
  await reload({
    readers: `zz, ${gateway.pub.slice(2)} ${gateway.pub}`,
    sources: "bogus, 192.0.2.0/33 2001:db8::/32,127.0.0.1",
    realIpHeader: "x-forwarded-for",
    pushGateway: "https://push.example.com",
  });
  const c = await connect();
  const r = await reqEvents(c, "no-auth", dmFilter);
  expect(
    r.closed && String(r.closed[2]).startsWith("auth-required:"),
    "privileged key still needs AUTH",
  );
  await c.close();
  pass("testAuthRequired");
}

async function testNonPrivilegedUnchanged() {
  const c = await authed(other);
  const r = await reqEvents(c, "other", dmFilter);
  expect(r.events.length === 0, "ordinary AUTHed key sees no foreign DMs");
  const r2 = await reqEvents(c, "other-p", { ...dmFilter, "#p": [alice.pub] });
  expect(r2.events.length === 0, "ordinary key can't read via someone's #p");
  await c.close();
  pass("testNonPrivilegedUnchanged");
}

let gwLive; // kept open for the revocation test

async function testPrivilegedReadsAnyRecipient() {
  const info = await nip11();
  expect(
    info.push_gateway === "https://push.example.com",
    "NIP-11 push_gateway published",
  );

  // a header claiming an outside address doesn't matter: only the peer counts
  const gw = await authed(gateway, { "X-Forwarded-For": "198.51.100.7" });
  let r = await reqEvents(gw, "gw-all", dmFilter);
  expect(
    r.events.length === restrictedSeedCount,
    `privileged reader gets all restricted events (${r.events.length})`,
  );
  expect(
    r.events.some((e) => e.kind === 1059) && r.events.some((e) => e.kind === 4),
    "both kinds 4 and 1059",
  );

  r = await reqEvents(gw, "gw-p", { ...dmFilter, "#p": [alice.pub, bob.pub] });
  expect(r.events.length === restrictedSeedCount, "by #p of other recipients");

  // COUNT keeps today's rule
  gw.send(["COUNT", "gw-count", dmFilter]);
  const cnt = await gw.waitFor((m) => m[1] === "gw-count");
  expect(
    cnt[0] === "CLOSED" && String(cnt[2]).includes("count-failed"),
    "COUNT is not covered by the grant",
  );

  // live events after EOSE
  gw.send(["REQ", "gw-live", dmFilter]);
  await gw.waitFor((m) => m[0] === "EOSE" && m[1] === "gw-live", 4_000);
  addEvent(cfgPath, {
    kind: 4,
    from: 2,
    tags: [["p", bob.pub]],
    content: SECRET + "-live",
  });
  const live = await gw.waitFor(
    (m) => m[0] === "EVENT" && m[1] === "gw-live",
    5_000,
  );
  expect(live[2].content === SECRET + "-live", "live restricted event");
  gwLive = gw;

  const metrics = await (await fetch(`${httpUrl}/metrics`)).text();
  expect(
    /strfry_privileged_read_reqs_total [1-9]/.test(metrics) &&
      /strfry_privileged_read_events_total [1-9]/.test(metrics),
    "privileged read counters",
  );
  pass("testPrivilegedReadsAnyRecipient");
}

function testAuditLine() {
  const lines = auditLines().filter((l) => l.includes("event=privileged_read "));
  // gw-all, gw-p (EOSE) ; gw-live logs at its EOSE too
  expect(lines.length === 3, `one audit line per privileged REQ (${lines.length})`);
  const prefix = gateway.pub.slice(0, 8);
  const all = lines.find((l) => l.includes('filters="kinds=4,1059 authors=0 #p=0"'));
  expect(
    all && all.includes(`pubkey=${prefix} `) && all.includes("results=3") && all.includes("end=eose"),
    `audit line fields: ${all}`,
  );
  expect(
    lines.some((l) => l.includes('filters="kinds=4,1059 authors=0 #p=2"')),
    "audit line has #p count",
  );
  for (const l of auditLines()) {
    expect(!l.includes(gateway.pub), "no full reader pubkey");
  }
  for (const secret of [SECRET, alice.pub, bob.pub, ids[0].pub, ids[1].pub, ids[2].pub]) {
    expect(!relayLogs.includes(secret), "no content or recipient in relay log");
  }
  pass("testAuditLine");
}

async function testReloadRemovingKeyRevokes() {
  await reload({ readers: "", sources: "127.0.0.0/8" });
  const closed = await gwLive.waitFor(
    (m) => m[0] === "CLOSED" && m[1] === "gw-live",
    4_000,
  );
  expect(
    closed[2] === "restricted: read grant revoked",
    `revoked REQ closed with restricted: (${closed[2]})`,
  );
  const r = await reqEvents(gwLive, "gw-after", dmFilter);
  expect(r.events.length === 0, "no privileged read after the key is removed");
  await gwLive.close();
  pass("testReloadRemovingKeyRevokes");
}

async function testReloadNarrowingSourcesRevokes() {
  await reload({ readers: gateway.pub, sources: "127.0.0.0/8" });
  const gw = await authed(gateway);
  gw.send(["REQ", "gw-live2", dmFilter]);
  await gw.waitFor((m) => m[0] === "EOSE" && m[1] === "gw-live2", 4_000);
  // a subscription scoped to the reader itself doesn't use the grant: stays open
  gw.send(["REQ", "gw-own", { ...dmFilter, "#p": [gateway.pub] }]);
  await gw.waitFor((m) => m[0] === "EOSE" && m[1] === "gw-own", 4_000);

  await reload({ readers: gateway.pub, sources: "192.0.2.0/24" });
  const closed = await gw.waitFor((m) => m[0] === "CLOSED", 4_000);
  expect(
    closed[1] === "gw-live2" && String(closed[2]).startsWith("restricted:"),
    "narrowed sources close the grant REQ",
  );
  addEvent(cfgPath, { kind: 4, from: 2, tags: [["p", gateway.pub]], content: "to-gateway" });
  const own = await gw.waitFor((m) => m[1] === "gw-own", 5_000);
  expect(own[0] === "EVENT" && own[2].content === "to-gateway", "own REQ still open");
  await gw.close();
  pass("testReloadNarrowingSourcesRevokes");
}

// import many events in the background, while the test goes on
function importInBackground(events) {
  const proc = spawn("./strfry", ["--config", cfgPath, "import", "--no-verify"], {
    stdio: ["pipe", "ignore", "ignore"],
  });
  proc.stdin.end(events.map((e) => JSON.stringify(e)).join("\n") + "\n");
  return new Promise((resolve) => proc.once("exit", resolve));
}

let burstTs = 1_800_000_000;

async function testRevocationDropsQueuedOutput() {
  await reload({ readers: gateway.pub, sources: "127.0.0.0/8" });
  const gw = await authed(gateway);
  gw.send(["REQ", "burst", { kinds: [4] }]);
  await gw.waitFor((m) => m[0] === "EOSE" && m[1] === "burst", 4_000);

  const events = [];
  for (let i = 0; i < 2000; i++) {
    events.push(buildEvent({ sec: ids[2].sec, pub: ids[2].pub, kind: 4, tags: [["p", bob.pub]], content: `burst-${i}`, created_at: burstTs++ }));
  }
  const imported = importInBackground(events);
  await gw.waitFor((m) => m[0] === "EVENT" && m[1] === "burst", 10_000);
  await reload({ readers: "", sources: "127.0.0.0/8" });
  await imported;

  const msgs = await gw.collectUntil((m) => m[0] === "CLOSED" && m[1] === "burst", 10_000);
  const closed = msgs[msgs.length - 1];
  expect(closed[2] === "restricted: read grant revoked", `CLOSED reason (${closed[2]})`);
  // nothing for the revoked subscription may follow its CLOSED
  await delay(1_000);
  const after = [];
  while (gw.queue.length) after.push(gw.queue.shift());
  expect(
    !after.some((m) => m[1] === "burst"),
    `output for the revoked subscription after CLOSED (${after.length} msgs)`,
  );
  await gw.close();
  pass("testRevocationDropsQueuedOutput");
}

async function testSameIdReplacement() {
  await reload({ readers: gateway.pub, sources: "127.0.0.0/8" });
  const gw = await authed(gateway);
  gw.send(["REQ", "dup", dmFilter]);
  await gw.waitFor((m) => m[0] === "EOSE" && m[1] === "dup", 4_000);
  // replace the grant REQ by an ordinary one with the same id
  gw.send(["REQ", "dup", { kinds: [1] }]);
  await gw.waitFor((m) => m[0] === "EOSE" && m[1] === "dup", 4_000);

  await reload({ readers: "", sources: "127.0.0.0/8" });
  addEvent(cfgPath, { kind: 4, from: 2, tags: [["p", bob.pub]], content: "dup-dm" });
  addEvent(cfgPath, { kind: 1, from: 2, content: "dup-public" });
  const msgs = await gw.collectUntil(
    (m) => m[0] === "EVENT" && m[1] === "dup" && m[2].content === "dup-public",
    5_000,
  );
  expect(
    !msgs.some((m) => m[0] === "CLOSED"),
    "revoking the replaced grant REQ must not close its replacement",
  );
  expect(
    !msgs.some((m) => m[0] === "EVENT" && m[2].kind === 4),
    "replaced grant REQ delivers nothing",
  );
  await gw.close();
  pass("testSameIdReplacement");
}

async function testNip11FollowsReload() {
  await reload({ pushGateway: "https://push2.example.com" });
  expect((await nip11()).push_gateway === "https://push2.example.com", "push_gateway updated on reload");
  await reload({});
  expect(!("push_gateway" in (await nip11())), "push_gateway removed on reload");
  pass("testNip11FollowsReload");
}

async function main() {
  console.log("* privileged reader integration tests");
  cleanDb(dbDir);
  writeConfig(config(), cfgPath);

  addEvent(cfgPath, { kind: 1, from: 0, content: "seed-public" });
  addEvent(cfgPath, { kind: 4, from: 0, tags: [["p", alice.pub]], content: SECRET });
  addEvent(cfgPath, { kind: 4, from: 1, tags: [["p", bob.pub]], content: SECRET });
  addEvent(cfgPath, { kind: 1059, from: 2, tags: [["p", alice.pub]], content: SECRET });

  const relay = spawn("./strfry", ["--config", cfgPath, "relay"], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  relay.stdout.on("data", (d) => (relayLogs += d.toString()));
  relay.stderr.on("data", (d) => (relayLogs += d.toString()));

  try {
    await waitForRelay(wsUrl);
    await testOffByDefault();
    await testForgedForwardedForRejected();
    await testAuthRequired();
    await testNonPrivilegedUnchanged();
    await testPrivilegedReadsAnyRecipient();
    testAuditLine();
    await testReloadRemovingKeyRevokes();
    await testReloadNarrowingSourcesRevokes();
    await testRevocationDropsQueuedOutput();
    await testSameIdReplacement();
    await testNip11FollowsReload();
  } catch (e) {
    throw new Error(`${e && e.stack ? e.stack : e}\n\nRelay logs:\n${relayLogs}`);
  } finally {
    relay.kill("SIGTERM");
    await Promise.race([
      new Promise((resolve) => relay.once("exit", resolve)),
      delay(2_000),
    ]);
    if (relay.exitCode === null) relay.kill("SIGKILL");
  }
  if (process.env.DUMP_RELAY_LOGS) console.log(relayLogs);
  console.log("All privileged reader tests passed!");
}

main().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});
