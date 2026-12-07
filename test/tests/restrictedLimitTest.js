// REQ limit must not disclose restricted events (relay.auth.restrictedReadKinds):
// events a reader may not see don't take limit slots
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import WebSocket from "ws";
import { generateSecretKey, getPublicKey } from "@nostr/tools";
import { WsClient, waitForRelay } from "../utils/websocketClient.js";
import { writeConfig, addEvent, cleanDb, config } from "../utils/relay.js";
import { signEvent } from "../utils/events.js";
import ids from "../utils/dummyIds.json" with { type: "json" };

const workDir = path.join(os.tmpdir(), "strfry-tests");
const dbDir = path.join(workDir, "limit-db");
const cfgPath = path.join(workDir, "limit.conf");
const port = 40561;
const wsUrl = `ws://127.0.0.1:${port}`;
const MAX_FILTER_LIMIT = 5; // hidden events beyond this must still be skipped

const pass = (msg) => console.log(`Pass: ${msg}`);
function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

const bob = getPublicKey(generateSecretKey());

const A = 0; // newest event is a DM, one older public event
const C = 1; // public event behind more hidden DMs than maxFilterLimit
const D = 2; // public event behind a few hidden gift wraps; also the marker author
let aDm; // A's DM

async function connect() {
  const ws = await new Promise((resolve, reject) => {
    const ws = new WebSocket(wsUrl);
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });
  return new WsClient(ws);
}

async function req(client, subId, filter) {
  client.send(["REQ", subId, filter]);
  const msgs = await client.collectUntil((m) => m[0] === "EOSE" && m[1] === subId, 5_000);
  client.send(["CLOSE", subId]);
  return msgs.filter((m) => m[0] === "EVENT" && m[1] === subId).map((m) => m[2]);
}

async function testHiddenEventsDontTakeLimitSlots() {
  const c = await connect();
  // the reviewer's repro: A's newest event is a DM to bob
  let evs = await req(c, "a1", { authors: [ids[A].pub], limit: 1 });
  expect(evs.length === 1 && evs[0].content === "a-public", `limit 1 returns A's newest visible event: ${JSON.stringify(evs)}`);
  evs = await req(c, "a2", { authors: [ids[A].pub], limit: 2 });
  expect(evs.map((e) => e.content).join() === "a-public,a-public-to-bob", "limit 2: A's two newest visible events");
  evs = await req(c, "ap", { authors: [ids[A].pub], "#p": [bob], limit: 1 });
  expect(evs.length === 1 && evs[0].content === "a-public-to-bob", "authors + #p narrowing gives no signal");
  evs = await req(c, "all", { until: aDm.created_at, limit: 2 });
  expect(evs.length === 2 && evs.every((e) => e.kind === 1), "kindless limit fills with visible events");
  evs = await req(c, "d1", { authors: [ids[D].pub], limit: 1 });
  expect(evs.length === 1 && evs[0].content === "d-public", "a few hidden events are skipped");
  await c.close();
  pass("testHiddenEventsDontTakeLimitSlots");
}

async function testInvolvedReaderStillSeesRestricted() {
  const c = await connect();
  c.send(["REQ", "trigger-auth", { kinds: [4] }]);
  const challenge = await c.waitFor((m) => m[0] === "AUTH");
  await c.waitFor((m) => m[0] === "CLOSED" && m[1] === "trigger-auth");
  c.send(["AUTH", signEvent(challenge[1], "wss://relay.test", ids[A].sec)]);
  const ok = await c.waitFor((m) => m[0] === "OK");
  expect(ok[2] === true, `AUTH failed: ${ok[3]}`);
  const evs = await req(c, "a1", { authors: [ids[A].pub], limit: 1 });
  expect(evs.length === 1 && evs[0].content === "a-dm", "the author's own newest event is its DM");
  await c.close();
  pass("testInvolvedReaderStillSeesRestricted");
}

async function testManyHiddenEventsAreSkipped() {
  const c = await connect();
  const evs = await req(c, "c1", { authors: [ids[C].pub], limit: 1 });
  expect(evs.length === 1 && evs[0].content === "c-public", "skipping doesn't stop after maxFilterLimit hidden events");
  await c.close();
  pass("testManyHiddenEventsAreSkipped");
}

// The review probe for a count-based skip cap: a public marker tagging the
// victim, then bisecting `until` must not reveal when the hidden DMs are
const T0 = 1_600_000_000;
const victim = getPublicKey(generateSecretKey());
const SECRET_DM_TIMES = [10, 20, 30, 40, 50, 60, 70, 80, 90]; // more than maxFilterLimit
const MARKER_TIMES = [0, 15, 25];

async function testNoUntilBisectionOracle() {
  const c = await connect();
  let n = 0;
  for (const m of MARKER_TIMES) {
    for (let u = m; u <= 100; u++) {
      const evs = await req(c, `o${n++}`, { "#p": [victim], since: T0 + m, until: T0 + u, limit: 1 });
      const expected = Math.max(...MARKER_TIMES.filter((t) => t >= m && t <= u));
      expect(
        evs.length === 1 && evs[0].created_at === T0 + expected,
        `marker +${m}, until +${u}: expected the marker at +${expected}, got ${JSON.stringify(evs.map((e) => e.created_at - T0))}`,
      );
    }
  }
  await c.close();
  pass("testNoUntilBisectionOracle");
}

async function main() {
  console.log("* restricted REQ limit tests");
  cleanDb(dbDir);
  writeConfig(config(dbDir, port) + `\nrelay { maxFilterLimit = ${MAX_FILTER_LIMIT} }\n`, cfgPath);

  addEvent(cfgPath, { kind: 1, from: A, tags: [["p", bob]], content: "a-public-to-bob" });
  addEvent(cfgPath, { kind: 1, from: A, content: "a-public" });
  aDm = addEvent(cfgPath, { kind: 4, from: A, tags: [["p", bob]], content: "a-dm" });

  addEvent(cfgPath, { kind: 1, from: C, content: "c-public" });
  for (let i = 0; i < MAX_FILTER_LIMIT + 3; i++) addEvent(cfgPath, { kind: 4, from: C, tags: [["p", bob]], content: `c-dm-${i}` });

  for (const d of SECRET_DM_TIMES) addEvent(cfgPath, { kind: 4, from: A, tags: [["p", victim]], content: "secret", created_at: T0 + d });
  for (const m of MARKER_TIMES) addEvent(cfgPath, { kind: 1, from: D, tags: [["p", victim]], content: "marker", created_at: T0 + m });

  addEvent(cfgPath, { kind: 1, from: D, content: "d-public" });
  for (let i = 0; i < MAX_FILTER_LIMIT - 2; i++) addEvent(cfgPath, { kind: 1059, from: D, tags: [["p", bob]], content: `d-wrap-${i}` });

  let relayLogs = "";
  const relay = spawn("./strfry", ["--config", cfgPath, "relay"], { stdio: ["ignore", "pipe", "pipe"] });
  relay.stdout.on("data", (d) => (relayLogs += d.toString()));
  relay.stderr.on("data", (d) => (relayLogs += d.toString()));

  try {
    await waitForRelay(wsUrl);
    const failures = [];
    for (const t of [testHiddenEventsDontTakeLimitSlots, testInvolvedReaderStillSeesRestricted, testManyHiddenEventsAreSkipped, testNoUntilBisectionOracle]) {
      try {
        await t();
      } catch (e) {
        console.log(`FAIL: ${t.name}: ${e.message}`);
        failures.push(t.name);
      }
    }
    expect(relay.exitCode === null, "relay still running");
    expect(failures.length === 0, `failed: ${failures.join(", ")}`);
  } catch (e) {
    throw new Error(`${e && e.stack ? e.stack : e}\n\nRelay logs:\n${relayLogs}`);
  } finally {
    relay.kill("SIGTERM");
    await Promise.race([new Promise((resolve) => relay.once("exit", resolve)), delay(2_000)]);
    if (relay.exitCode === null) relay.kill("SIGKILL");
  }
  console.log("All restricted REQ limit tests passed!");
}

main().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});
