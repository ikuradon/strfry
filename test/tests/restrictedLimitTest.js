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
const MAX_FILTER_LIMIT = 5; // also the bound on skipped hidden events per filter

const pass = (msg) => console.log(`Pass: ${msg}`);
function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

const bob = getPublicKey(generateSecretKey());

const A = 0; // newest event is a DM, one older public event
const C = 1; // public event behind more hidden DMs than the bound
const D = 2; // public event behind fewer hidden DMs than the bound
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

async function testSkippingIsBounded() {
  const c = await connect();
  // more hidden matches than the bound: the filter gives up (no unbounded scan)
  const evs = await req(c, "c1", { authors: [ids[C].pub], limit: 1 });
  expect(evs.length === 0, "the scan stops after maxFilterLimit hidden events");
  // a narrower filter still finds it
  const evs2 = await req(c, "c2", { authors: [ids[C].pub], kinds: [1], limit: 1 });
  expect(evs2.length === 1 && evs2[0].content === "c-public", "kinds-scoped filter finds the public event");
  await c.close();
  pass("testSkippingIsBounded");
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

  addEvent(cfgPath, { kind: 1, from: D, content: "d-public" });
  for (let i = 0; i < MAX_FILTER_LIMIT - 2; i++) addEvent(cfgPath, { kind: 1059, from: D, tags: [["p", bob]], content: `d-wrap-${i}` });

  let relayLogs = "";
  const relay = spawn("./strfry", ["--config", cfgPath, "relay"], { stdio: ["ignore", "pipe", "pipe"] });
  relay.stdout.on("data", (d) => (relayLogs += d.toString()));
  relay.stderr.on("data", (d) => (relayLogs += d.toString()));

  try {
    await waitForRelay(wsUrl);
    const failures = [];
    for (const t of [testHiddenEventsDontTakeLimitSlots, testInvolvedReaderStillSeesRestricted, testSkippingIsBounded]) {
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
