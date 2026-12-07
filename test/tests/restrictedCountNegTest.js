// COUNT and negentropy of restricted kinds (relay.auth.restrictedReadKinds) are rejected for everyone
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import WebSocket from "ws";
import { generateSecretKey, getPublicKey } from "@nostr/tools";
import { WsClient, waitForRelay } from "../utils/websocketClient.js";
import { writeConfig, addEvent, cleanDb, runStrfry, config } from "../utils/relay.js";
import { signEvent, bytesToHex } from "../utils/events.js";
import ids from "../utils/dummyIds.json" with { type: "json" };

const workDir = path.join(os.tmpdir(), "strfry-tests");
const dbDir = path.join(workDir, "count-neg-db");
const syncDbDir = path.join(workDir, "count-neg-sync-db");
const cfgPath = path.join(workDir, "countNeg.conf");
const syncCfgPath = path.join(workDir, "countNegSync.conf");
const port = 40559;
const wsUrl = `ws://127.0.0.1:${port}`;

const pass = (msg) => console.log(`Pass: ${msg}`);
function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

function newKey() {
  const sk = generateSecretKey();
  return { sec: bytesToHex(sk), pub: getPublicKey(sk) };
}

const alice = newKey(); // DM recipient

const PUBLIC_EVENTS = 2;

let relayLogs = "";

async function connect() {
  const ws = await new Promise((resolve, reject) => {
    const ws = new WebSocket(wsUrl);
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });
  return new WsClient(ws);
}

async function authed(key) {
  const client = await connect();
  client.send(["REQ", "trigger-auth", { kinds: [4] }]);
  const challenge = await client.waitFor((m) => m[0] === "AUTH");
  await client.waitFor((m) => m[0] === "CLOSED" && m[1] === "trigger-auth");
  client.send(["AUTH", signEvent(challenge[1], "wss://relay.test", key.sec)]);
  const ok = await client.waitFor((m) => m[0] === "OK");
  expect(ok[2] === true, `AUTH failed: ${ok[3]}`);
  return client;
}

async function countReply(client, subId, ...filters) {
  client.send(["COUNT", subId, ...filters]);
  return client.waitFor((m) => m[1] === subId, 4_000);
}

const isRestrictedClosed = (m) => m[0] === "CLOSED" && String(m[2]).startsWith("restricted:");

async function testCountOfRestrictedKindsRejected() {
  // any filter that can match a restricted kind, for anyone
  const filters = [[{}], [{ "#p": [alice.pub] }], [{ kinds: [1] }, {}], [{ kinds: [4], authors: [alice.pub] }]];
  const anon = await connect();
  for (const f of filters) {
    expect(isRestrictedClosed(await countReply(anon, "c", ...f)), `anonymous COUNT ${JSON.stringify(f)} rejected`);
  }
  const ok = await countReply(anon, "c-pub", { kinds: [1] });
  expect(ok[0] === "COUNT" && ok[2].count === PUBLIC_EVENTS, "COUNT of unrestricted kinds works");
  await anon.close();

  const a = await authed(alice);
  for (const f of filters) {
    expect(isRestrictedClosed(await countReply(a, "c", ...f)), `recipient COUNT ${JSON.stringify(f)} rejected`);
  }
  await a.close();
  pass("testCountOfRestrictedKindsRejected");
}

// After `sub` was ended, a new public event must not reach it
async function expectSubEnded(client, sub, tag) {
  client.send(["REQ", "probe", { kinds: [1] }]);
  await client.waitFor((m) => m[0] === "EOSE" && m[1] === "probe", 4_000);
  addEvent(cfgPath, { kind: 1, from: 2, content: tag });
  const msgs = await client.collectUntil((m) => m[0] === "EVENT" && m[1] === "probe" && m[2].content === tag, 5_000);
  await delay(500);
  while (client.queue.length) msgs.push(client.queue.shift());
  expect(!msgs.some((m) => m[1] === sub), `nothing more for ${sub}`);
  client.send(["CLOSE", "probe"]);
}

async function testRejectedReplacementRetiresOld() {
  const c = await connect();
  c.send(["REQ", "r", { kinds: [1] }]);
  await c.waitFor((m) => m[0] === "EOSE" && m[1] === "r", 4_000);
  // same id, rejected (not AUTHed): the old REQ ends too
  c.send(["REQ", "r", { kinds: [4] }]);
  const closed = await c.waitFor((m) => m[0] === "CLOSED" && m[1] === "r", 4_000);
  expect(String(closed[2]).startsWith("auth-required:"), "replacement rejected with auth-required");
  await expectSubEnded(c, "r", "after-rejected-replacement");
  await c.close();
  pass("testRejectedReplacementRetiresOld");
}

async function testCountWithSameIdEndsReq() {
  const c = await connect();
  c.send(["REQ", "x", { kinds: [1] }]);
  await c.waitFor((m) => m[0] === "EOSE" && m[1] === "x", 4_000);
  // REQ and COUNT share the subscription id namespace
  const res = await countReply(c, "x", { kinds: [1] });
  expect(res[0] === "COUNT", "COUNT answered");
  await expectSubEnded(c, "x", "after-count-same-id");
  await c.close();
  pass("testCountWithSameIdEndsReq");
}

function sync(filter) {
  cleanDb(syncDbDir);
  writeConfig(config(syncDbDir, 40560), syncCfgPath);
  return runStrfry(
    ["--config", syncCfgPath, "sync", wsUrl, "--filter", filter, "--print-missing", "--timeout", "10"],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
}

function testNegentropyOfRestrictedKindsRejected() {
  const res = sync('{"kinds":[1]}');
  expect(res.status === 0, `public sync failed: ${res.stderr || res.stdout}`);
  const need = res.stdout.trim().split("\n").filter((l) => l.startsWith("need,")).length;
  expect(need >= PUBLIC_EVENTS, "negentropy of unrestricted kinds works");

  // including the full-DB tree ({}) and operator-built trees covering restricted kinds
  const kindless = JSON.stringify({ authors: [ids[0].pub] });
  const add = runStrfry(["--config", cfgPath, "negentropy", "add", '{"kinds":[1,4]}'], { stdio: ["ignore", "pipe", "pipe"] });
  expect(add.status === 0, `negentropy add: ${add.stderr}`);
  for (const filter of ["{}", '{"kinds":[1,4]}', '{"kinds":[1059]}', kindless]) {
    const r = sync(filter);
    const logs = `${r.stdout}\n${r.stderr}`;
    expect(r.status !== 0 && logs.includes("NEG-ERR") && logs.includes("restricted:"), `negentropy ${filter} rejected`);
  }
  pass("testNegentropyOfRestrictedKindsRejected");
}

async function testNegentropyProtocolErrorKeepsRelayUp() {
  const c = await connect();
  // a long invalid initial message, so the session's copy is heap allocated
  c.send(["NEG-OPEN", "neg-bad", { kinds: [1] }, "ff".repeat(200)]);
  const err = await c.waitFor((m) => m[0] === "NEG-ERR" && m[1] === "neg-bad", 4_000);
  expect(String(err[2]).includes("PROTOCOL-ERROR"), "NEG-ERR PROTOCOL-ERROR");
  c.send(["NEG-MSG", "neg-bad", "61"]);
  const err2 = await c.waitFor((m) => m[1] === "neg-bad", 4_000);
  expect(err2[0] === "NEG-ERR" && String(err2[2]).startsWith("closed:"), "session gone after the error");
  c.send(["REQ", "alive", { kinds: [1] }]);
  await c.waitFor((m) => m[0] === "EOSE" && m[1] === "alive", 4_000);
  await c.close();
  pass("testNegentropyProtocolErrorKeepsRelayUp");
}

async function main() {
  console.log("* restricted COUNT / negentropy tests");
  cleanDb(dbDir);
  writeConfig(config(dbDir, port, true), cfgPath);

  addEvent(cfgPath, { kind: 1, from: 0, content: "public-1" });
  addEvent(cfgPath, { kind: 1, from: 1, content: "public-2" });
  addEvent(cfgPath, { kind: 4, from: 0, tags: [["p", alice.pub]], content: "dm-1" });
  addEvent(cfgPath, { kind: 1059, from: 1, tags: [["p", alice.pub]], content: "wrap-1" });
  addEvent(cfgPath, { kind: 4, from: 2, tags: [["p", newKey().pub]], content: "dm-2" });

  const relay = spawn("./strfry", ["--config", cfgPath, "relay"], { stdio: ["ignore", "pipe", "pipe"] });
  relay.stdout.on("data", (d) => (relayLogs += d.toString()));
  relay.stderr.on("data", (d) => (relayLogs += d.toString()));

  try {
    await waitForRelay(wsUrl);
    // independent checks: run all, report every failure
    const failures = [];
    for (const t of [
      testCountOfRestrictedKindsRejected,
      testRejectedReplacementRetiresOld,
      testCountWithSameIdEndsReq,
      testNegentropyProtocolErrorKeepsRelayUp,
      testNegentropyOfRestrictedKindsRejected,
    ]) {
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
  console.log("All restricted COUNT / negentropy tests passed!");
}

main().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});
