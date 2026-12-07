// COUNT and negentropy must not disclose restricted kinds (relay.auth.restrictedReadKinds)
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
const mallory = newKey(); // AUTHed, not involved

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

async function count(client, subId, ...filters) {
  client.send(["COUNT", subId, ...filters]);
  const res = await client.waitFor((m) => m[1] === subId, 4_000);
  expect(res[0] === "COUNT", `COUNT ${subId} failed: ${JSON.stringify(res)}`);
  return res[2].count;
}

async function testCountExcludesRestricted() {
  const anon = await connect();
  expect(
    (await count(anon, "c-all", {})) === PUBLIC_EVENTS,
    "kindless COUNT from an anonymous client counts only public events",
  );
  expect(
    (await count(anon, "c-p", { "#p": [alice.pub] })) === 0,
    "COUNT by #p doesn't reveal DMs to a recipient",
  );
  expect(
    (await count(anon, "c-mixed", { kinds: [1] }, {})) === PUBLIC_EVENTS,
    "mixed filter group",
  );
  await anon.close();

  const m = await authed(mallory);
  expect(
    (await count(m, "c-m", {})) === PUBLIC_EVENTS,
    "AUTHed client not involved: public events only",
  );
  await m.close();

  const a = await authed(alice);
  expect(
    (await count(a, "c-a", {})) === PUBLIC_EVENTS + 2,
    "recipient counts its own DMs",
  );
  await a.close();
  pass("testCountExcludesRestricted");
}

function syncNeed(filter) {
  cleanDb(syncDbDir);
  writeConfig(config(syncDbDir, 40560), syncCfgPath);
  const res = runStrfry(
    ["--config", syncCfgPath, "sync", wsUrl, "--filter", filter, "--print-missing", "--timeout", "10"],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  expect(res.status === 0, `sync failed: ${res.stderr || res.stdout}`);
  return res.stdout.trim().split("\n").filter((l) => l.startsWith("need,")).length;
}

function testNegentropyTreeExcludesRestricted() {
  // operator-built trees covering restricted kinds
  const kindless = JSON.stringify({ authors: [ids[0].pub] }); // ids[0] wrote public-1 and dm-1
  for (const filter of ['{"kinds":[1,4]}', kindless]) {
    const add = runStrfry(["--config", cfgPath, "negentropy", "add", filter], { stdio: ["ignore", "pipe", "pipe"] });
    expect(add.status === 0, `negentropy add: ${add.stderr}`);
    const id = add.stdout.match(/created tree (\d+)/)[1];
    const build = runStrfry(["--config", cfgPath, "negentropy", "build", id], { stdio: ["ignore", "pipe", "pipe"] });
    expect(build.status === 0, `negentropy build: ${build.stderr}`);
  }
  expect(syncNeed('{"kinds":[1,4]}') === PUBLIC_EVENTS, "tree for kinds 1,4 exposes only public ids");
  expect(syncNeed(kindless) === 1, "kindless tree exposes only public ids");
  pass("testNegentropyTreeExcludesRestricted");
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
    for (const t of [testCountExcludesRestricted, testNegentropyProtocolErrorKeepsRelayUp, testNegentropyTreeExcludesRestricted]) {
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
