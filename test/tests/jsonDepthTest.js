// Nesting depth limit for client messages: messages nested deeper than the
// limit are refused with a NOTICE, the connection and the relay keep working,
// and ordinary messages (including events with many tags) are unaffected.
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import WebSocket from "ws";
import { WsClient, waitForRelay } from "../utils/websocketClient.js";
import { writeConfig, cleanDb, config } from "../utils/relay.js";
import { finalizeEvent } from "@nostr/tools";
import { hexToBytes } from "../utils/events.js";
import ids from "../utils/dummyIds.json" with { type: "json" };

const workDir = path.join(os.tmpdir(), "strfry-tests");
const dbDir = path.join(workDir, "json-depth-db");
const cfgPath = path.join(workDir, "json-depth.conf");
const port = 40565;
const wsUrl = `ws://127.0.0.1:${port}`;
const LIMIT = 32; // MAX_CLIENT_JSON_DEPTH in RelayIngester.cpp

const pass = (msg) => console.log(`Pass: ${msg}`);
function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

async function connect() {
  const ws = await new Promise((resolve, reject) => {
    const ws = new WebSocket(wsUrl);
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });
  return new WsClient(ws);
}

// ["REQ","d",[[...[0]...]]]: the outer array plus `depth - 1` nested arrays
function nested(depth) {
  return `["REQ","d",${"[".repeat(depth - 1)}0${"]".repeat(depth - 1)}]`;
}

// the same with objects: ["REQ","d",{"a":{"a":...0...}}]
function nestedObjects(depth) {
  return `["REQ","d",${'{"a":'.repeat(depth - 1)}0${"}".repeat(depth - 1)}]`;
}

async function stillServes(c, subId) {
  c.send(["REQ", subId, { limit: 0 }]);
  const m = await c.waitFor((m) => m[1] === subId, 5_000);
  expect(m[0] === "EOSE", `REQ ${subId} after the refused message: ${JSON.stringify(m)}`);
}

async function testOverLimitIsRefused() {
  for (const [depth, make] of [[LIMIT + 1, nested], [8 * LIMIT, nested], [LIMIT + 1, nestedObjects]]) {
    const c = await connect();
    c.ws.send(make(depth));
    const m = await c.waitFor((m) => m[0] === "NOTICE", 5_000);
    expect(/nesting depth/.test(m[1]), `depth ${depth}: NOTICE names the limit: ${JSON.stringify(m)}`);
    await stillServes(c, `after-${depth}`);
    await c.close();
  }
  pass("testOverLimitIsRefused");
}

async function testAtLimitIsParsed() {
  const c = await connect();
  c.ws.send(nested(LIMIT));
  const m = await c.waitFor((m) => m[0] === "CLOSED" || m[0] === "NOTICE", 5_000);
  // parsed, then refused as a bad filter, not for its depth
  const reason = m[0] === "CLOSED" ? m[2] : m[1];
  expect(!/nesting depth/.test(reason), `depth ${LIMIT} is within the limit: ${JSON.stringify(m)}`);
  await stillServes(c, "after-limit");
  await c.close();
  pass("testAtLimitIsParsed");
}

async function testOrdinaryMessages() {
  const c = await connect();
  const tags = Array.from({ length: 500 }, (_, i) => ["t", `tag${i}`]);
  const ev = finalizeEvent({ kind: 1, content: "depth test", tags, created_at: Math.floor(Date.now() / 1000) }, hexToBytes(ids[0].sec));
  c.send(["EVENT", ev]);
  const ok = await c.waitFor((m) => m[0] === "OK" && m[1] === ev.id, 5_000);
  expect(ok[2] === true, `event with 500 tags accepted: ${JSON.stringify(ok)}`);
  c.send(["REQ", "r", { ids: [ev.id] }, { kinds: [1], "#t": ["tag1", "tag2"], limit: 1 }]);
  const msgs = await c.collectUntil((m) => m[0] === "EOSE" && m[1] === "r", 5_000);
  expect(msgs.some((m) => m[0] === "EVENT" && m[2].id === ev.id), "REQ returns the event");
  await c.close();
  pass("testOrdinaryMessages");
}

async function main() {
  console.log("* client message nesting depth tests");
  cleanDb(dbDir);
  writeConfig(config(dbDir, port), cfgPath);

  let relayLogs = "";
  const relay = spawn("./strfry", ["--config", cfgPath, "relay"], { stdio: ["ignore", "pipe", "pipe"] });
  relay.stdout.on("data", (d) => (relayLogs += d.toString()));
  relay.stderr.on("data", (d) => (relayLogs += d.toString()));

  try {
    await waitForRelay(wsUrl);
    const failures = [];
    for (const t of [testOverLimitIsRefused, testAtLimitIsParsed, testOrdinaryMessages]) {
      try {
        await t();
      } catch (e) {
        console.log(`FAIL: ${t.name}: ${e.message}`);
        failures.push(t.name);
      }
      if (relay.exitCode !== null || relay.signalCode !== null) break;
    }
    expect(relay.exitCode === null && relay.signalCode === null, `relay still running (exit ${relay.exitCode}, signal ${relay.signalCode})`);
    expect(failures.length === 0, `failed: ${failures.join(", ")}`);
  } catch (e) {
    throw new Error(`${e && e.stack ? e.stack : e}\n\nRelay logs:\n${relayLogs}`);
  } finally {
    relay.kill("SIGTERM");
    await Promise.race([new Promise((resolve) => relay.once("exit", resolve)), delay(2_000)]);
    if (relay.exitCode === null) relay.kill("SIGKILL");
  }
  console.log("All nesting depth tests passed!");
}

main().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});
