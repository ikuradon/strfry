// Delivery of new events in small pieces (relay.writer.maxBatchEvents,
// relay.fanoutTimesliceMicroseconds) and from one shared compressed copy
// (compression.slidingWindow = false, or compression.floodSharedDeflate for
// sliding-window connections during the burst) must not change what subscribers
// get: every matching event, once, in order, after EOSE, and restricted kinds
// only to readers allowed to see them.
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import WebSocket from "ws";
import { finalizeEvent, getEventHash } from "@nostr/tools";
import { WsClient, waitForRelay } from "../utils/websocketClient.js";
import { writeConfig, cleanDb, config } from "../utils/relay.js";
import { hexToBytes, signEvent } from "../utils/events.js";
import ids from "../utils/dummyIds.json" with { type: "json" };

const workDir = path.join(os.tmpdir(), "strfry-tests");
const port = 40563;
const wsUrl = `ws://127.0.0.1:${port}`;
const N = 400; // public events in the burst
const ALICE = 0; // publisher
const BOB = 1; // DM recipient who reads them
const CAROL = 2; // DM recipient whose DMs nobody here may read

const pass = (msg) => console.log(`Pass: ${msg}`);
function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

async function connect(perMessageDeflate) {
  const ws = await new Promise((resolve, reject) => {
    const ws = new WebSocket(wsUrl, { perMessageDeflate });
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });
  return new WsClient(ws);
}

function sign(from, kind, content, tags, created_at) {
  return finalizeEvent({ kind, content, tags, created_at }, hexToBytes(ids[from].sec));
}

async function subscribe(c, subId, filter) {
  c.send(["REQ", subId, filter]);
  await c.waitFor((m) => m[0] === "EOSE" && m[1] === subId, 5_000);
}

async function authAs(c, who) {
  c.send(["REQ", "trigger-auth", { kinds: [4] }]);
  const challenge = await c.waitFor((m) => m[0] === "AUTH");
  await c.waitFor((m) => m[0] === "CLOSED" && m[1] === "trigger-auth");
  c.send(["AUTH", signEvent(challenge[1], "wss://relay.test", ids[who].sec)]);
  const ok = await c.waitFor((m) => m[0] === "OK");
  expect(ok[2] === true, `AUTH failed: ${ok[3]}`);
}

async function burst(label) {
  const subs = {
    deflate: await connect(true),
    plain: await connect(false),
  };
  await subscribe(subs.deflate, "pub-1", { kinds: [1] });
  await subscribe(subs.deflate, "pub-2", { kinds: [1], authors: [ids[ALICE].pub] });
  await subscribe(subs.plain, "pub", { kinds: [1] });

  const bob = await connect(true);
  await authAs(bob, BOB);
  await subscribe(bob, "dms", { kinds: [4], "#p": [ids[BOB].pub] });

  const anon = await connect(true);
  anon.send(["REQ", "dms", { kinds: [4] }]);
  const closed = await anon.waitFor((m) => m[1] === "dms");
  expect(closed[0] === "CLOSED" && String(closed[2]).startsWith("auth-required:"), `restricted REQ without AUTH is closed: ${JSON.stringify(closed)}`);

  // the burst: public events with increasing created_at, and DMs to bob and carol in between
  const base = Math.floor(Date.now() / 1000) - 3600;
  const published = [];
  const dmsToBob = [];
  const events = [];
  for (let i = 0; i < N; i++) {
    const ev = sign(ALICE, 1, `public ${i} ${"x".repeat(i % 50)}`, [], base + i);
    published.push(ev.id);
    events.push(ev);
    if (i % 40 === 0) {
      const dm = sign(ALICE, 4, `dm to bob ${i}`, [["p", ids[BOB].pub]], base + i);
      dmsToBob.push(dm.id);
      events.push(dm);
      events.push(sign(ALICE, 4, `dm to carol ${i}`, [["p", ids[CAROL].pub]], base + i));
    }
  }

  const pub = await connect(false);
  for (const ev of events) pub.send(["EVENT", ev]);

  // while the burst is delivered, a new REQ still gets its EOSE
  const probe = await connect(true);
  const t0 = Date.now();
  await subscribe(probe, "probe", { ids: ["0".repeat(64)] });
  const probeMs = Date.now() - t0;

  const okMsgs = [];
  {
    const deadline = Date.now() + 15_000;
    while (okMsgs.length < events.length) {
      const m = await pub.nextMessage(Math.max(1, deadline - Date.now())).catch(() => null);
      if (!m) break;
      okMsgs.push(m);
    }
  }

  async function received(c, subId, want) {
    const got = [];
    const deadline = Date.now() + 15_000;
    while (got.length < want && Date.now() < deadline) {
      const m = await c.nextMessage(Math.max(1, deadline - Date.now())).catch(() => null);
      if (!m) break;
      if (m[0] === "EVENT" && m[1] === subId) got.push(m[2].id);
      else if (m[0] === "EVENT") c.queue.push(m); // another subId of this connection: keep it
    }
    return got;
  }

  // collect by subId; pub-1 and pub-2 share the connection, so read both from one stream
  const both = [];
  {
    const deadline = Date.now() + 15_000;
    while (both.filter((m) => m[1] === "pub-1").length < N || both.filter((m) => m[1] === "pub-2").length < N) {
      const m = await subs.deflate.nextMessage(Math.max(1, deadline - Date.now())).catch(() => null);
      if (!m) break;
      both.push(m);
    }
  }
  const got1 = both.filter((m) => m[0] === "EVENT" && m[1] === "pub-1").map((m) => m[2].id);
  const got2 = both.filter((m) => m[0] === "EVENT" && m[1] === "pub-2").map((m) => m[2].id);
  const gotPlain = await received(subs.plain, "pub", N);
  const gotBob = await received(bob, "dms", dmsToBob.length);

  // nothing more must arrive (no duplicates, no carol DMs)
  await delay(500);
  const extra = [...subs.deflate.queue, ...subs.plain.queue, ...bob.queue].filter((m) => m[0] === "EVENT");

  expect(okMsgs.length === events.length && okMsgs.every((m) => m[0] === "OK" && m[2] === true), `${label}: every EVENT gets OK true (${okMsgs.length}/${events.length})`);
  expect(JSON.stringify(got1) === JSON.stringify(published), `${label}: deflate sub pub-1 gets every event once, in order (${got1.length}/${N})`);
  expect(JSON.stringify(got2) === JSON.stringify(published), `${label}: deflate sub pub-2 gets every event once, in order (${got2.length}/${N})`);
  expect(JSON.stringify(gotPlain) === JSON.stringify(published), `${label}: uncompressed sub gets every event once, in order (${gotPlain.length}/${N})`);
  expect(JSON.stringify(gotBob) === JSON.stringify(dmsToBob), `${label}: bob gets exactly the DMs to him (${gotBob.length}/${dmsToBob.length})`);
  expect(extra.length === 0, `${label}: no extra events: ${JSON.stringify(extra.slice(0, 3))}`);
  expect(probeMs < 5_000, `${label}: REQ during the burst answered in ${probeMs} ms`);

  // After the burst the sliding-window connection's own compressor is used again
  // (for floodSharedDeflate: after a reset): stored events must arrive intact
  subs.deflate.send(["REQ", "after", { kinds: [1], limit: 50 }]);
  const after = [];
  for (;;) {
    const m = await subs.deflate.waitFor((m) => m[1] === "after", 5_000);
    if (m[0] === "EOSE") break;
    after.push(m[2]);
  }
  expect(after.length === 50 && after.every((ev) => getEventHash(ev) === ev.id && published.includes(ev.id)), `${label}: REQ after the burst gets 50 intact stored events (${after.length})`);

  for (const c of [subs.deflate, subs.plain, bob, anon, pub, probe]) await c.close();
  pass(`${label}: ${N} events, ${dmsToBob.length} DMs delivered in order; probe ${probeMs} ms`);
}

async function runWith(sliding, floodShared = false) {
  const label = `slidingWindow=${sliding}${floodShared ? " floodSharedDeflate" : ""}`;
  const dbDir = path.join(workDir, `fanout-db-${sliding}-${floodShared}`);
  const cfgPath = path.join(workDir, `fanout-${sliding}-${floodShared}.conf`);
  cleanDb(dbDir);
  writeConfig(
    config(dbDir, port) +
      `
relay {
  writer { maxBatchEvents = 7, maxBatchMilliseconds = 1 }
  fanoutTimesliceMicroseconds = 1
  compression {
    enabled = true, slidingWindow = ${sliding}
    floodSharedDeflate = ${floodShared}, floodEnterBacklog = 20, floodEnterLoadPercent = 0, floodHoldMilliseconds = 20
  }
}
`,
    cfgPath,
  );

  let relayLogs = "";
  const relay = spawn("./strfry", ["--config", cfgPath, "relay"], { stdio: ["ignore", "pipe", "pipe"] });
  relay.stdout.on("data", (d) => (relayLogs += d.toString()));
  relay.stderr.on("data", (d) => (relayLogs += d.toString()));
  try {
    await waitForRelay(wsUrl);
    await burst(label);
    expect(relay.exitCode === null, "relay still running");
    if (floodShared) {
      expect(relayLogs.includes("sharing compressed events with sliding-window connections"), `${label}: shared compression was switched on`);
      expect(relayLogs.includes("back to per-connection compression"), `${label}: and off again`);
    }
  } catch (e) {
    throw new Error(`${e && e.stack ? e.stack : e}\n\nRelay logs (tail):\n${relayLogs.slice(-4000)}`);
  } finally {
    relay.kill("SIGTERM");
    await Promise.race([new Promise((resolve) => relay.once("exit", resolve)), delay(2_000)]);
    if (relay.exitCode === null) relay.kill("SIGKILL");
  }
}

async function main() {
  console.log("* fan-out chunking tests");
  await runWith(true);
  await runWith(false);
  await runWith(true, true);
  console.log("All fan-out chunking tests passed!");
}

main().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});
