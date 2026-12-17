// NIP-09: a deletion request (kind 5) against a deletion request has no
// effect. The second kind 5 is stored, the first one stays, and the event
// the first one deleted still cannot be published again.
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import { WsClient, openWebSocket, waitForRelay } from "../utils/websocketClient.js";
import { writeConfig, cleanDb, config } from "../utils/relay.js";
import { finalizeEvent } from "@nostr/tools";
import { hexToBytes } from "../utils/events.js";
import ids from "../utils/dummyIds.json" with { type: "json" };

const workDir = path.join(os.tmpdir(), "strfry-tests");
const dbDir = path.join(workDir, "deletion-of-deletion-db");
const cfgPath = path.join(workDir, "deletion-of-deletion.conf");
const port = 40567;
const wsUrl = `ws://127.0.0.1:${port}`;

const pass = (msg) => console.log(`Pass: ${msg}`);
function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

let ts = Math.floor(Date.now() / 1000) - 1000;
function ev(from, kind, tags = [], content = "") {
  return finalizeEvent({ kind, tags, content, created_at: ts++ }, hexToBytes(ids[from].sec));
}

async function publish(c, e) {
  c.send(["EVENT", e]);
  const ok = await c.waitFor((m) => m[0] === "OK" && m[1] === e.id, 5_000);
  return { ok: ok[2], msg: ok[3] };
}

async function stored(c, id) {
  const subId = `q-${id.slice(0, 8)}`;
  c.send(["REQ", subId, { ids: [id] }]);
  const msgs = await c.collectUntil((m) => m[0] === "EOSE" && m[1] === subId, 5_000);
  return msgs.some((m) => m[0] === "EVENT" && m[2].id === id);
}

async function testDeletionOfDeletionHasNoEffect(c) {
  const note = ev(0, 1, [], "note");
  const del1 = ev(0, 5, [["e", note.id]]);
  const del2 = ev(0, 5, [["e", del1.id]]);

  expect((await publish(c, note)).ok, "note accepted");
  expect((await publish(c, del1)).ok, "first kind 5 accepted");
  expect(!(await stored(c, note.id)), "note deleted by the first kind 5");

  expect((await publish(c, del2)).ok, "second kind 5 accepted");
  expect(await stored(c, del2.id), "second kind 5 stored");
  expect(await stored(c, del1.id), "first kind 5 still stored after a kind 5 against it");

  const again = await publish(c, note);
  expect(!again.ok && /^deleted:/.test(again.msg), `deleted note cannot be published again: ${JSON.stringify(again)}`);
  expect(!(await stored(c, note.id)), "note still absent");
  pass("testDeletionOfDeletionHasNoEffect");
}

async function testDeletionArrivingAfterItsDeletion(c) {
  // the kind 5 against a kind 5 arrives first; the targeted kind 5 is still accepted and works
  const note = ev(0, 1, [], "note 2");
  const del1 = ev(0, 5, [["e", note.id]]);
  const del2 = ev(0, 5, [["e", del1.id]]);

  expect((await publish(c, note)).ok, "note accepted");
  expect((await publish(c, del2)).ok, "kind 5 against a kind 5 not yet seen accepted");
  expect((await publish(c, del1)).ok, "targeted kind 5 accepted afterwards");
  expect(await stored(c, del1.id), "targeted kind 5 stored");
  expect(!(await stored(c, note.id)), "note deleted");

  const again = await publish(c, note);
  expect(!again.ok && /^deleted:/.test(again.msg), `deleted note cannot be published again: ${JSON.stringify(again)}`);
  pass("testDeletionArrivingAfterItsDeletion");
}

async function testOtherKindsStillDeletable(c) {
  // an e-tag naming both a kind 5 and an ordinary note: only the note goes
  const note = ev(0, 1, [], "note 3");
  const reaction = ev(0, 7, [["e", note.id]], "+");
  const del1 = ev(0, 5, [["e", note.id]]);

  expect((await publish(c, note)).ok, "note accepted");
  expect((await publish(c, reaction)).ok, "reaction accepted");
  expect((await publish(c, del1)).ok, "kind 5 accepted");
  const del2 = ev(0, 5, [["e", del1.id], ["e", reaction.id]]);
  expect((await publish(c, del2)).ok, "mixed kind 5 accepted");
  expect(await stored(c, del1.id), "kind 5 not deleted by the mixed kind 5");
  expect(!(await stored(c, reaction.id)), "reaction deleted by the mixed kind 5");
  expect(!(await stored(c, note.id)), "note deleted");
  pass("testOtherKindsStillDeletable");
}

async function main() {
  console.log("* deletion of deletion tests");
  cleanDb(dbDir);
  writeConfig(config(dbDir, port), cfgPath);

  let relayLogs = "";
  const relay = spawn("./strfry", ["--config", cfgPath, "relay"], { stdio: ["ignore", "pipe", "pipe"] });
  relay.stdout.on("data", (d) => (relayLogs += d.toString()));
  relay.stderr.on("data", (d) => (relayLogs += d.toString()));

  let c;
  try {
    await waitForRelay(wsUrl);
    c = new WsClient(await openWebSocket(wsUrl));
    await testDeletionOfDeletionHasNoEffect(c);
    await testDeletionArrivingAfterItsDeletion(c);
    await testOtherKindsStillDeletable(c);
  } catch (e) {
    throw new Error(`${e && e.stack ? e.stack : e}\n\nRelay logs:\n${relayLogs}`);
  } finally {
    if (c) await c.close();
    relay.kill("SIGTERM");
    await Promise.race([new Promise((resolve) => relay.once("exit", resolve)), delay(2_000)]);
    if (relay.exitCode === null) relay.kill("SIGKILL");
  }
  console.log("All deletion of deletion tests passed!");
}

main().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});
