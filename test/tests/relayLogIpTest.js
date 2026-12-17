// The relay log names the connection and its address ("[connId IP]") on the
// lines about written, rejected, blocked and invalid events, and these lines
// carry the event id but not the event content.
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { chmodSync, writeFileSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { WsClient, openWebSocket, waitForRelay } from "../utils/websocketClient.js";
import { writeConfig, cleanDb, config } from "../utils/relay.js";
import { finalizeEvent } from "@nostr/tools";
import { hexToBytes } from "../utils/events.js";
import ids from "../utils/dummyIds.json" with { type: "json" };

const workDir = path.join(os.tmpdir(), "strfry-tests");
const dbDir = path.join(workDir, "relay-log-ip-db");
const cfgPath = path.join(workDir, "relay-log-ip.conf");
const pluginPath = path.join(workDir, "relay-log-ip-plugin.js");
const port = 40569;
const wsUrl = `ws://127.0.0.1:${port}`;
const SECRET = "content-must-not-be-logged";

const pass = (msg) => console.log(`Pass: ${msg}`);
function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

// rejects events with a ["t","block"] tag, accepts the rest
const plugin = `#!/usr/bin/env node
const rl = require("readline").createInterface({ input: process.stdin, terminal: false });
rl.on("line", (line) => {
  const req = JSON.parse(line);
  const block = req.event.tags.some((t) => t[0] === "t" && t[1] === "block");
  console.log(JSON.stringify({ id: req.event.id, action: block ? "reject" : "accept", msg: block ? "blocked: test" : "" }));
});
`;

let ts = Math.floor(Date.now() / 1000) - 1000;
function ev(kind, tags = []) {
  return finalizeEvent({ kind, tags, content: SECRET, created_at: ts++ }, hexToBytes(ids[0].sec));
}

async function publish(c, e) {
  c.send(["EVENT", e]);
  const ok = await c.waitFor((m) => m[0] === "OK" && m[1] === e.id, 5_000);
  return { ok: ok[2], msg: ok[3] };
}

async function waitForLog(getLogs, re, what) {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    const line = getLogs().split("\n").find((l) => re.test(l));
    if (line) return line;
    await delay(50);
  }
  throw new Error(`log line not found: ${what}`);
}

async function main() {
  console.log("* relay log [connId IP] tests");
  cleanDb(dbDir);
  writeFileSync(pluginPath, plugin);
  chmodSync(pluginPath, 0o755);
  const cfg = config(dbDir, port).replace(/\n}\s*$/, `\n  writePolicy {\n    plugin = "${pluginPath}"\n  }\n}\n`);
  writeConfig(cfg, cfgPath);

  let relayLogs = "";
  const relay = spawn("./strfry", ["--config", cfgPath, "relay"], { stdio: ["ignore", "pipe", "pipe"] });
  relay.stdout.on("data", (d) => (relayLogs += d.toString()));
  relay.stderr.on("data", (d) => (relayLogs += d.toString()));
  const logs = () => relayLogs;

  let c;
  try {
    await waitForRelay(wsUrl);
    c = new WsClient(await openWebSocket(wsUrl));
    const esc = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

    // written
    const note = ev(1);
    expect((await publish(c, note)).ok, "note accepted");
    const inserted = await waitForLog(logs, new RegExp(`\\[\\d+ 127\\.0\\.0\\.1\\] Inserted event\\. id=${note.id} levId=\\d+`), "Inserted event with [connId IP]");
    // every later line about this connection carries the same tag
    const tag = inserted.match(/\[\d+ 127\.0\.0\.1\]/)[0];
    expect(new RegExp(`\\[${tag.slice(1).split(" ")[0]}\\] Connect from 127\\.0\\.0\\.1 `).test(relayLogs), `${tag} matches a Connect line`);
    pass("Inserted event");

    // rejected by the writer: an older replaceable event
    const newer = ev(0);
    const older = finalizeEvent({ kind: 0, tags: [], content: SECRET, created_at: newer.created_at - 10 }, hexToBytes(ids[0].sec));
    expect((await publish(c, newer)).ok, "newer kind 0 accepted");
    const rej = await publish(c, older);
    expect(!rej.ok && /^replaced:/.test(rej.msg), `older kind 0 refused: ${JSON.stringify(rej)}`);
    await waitForLog(logs, new RegExp(`${esc(tag)} Rejected event\\. replaced: have newer event, id=${older.id}`), "Rejected event with [connId IP]");
    pass("Rejected event");

    // blocked by the write policy
    const blocked = ev(1, [["t", "block"]]);
    const b = await publish(c, blocked);
    expect(!b.ok, `blocked event refused: ${JSON.stringify(b)}`);
    await waitForLog(logs, new RegExp(`${esc(tag)} write policy blocked event ${blocked.id}: blocked: test`), "write policy blocked with [connId IP]");
    pass("write policy blocked");

    // duplicate (ingester)
    expect((await publish(c, note)).ok, "duplicate answered OK true");
    await waitForLog(logs, new RegExp(`${esc(tag)} Duplicate event, skipping: ${note.id}`), "Duplicate with [connId IP]");
    pass("Duplicate event");

    // invalid (ingester)
    const bad = { ...ev(1), sig: "00".repeat(64) };
    const inv = await publish(c, bad);
    expect(!inv.ok && /^invalid:/.test(inv.msg), `bad signature refused: ${JSON.stringify(inv)}`);
    await waitForLog(logs, new RegExp(`${esc(tag)} Rejected invalid event: `), "Rejected invalid event with [connId IP]");
    pass("Rejected invalid event");

    expect(!relayLogs.includes(SECRET), "event content is not logged");
    pass("no event content in the log");
  } catch (e) {
    throw new Error(`${e && e.stack ? e.stack : e}\n\nRelay logs:\n${relayLogs}`);
  } finally {
    if (c) await c.close();
    relay.kill("SIGTERM");
    await Promise.race([new Promise((resolve) => relay.once("exit", resolve)), delay(2_000)]);
    if (relay.exitCode === null) relay.kill("SIGKILL");
  }
  console.log("All relay log [connId IP] tests passed!");
}

main().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});
