// `dict compress` with events larger than events.maxEventSize: compress
// finishes, leaves those events uncompressed (readers decompress into a buffer
// of events.maxEventSize bytes), and `dict stats` and `export` read every event.
// An event of exactly events.maxEventSize bytes is still compressed. With a
// larger events.maxEventSize every event is compressed and readable.
import os from "node:os";
import path from "node:path";
import { randomBytes } from "node:crypto";
import { spawnSync } from "node:child_process";
import { finalizeEvent } from "@nostr/tools";
import { writeConfig, cleanDb } from "../utils/relay.js";
import { hexToBytes } from "../utils/events.js";
import ids from "../utils/dummyIds.json" with { type: "json" };

const workDir = path.join(os.tmpdir(), "strfry-tests");
const dbDir = path.join(workDir, "dict-compress-db");
const cfgPath = path.join(workDir, "dict-compress.conf");

const DEFAULT_MAX = 65536; // events.maxEventSize default (golpe.yaml)
const BIG_MAX = 2_000_000;
const NUM_SMALL = 200;

const pass = (msg) => console.log(`Pass: ${msg}`);
function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

function strfry(args, { input, maxEventSize } = {}) {
  const set = maxEventSize ? ["--set", `events.maxEventSize=${maxEventSize}`] : [];
  const res = spawnSync("./strfry", ["--config", cfgPath, ...set, ...args], {
    encoding: "utf-8",
    input,
    maxBuffer: 64 * 1024 * 1024,
  });
  if (res.error) throw res.error;
  const out = { status: res.status, stdout: res.stdout, log: res.stdout + res.stderr };
  expect(res.status === 0, `strfry ${[...set, ...args].join(" ")} exited ${res.status}:\n${out.log.slice(-4000)}`);
  return out;
}

function makeEvents() {
  const events = [];
  const base = 1_700_000_000;
  for (let i = 0; i < NUM_SMALL; i++) {
    const who = ids[i % ids.length];
    const content = `dict compress test note ${i}: the quick brown fox jumps over the lazy dog`;
    events.push(finalizeEvent({ kind: 1, content, tags: [["t", "dicttest"]], created_at: base + i }, hexToBytes(who.sec)));
  }
  // Random base64 compresses to about 3/4 of its size: about 800 kB of JSON
  // that compresses to about 600 kB, more than the old fixed 500 kB buffer.
  const bigContent = randomBytes(600_000).toString("base64");
  const big = finalizeEvent({ kind: 1, content: bigContent, tags: [], created_at: base + NUM_SMALL }, hexToBytes(ids[0].sec));
  events.push(big);
  // at the limit (compressed, readable with the default config) and one byte over (left raw)
  const atLimit = sized(DEFAULT_MAX, base + NUM_SMALL + 1);
  const overLimit = sized(DEFAULT_MAX + 1, base + NUM_SMALL + 2);
  events.push(atLimit, overLimit);
  return { events, big, atLimit, overLimit };
}

// an event whose JSON is exactly `size` bytes (base64 content needs no escaping)
function sized(size, created_at) {
  const sec = hexToBytes(ids[1].sec);
  const empty = JSON.stringify(finalizeEvent({ kind: 1, content: "", tags: [], created_at }, sec)).length;
  const content = randomBytes(size).toString("base64").slice(0, size - empty);
  const ev = finalizeEvent({ kind: 1, content, tags: [], created_at }, sec);
  expect(JSON.stringify(ev).length === size, `event of ${size} bytes`);
  return ev;
}

function numCompressed(maxEventSize) {
  const { log } = strfry(["dict", "stats"], { maxEventSize });
  const m = log.match(/Num compressed: (\d+) \/ (\d+)/);
  expect(m, `dict stats prints the count:\n${log}`);
  return [Number(m[1]), Number(m[2])];
}

function exportMatches(events, maxEventSize, label, sizes = new Map()) {
  const { stdout } = strfry(["export"], { maxEventSize });
  const lines = stdout.split("\n").filter((l) => l.length > 0);
  expect(lines.length === events.length, `${label}: export returned ${lines.length} of ${events.length} events`);
  const byId = new Map(events.map((e) => [e.id, e]));
  for (const line of lines) {
    const got = JSON.parse(line);
    const want = byId.get(got.id);
    expect(want, `${label}: export returned an unknown event ${got.id}`);
    if (sizes.has(got.id)) expect(line.length === sizes.get(got.id), `${label}: stored JSON of ${got.id} is ${line.length} bytes, want ${sizes.get(got.id)}`);
    expect(got.content === want.content && got.sig === want.sig && got.pubkey === want.pubkey,
      `${label}: event ${got.id} differs after export`);
    byId.delete(got.id);
  }
  expect(byId.size === 0, `${label}: ${byId.size} events missing from export`);
}

function main() {
  console.log("* dict compress tests");
  cleanDb(dbDir);
  writeConfig(`db = "${dbDir}/"\n`, cfgPath);

  const { events, big, atLimit, overLimit } = makeEvents();
  const sizes = new Map([[atLimit.id, DEFAULT_MAX], [overLimit.id, DEFAULT_MAX + 1]]);
  const bigSize = JSON.stringify(big).length;
  expect(bigSize > DEFAULT_MAX && bigSize < BIG_MAX, `big event size ${bigSize}`);

  const jsonl = events.map((e) => JSON.stringify(e)).join("\n") + "\n";
  strfry(["import"], { input: jsonl, maxEventSize: BIG_MAX });
  strfry(["dict", "train"]);
  pass(`imported ${events.length} events (one of ${bigSize} bytes) and trained dictId 1`);

  // default config: the big event and the one a byte over events.maxEventSize stay raw;
  // the one at events.maxEventSize is compressed
  {
    const { log } = strfry(["dict", "compress", "--dictId=1"]);
    expect(log.includes(`Left uncompressed, larger than events.maxEventSize (${DEFAULT_MAX}): 2`),
      `compress with the default config reports two events left raw for their size:\n${log}`);
    expect(log.includes("Left uncompressed, compression saved too little: 0"), `no event left raw otherwise:\n${log}`);
    const [n, total] = numCompressed();
    expect(total === events.length && n === events.length - 2, `dict stats: ${n} / ${total} compressed, want ${events.length - 2} / ${events.length}`);
    exportMatches(events, undefined, "default config", sizes);
    pass("default config: compress finishes, leaves the events over the limit raw, stats and export read every event");
  }

  // a 2 MB events.maxEventSize: the big event is compressed and readable
  {
    const { log } = strfry(["dict", "compress", "--dictId=1"], { maxEventSize: BIG_MAX });
    expect(log.includes(`Left uncompressed, larger than events.maxEventSize (${BIG_MAX}): 0`),
      `compress with a 2 MB maxEventSize leaves nothing raw:\n${log}`);
    const [n, total] = numCompressed(BIG_MAX);
    expect(total === events.length && n === events.length, `dict stats: ${n} / ${total} compressed, want all ${events.length}`);
    exportMatches(events, BIG_MAX, "2 MB maxEventSize", sizes);
    pass("2 MB maxEventSize: the big event is compressed, stats and export read every event");
  }

  console.log("All dict compress tests passed!");
}

try {
  main();
} catch (err) {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
}
