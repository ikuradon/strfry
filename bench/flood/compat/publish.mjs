// Publisher for the compression compatibility test (see README.md).
//   node publish.mjs seed <url> <state.json>     stores 20 old events, records the times
//   node publish.mjs run <url> <state.json>      publishes the live events, ends with content "END"
// The live events come in rounds: a burst (fan-out backlog, so floodSharedDeflate turns on),
// then a trickle (small batches, so it turns off again and each connection's own compressor
// is used), then a pause. Contents repeat phrases, so a compressor that refers to history
// the client does not have produces garbage, not just worse compression.
import { readFileSync, writeFileSync } from "node:fs";
import WebSocket from "ws";
import { finalizeEvent, generateSecretKey } from "nostr-tools/pure";

const [mode, url, stateFile] = process.argv.slice(2);
const sk = generateSecretKey();
const phrases = ["今日はいい天気ですね", "ラーメン食べたい", "おはようございます", "nostr たのしい", "リレーが重い", "寝ます", "草", "わかる", "それな", "コーヒー飲む"];
let seq = 0;
const note = () => {
  seq++;
  const n = seq % 50 === 0 ? 2000 : 1 + (seq % 7); // now and then a long one (several deflate blocks)
  let s = "";
  for (let i = 0; i < n; i++) s += phrases[(seq * 7 + i * 3) % phrases.length] + (i % 5 === 4 ? "\n" : " ");
  return s + `#${seq}`;
};

const ws = new WebSocket(url);
await new Promise((res, rej) => { ws.once("open", res); ws.once("error", rej); });
const pending = new Map();
ws.on("message", (d) => {
  const m = JSON.parse(d.toString());
  if (m[0] === "OK") {
    if (!m[2]) console.error("rejected", m);
    pending.get(m[1])?.();
    pending.delete(m[1]);
  }
});
const publish = (ev) => new Promise((res) => { pending.set(ev.id, res); ws.send(JSON.stringify(["EVENT", ev])); });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const now = () => Math.floor(Date.now() / 1000);

if (mode === "seed") {
  const t = now();
  const evs = [];
  for (let i = 0; i < 20; i++) evs.push(finalizeEvent({ kind: 1, created_at: t - 1000 + i, tags: [], content: note() }, sk));
  await Promise.all(evs.map(publish));
  writeFileSync(stateFile, JSON.stringify({ seedUntil: t - 900, since: t - 10, seed: evs }));
} else {
  const state = JSON.parse(readFileSync(stateFile));
  const live = [];
  const mk = (content) => { const ev = finalizeEvent({ kind: 1, created_at: now(), tags: [["t", "compat"]], content }, sk); live.push(ev); return ev; };
  const rounds = Number(process.env.ROUNDS || 8);
  for (let r = 0; r < rounds; r++) {
    const burst = [];
    for (let i = 0; i < 300; i++) burst.push(mk(note()));
    await Promise.all(burst.map(publish));
    for (let i = 0; i < 40; i++) { await publish(mk(note())); await sleep(25); }
    await sleep(300);
  }
  await publish(mk("END"));
  state.live = live;
  writeFileSync(stateFile, JSON.stringify(state));
  console.log(`published ${live.length} live events`);
}
ws.close();
