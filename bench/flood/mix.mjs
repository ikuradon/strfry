// Ordinary traffic (no flood): bytes on the wire per subscriber, delivery lag and server memory.
//
//   node bench/flood/mix.mjs --url ws://127.0.0.1:17778 --out <result.json> --relay <docker container> [options]
//
// 1. Seeds history: --seed events from --authors synthetic keys over the last 2 hours.
// 2. Connects --subscribers clients (permessage-deflate). Each sends three typical REQs:
//    a recent global timeline, a home timeline of 20 followed authors, and profiles of 5 of them.
// 3. Publishes a live mix at --rate events/s for --seconds: kind 1 short Japanese notes,
//    kind 7 reactions, kind 6 reposts (with the reposted event as content), kind 0 profiles.
// 4. Reports per subscriber: bytes read from the TCP socket (frames after compression) and
//    as text, for the initial REQ results and for the live part; delivery lag of live
//    events; strfry's RSS before connecting, after the REQs and at the end (via docker exec).

import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import { parseArgs } from "node:util";
import WebSocket from "ws";
import { finalizeEvent, generateSecretKey, getPublicKey } from "nostr-tools/pure";

const { values } = parseArgs({
  options: {
    url: { type: "string", default: "ws://127.0.0.1:17778" },
    out: { type: "string", default: "mix-result.json" },
    relay: { type: "string", default: "" },
    subscribers: { type: "string", default: "200" },
    authors: { type: "string", default: "300" },
    seed: { type: "string", default: "2000" },
    rate: { type: "string", default: "10" },
    seconds: { type: "string", default: "120" },
  },
});
const N = Number(values.subscribers);
const RATE = Number(values.rate);
const SECONDS = Number(values.seconds);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const rss = () => {
  if (!values.relay) return null;
  const t = execFileSync("docker", ["exec", values.relay, "grep", "-E", "VmRSS|VmHWM", "/proc/1/status"], { encoding: "utf8" });
  return { rssKb: Number(/VmRSS:\s+(\d+)/.exec(t)?.[1]), hwmKb: Number(/VmHWM:\s+(\d+)/.exec(t)?.[1]) };
};

// deterministic pseudo-random choices so both runs publish the same kind of mix
let x = 20261210;
const rnd = () => ((x = (Math.imul(x, 1103515245) + 12345) >>> 0) / 2 ** 32);
const pick = (a) => a[Math.floor(rnd() * a.length)];

const phrases = [
  "おはようございます", "今日も一日がんばりましょう", "お昼ごはん何にしよう", "ねむい", "雨が降ってきた",
  "電車が遅れてる…", "コーヒーおいしい", "新しいリレーを試してみた", "週末はどこか出かけたい", "猫がかわいい",
  "ラーメン食べた🍜", "今日は寒いですね", "やっと仕事終わった", "おやすみなさい", "それな",
  "わかる", "草", "ありがとうございます！", "nostr たのしい", "桜が咲いてた🌸",
  "本を読んでいます", "眠れない夜", "テスト投稿です", "明日は早起きしなきゃ", "お疲れさまでした",
];
const note = () => {
  const n = 1 + Math.floor(rnd() * 3);
  return Array.from({ length: n }, () => pick(phrases)).join("。");
};
const keys = Array.from({ length: Number(values.authors) }, () => generateSecretKey());
const pubs = keys.map((k) => getPublicKey(k));
const followed = pubs.slice(0, 20);
/** @type {any[]} */
const recentNotes = [];

const makeEvent = (createdAt) => {
  const ai = rnd() < 0.3 ? Math.floor(rnd() * 20) : Math.floor(rnd() * keys.length);
  const sk = keys[ai];
  const r = rnd();
  let ev;
  if (r < 0.6 || recentNotes.length === 0) {
    ev = finalizeEvent({ kind: 1, created_at: createdAt, tags: [], content: note() }, sk);
    recentNotes.push(ev);
    if (recentNotes.length > 200) recentNotes.shift();
  } else if (r < 0.85) {
    const t = pick(recentNotes);
    ev = finalizeEvent({ kind: 7, created_at: createdAt, tags: [["e", t.id], ["p", t.pubkey], ["k", "1"]], content: pick(["+", "❤️", "🤙", "😂", "⚡"]) }, sk);
  } else if (r < 0.95) {
    const t = pick(recentNotes);
    ev = finalizeEvent({ kind: 6, created_at: createdAt, tags: [["e", t.id, ""], ["p", t.pubkey]], content: JSON.stringify(t) }, sk);
  } else {
    ev = finalizeEvent({ kind: 0, created_at: createdAt, tags: [], content: JSON.stringify({ name: `user${ai}`, display_name: `ユーザー${ai}`, about: note(), picture: `https://example.com/avatar/${ai}.png`, nip05: `user${ai}@example.com` }) }, sk);
  }
  return ev;
};

const connect = (deflate) =>
  new Promise((resolve, reject) => {
    const ws = new WebSocket(String(values.url), { perMessageDeflate: deflate });
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });

// 1. seed
const pub = /** @type {WebSocket} */ (await connect(false));
const now0 = Math.floor(Date.now() / 1000);
let oks = 0;
pub.on("message", (d) => {
  if (String(d).startsWith('["OK"')) oks++;
});
const seedN = Number(values.seed);
for (let i = 0; i < seedN; i++) {
  pub.send(JSON.stringify(["EVENT", makeEvent(now0 - 7200 + Math.floor((i / seedN) * 7100))]));
  if (i % 200 === 199) while (oks < i - 100) await sleep(10);
}
while (oks < seedN) await sleep(20);
await sleep(500);
const rssBefore = rss();

// 2. subscribers
/** @type {Map<string, number>} */
const sentAt = new Map();
const lags = [];
const subs = [];
for (let s = 0; s < N; s++) {
  const ws = /** @type {WebSocket} */ (await connect(true));
  const st = { ws, eose: 0, text: 0, liveText: 0, wireAtEose: 0, live: 0 };
  ws.on("message", (d) => {
    const str = String(d);
    st.text += Buffer.byteLength(str);
    if (str.startsWith('["EOSE"')) {
      st.eose++;
      // @ts-ignore
      if (st.eose === 3) st.wireAtEose = ws._socket.bytesRead;
      return;
    }
    if (st.eose === 3) {
      st.liveText += Buffer.byteLength(str);
      if (str.startsWith('["EVENT"')) {
        st.live++;
        const id = /"id":"([0-9a-f]{64})"/.exec(str)?.[1];
        const t = id && sentAt.get(id);
        if (t) lags.push(Date.now() - t);
      }
    }
  });
  const home = followed.slice((s * 3) % 20).concat(followed.slice(0, (s * 3) % 20));
  ws.send(JSON.stringify(["REQ", "tl", { kinds: [1, 6, 7], limit: 100 }]));
  ws.send(JSON.stringify(["REQ", "home", { authors: home, kinds: [1, 6, 7], limit: 50 }]));
  ws.send(JSON.stringify(["REQ", "prof", { authors: home.slice(0, 5), kinds: [0] }]));
  subs.push(st);
}
while (subs.some((s) => s.eose < 3)) await sleep(50);
await sleep(500);
const rssConnected = rss();

// 3. live mix
const t0 = Date.now();
let sent = 0;
while (Date.now() - t0 < SECONDS * 1000) {
  const due = Math.floor(((Date.now() - t0) / 1000) * RATE);
  while (sent < due) {
    const ev = makeEvent(Math.floor(Date.now() / 1000));
    sentAt.set(ev.id, Date.now());
    pub.send(JSON.stringify(["EVENT", ev]));
    sent++;
  }
  await sleep(20);
}
await sleep(5000);
const rssEnd = rss();

// 4. report
let wireInit = 0, wireLive = 0, textInit = 0, textLive = 0, live = 0;
for (const s of subs) {
  // @ts-ignore
  const total = s.ws._socket.bytesRead;
  wireInit += s.wireAtEose;
  wireLive += total - s.wireAtEose;
  textInit += s.text - s.liveText;
  textLive += s.liveText;
  live += s.live;
  s.ws.close();
}
pub.close();
lags.sort((a, b) => a - b);
const q = (p) => lags[Math.floor((lags.length - 1) * p)] ?? null;
const result = {
  subscribers: N,
  published: { seed: seedN, live: sent, seconds: SECONDS },
  perSubscriber: {
    initialWireBytes: Math.round(wireInit / N),
    initialTextBytes: Math.round(textInit / N),
    liveWireBytes: Math.round(wireLive / N),
    liveTextBytes: Math.round(textLive / N),
    liveEvents: Math.round(live / N),
  },
  lagMs: { p50: q(0.5), p99: q(0.99), max: q(1), samples: lags.length },
  memory: { before: rssBefore, connected: rssConnected, end: rssEnd },
};
writeFileSync(String(values.out), JSON.stringify(result, null, 2) + "\n");
console.log(JSON.stringify(result));
process.exit(0);
