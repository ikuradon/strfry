// harness/run.sh の結果のディレクトリをまとめる（flood.json・timing.jsonl・strfry.log）。
//   node harness/summarize.mjs <結果のディレクトリ>

import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";

const dir = process.argv[2];
const flood = JSON.parse(readFileSync(join(dir, "flood.json"), "utf8"));

// プラグインの 1 件ごとの時間（Writer が詰まっていた区間だけ）
let n = 0;
let nodeUs = 0;
let gaps = 0;
let strfryUs = 0;
let activeSeconds = 0;
let idle = 0;
/** @type {number[]} */
const times = [];
for (const line of readFileSync(join(dir, "timing.jsonl"), "utf8").split(
  "\n",
)) {
  if (!line) continue;
  const r = JSON.parse(line);
  n += r.n;
  nodeUs += r.nodeUs;
  gaps += r.gaps;
  strfryUs += r.strfryUs;
  activeSeconds++;
  idle += r.idle;
  times.push(r.t);
}
// 1 秒ごとの行の時刻の幅（最初の行の 1 秒を足す）。行の数より正確（setInterval の遅れ・再起動）
const spanSeconds = times.length
  ? (Math.max(...times) - Math.min(...times)) / 1000 + 1
  : 0;

// strfry のログ: 秒ごとの Inserted（Writer が 1 回に書いた量の目安）と、そのほかの数
/** @type {Map<string, number>} */
const insertedBySec = new Map();
const counts = { inserted: 0, blocked: 0, expired: 0, pluginErrors: 0 };
for (const line of readFileSync(join(dir, "strfry.log"), "utf8").split("\n")) {
  if (line.includes("Inserted event.")) {
    counts.inserted++;
    const sec = line.slice(0, 19);
    insertedBySec.set(sec, (insertedBySec.get(sec) ?? 0) + 1);
  } else if (line.includes("write policy blocked event")) counts.blocked++;
  else if (line.includes("ephemeral event expired")) counts.expired++;
  else if (line.includes("Plugin error")) counts.pluginErrors++;
}
const perSec = [...insertedBySec.values()];

// CPU seconds between the start and the end of the run (threads-*.txt from run.sh), per thread role.
// Roles come from one gdb stack sample at the end (stacks-end.txt), as every thread is named "strfry".
/** @type {Map<string, string>} */
const roleByTid = new Map();
if (existsSync(join(dir, "stacks-end.txt"))) {
  for (const t of readFileSync(join(dir, "stacks-end.txt"), "utf8").split(/\n(?=Thread )/)) {
    const lwp = /\(LWP (\d+)\)/.exec(t)?.[1];
    const fn = /RelayServer::run(Websocket|Ingester|Writer|ReqWorker|ReqMonitor|Negentropy|Cron)\b/.exec(t)?.[1];
    if (lwp) roleByTid.set(lwp, fn ?? "other");
  }
}
// A truncated stack (old runs sampled 30 frames) misses the run* frame. Threads are created in a
// fixed order (Websocket, Ingesters, Writer, ReqWorkers, ...), so the one thread between the last
// Ingester and the first ReqWorker is the Writer.
{
  const tids = [...roleByTid.keys()].sort((a, b) => Number(a) - Number(b));
  for (let i = 1; i + 1 < tids.length; i++) {
    if (roleByTid.get(tids[i]) === "other" && roleByTid.get(tids[i - 1]) === "Ingester" && roleByTid.get(tids[i + 1]) === "ReqWorker") {
      roleByTid.set(tids[i], "Writer");
    }
  }
}
/** @param {string} f */
const readThreads = (f) => {
  /** @type {Map<string, number>} */
  const m = new Map();
  if (!existsSync(join(dir, f))) return m;
  for (const line of readFileSync(join(dir, f), "utf8").split("\n")) {
    const p = line.trim().split(/\s+/);
    if (p[0] === "usage_usec") m.set("container", Number(p[1]) / 10000);
    else if (p.length === 3 && /^\d+$/.test(p[0])) m.set(p[0], Number(p[1]) + Number(p[2]));
  }
  return m;
};
const t0 = readThreads("threads-start.txt");
const t1 = readThreads("threads-end.txt");
/** @type {Record<string, number>} */
const cpuSeconds = {};
for (const [k, v] of t1) {
  const role = k === "container" ? "container (strfry + plugin)" : (roleByTid.get(k) ?? "other");
  cpuSeconds[role] = Math.round((cpuSeconds[role] ?? 0) * 100 + v - (t0.get(k) ?? 0)) / 100;
}

if (
  flood.actualSendSeconds !== undefined &&
  flood.actualSendSeconds > flood.offered.seconds * 1.05
) {
  console.error(
    `warning: sending took ${flood.actualSendSeconds}s for ${flood.offered.seconds}s planned`,
  );
}
console.log(
  JSON.stringify(
    {
      writer: {
        acceptsPerSec: flood.acceptsPerSec,
        rejectsPerSec: flood.rejectsPerSec,
        peakAcceptsPerSec: flood.peakAcceptsPerSec,
        drainSeconds: flood.drainSeconds,
        offeredSeconds: flood.offered.seconds,
        maxInsertedInOneSecond: Math.max(0, ...perSec),
      },
      // プラグインを通った件数 ÷ 1 件以上通った秒数（commit の時間を含む Writer の処理量）
      pluginEventsPerActiveSecond: activeSeconds
        ? Math.round(n / activeSeconds)
        : null,
      pluginEventsPerSpanSecond: spanSeconds
        ? Math.round(n / spanSeconds)
        : null,
      // strfry 側の平均から外した、2ms を超える間隔（受信待ち・commit）の回数
      idleGaps: idle,
      send: {
        offeredSeconds: flood.offered.seconds,
        actualSeconds: flood.actualSendSeconds ?? null,
        pendingAtEnd: flood.pendingAtEnd ?? null,
      },
      pluginPerEventUs: {
        node: n ? Math.round((nodeUs / n) * 10) / 10 : null,
        strfry: gaps ? Math.round((strfryUs / gaps) * 10) / 10 : null,
        events: n,
      },
      okLatencyMs: flood.acceptOkLatencyMs,
      stalls: {
        probeMaxMs: flood.probe.maxMs,
        probeOver3s: flood.probe.over3s,
        episodes: flood.probe.stallEpisodes,
        subscriberMaxGapMs: flood.subscribers.maxGapMs,
        subscriberLagMs: flood.subscribers.lagMs ?? null,
        subscriberLastEventSeconds: flood.subscribers.lastEventSeconds ?? null,
        subscriberWireBytes: flood.subscribers.wireBytesPerSubscriber ?? null,
        subscriberTextBytes: flood.subscribers.textBytesPerSubscriber ?? null,
        subscriberGaps3s: flood.subscribers.gaps3s,
      },
      delivered: flood.subscribers.received,
      results: {
        accepted: flood.accepted,
        rateLimited: flood.rateLimited,
        otherRejects: flood.otherRejects,
        otherMsgs: flood.otherMsgs,
      },
      strfryLog: counts,
      cpuSeconds,
      // strfry process memory (kB) at start and end of the run (VmHWM = peak)
      memory: (() => {
        /** @param {string} f */
        const mem = (f) => {
          if (!existsSync(join(dir, f))) return null;
          const t = readFileSync(join(dir, f), "utf8");
          return { rssKb: Number(/VmRSS:\s+(\d+)/.exec(t)?.[1] ?? NaN), hwmKb: Number(/VmHWM:\s+(\d+)/.exec(t)?.[1] ?? NaN) };
        };
        return { start: mem("threads-start.txt"), end: mem("threads-end.txt") };
      })(),
      wallSeconds: flood.drainSeconds,
    },
    null,
    2,
  ),
);
