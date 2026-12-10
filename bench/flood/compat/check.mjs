// Checks the subscriber outputs of the compatibility test.
//   node check.mjs <state.json> <client.jsonl>...
// Every message must be valid JSON; every event must hash to its id and equal a published
// one; each client must get every live event exactly once and answers to its REQs.
import { readFileSync } from "node:fs";
import { getEventHash } from "nostr-tools/pure";

const [stateFile, ...files] = process.argv.slice(2);
const state = JSON.parse(readFileSync(stateFile));
const byId = new Map([...state.seed, ...state.live].map((e) => [e.id, e]));
const liveIds = new Set(state.live.map((e) => e.id));
const same = (a, b) => ["id", "pubkey", "created_at", "kind", "content", "sig"].every((k) => a[k] === b[k]) && JSON.stringify(a.tags) === JSON.stringify(b.tags);
let failed = false;

for (const file of files) {
  const errors = [];
  let client = "?", ext = "?", done = null, msgs = 0, q = 0, eose = 0, notices = 0;
  const got = new Map();
  for (const line of readFileSync(file, "utf8").split("\n")) {
    if (!line) continue;
    const o = JSON.parse(line);
    if (o.client) { client = o.client; ext = o.ext; continue; }
    if (o.done) { done = o; continue; }
    if (o.error) { errors.push(`client error: ${o.error}`); continue; }
    msgs++;
    let m;
    try { m = JSON.parse(o.m); } catch { errors.push(`not JSON: ${o.m.slice(0, 80)}`); continue; }
    if (m[0] === "EVENT") {
      const ev = m[2];
      if (getEventHash(ev) !== ev.id) { errors.push(`id mismatch ${ev.id}`); continue; }
      if (!byId.has(ev.id) || !same(ev, byId.get(ev.id))) { errors.push(`unknown or altered event ${ev.id}`); continue; }
      if (m[1] === "live") got.set(ev.id, (got.get(ev.id) || 0) + 1);
      else q++;
    } else if (m[0] === "EOSE") eose++;
    else notices++;
  }
  const missing = [...liveIds].filter((id) => !got.has(id)).length;
  const dup = [...got.values()].filter((n) => n > 1).length;
  if (!done) errors.push("did not finish");
  if (missing) errors.push(`${missing} live events missing`);
  if (dup) errors.push(`${dup} live events duplicated`);
  if (done && done.qSent && !q) errors.push("no answers to REQ q");
  const ok = errors.length === 0;
  if (!ok) failed = true;
  console.log(`${ok ? "PASS" : "FAIL"} ${client} | ext: ${typeof ext === "string" ? ext : JSON.stringify(ext)} | messages ${msgs}, live ${got.size}/${liveIds.size}, REQ q sent ${done?.qSent ?? "?"} -> ${q} events ${eose} EOSE, other ${notices}`);
  for (const e of errors.slice(0, 5)) console.log(`    ${e}`);
  if (errors.length > 5) console.log(`    ... ${errors.length - 5} more`);
}
process.exit(failed ? 1 : 0);
