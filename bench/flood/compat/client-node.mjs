// Subscriber for the compatibility test, with the `ws` package or Node's built-in WebSocket.
//   node client-node.mjs <ws|native> <url> <out.jsonl> <since> <seedUntil>
// Writes the negotiated extensions, then every text message as received, then a done line.
import { appendFileSync, writeFileSync } from "node:fs";
import WS from "ws";

const [impl, url, out, since, seedUntil] = process.argv.slice(2);
writeFileSync(out, "");
const rec = (o) => appendFileSync(out, JSON.stringify(o) + "\n");
const ws = impl === "ws" ? new WS(url, { perMessageDeflate: true, maxPayload: 1 << 22 }) : new WebSocket(url);
let live = 0, qSent = 0;
const onOpen = () => {
  rec({ client: impl === "ws" ? "node ws" : `node ${process.version} WebSocket`, ext: ws.extensions && typeof ws.extensions === "object" ? Object.keys(ws.extensions).join(",") + " " + JSON.stringify(ws.extensions) : String(ws.extensions) });
  ws.send(JSON.stringify(["REQ", "live", { kinds: [1], since: Number(since) }]));
};
const onMsg = (text) => {
  rec({ m: text });
  if (text.startsWith('["EVENT","live"')) {
    live++;
    if (live % 25 === 0) { qSent++; ws.send(JSON.stringify(["REQ", "q", { kinds: [1], until: Number(seedUntil), limit: 3 }])); }
    if (text.includes('"content":"END"')) { rec({ done: true, qSent }); ws.close(); }
  }
};
const onErr = (e) => { rec({ error: String(e?.message || e) }); process.exit(1); };
if (impl === "ws") {
  ws.on("open", onOpen);
  ws.on("message", (d, isBinary) => onMsg(d.toString()));
  ws.on("error", onErr);
  ws.on("close", () => process.exit(0));
} else {
  ws.onopen = onOpen;
  ws.onmessage = (e) => onMsg(e.data);
  ws.onerror = onErr;
  ws.onclose = () => process.exit(0);
}
