// Serves a page that runs the compatibility subscriber in a browser and saves what it posts.
//   node browser.mjs <http port> <relay url> <out.jsonl> <since> <seedUntil>
// Open http://127.0.0.1:<port>/ in the browser; the server exits when the page reports.
import { createServer } from "node:http";
import { writeFileSync } from "node:fs";

const [port, relay, out, since, seedUntil] = process.argv.slice(2);
const page = `<!doctype html><meta charset="utf-8"><script>
const lines = [];
const ws = new WebSocket(${JSON.stringify(relay)});
let live = 0, qSent = 0, sent = false;
const report = (o) => { if (o) lines.push(o); if (sent) return; sent = true; fetch("/result", { method: "POST", body: lines.map((l) => JSON.stringify(l)).join("\\n") + "\\n" }); };
ws.onopen = () => { lines.push({ client: navigator.userAgent, ext: ws.extensions }); ws.send(JSON.stringify(["REQ", "live", { kinds: [1], since: ${Number(since)} }])); };
ws.onmessage = (e) => {
  lines.push({ m: e.data });
  if (e.data.startsWith('["EVENT","live"')) {
    live++;
    if (live % 25 === 0) { qSent++; ws.send(JSON.stringify(["REQ", "q", { kinds: [1], until: ${Number(seedUntil)}, limit: 3 }])); }
    if (e.data.includes('"content":"END"')) { lines.push({ done: true, qSent }); ws.close(); report(); }
  }
};
ws.onerror = () => report({ error: "websocket error" });
ws.onclose = (e) => report({ error: "closed " + e.code + " " + e.reason });
</script>`;
createServer((req, res) => {
  if (req.method === "POST") {
    const chunks = [];
    req.on("data", (d) => chunks.push(d));
    req.on("end", () => { writeFileSync(out, Buffer.concat(chunks)); res.end("ok"); setTimeout(() => process.exit(0), 100); });
  } else {
    res.setHeader("content-type", "text/html; charset=utf-8");
    res.end(page);
  }
}).listen(Number(port), "127.0.0.1");
