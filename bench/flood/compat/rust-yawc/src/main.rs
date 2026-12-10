// Subscriber for the compatibility test with the yawc crate, which keeps a sliding
// window (context takeover) when the server allows it. (tungstenite, which most Rust
// nostr clients use, has no permessage-deflate at all.)
//   compat-yawc <url> <out.jsonl> <since> <seedUntil>
use futures::{SinkExt, StreamExt};
use serde_json::json;
use std::io::Write;
use yawc::{CompressionLevel, Frame, OpCode, Options, WebSocket};

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (url, out) = (&a[1], &a[2]);
    let since: i64 = a[3].parse().unwrap();
    let seed_until: i64 = a[4].parse().unwrap();
    let mut f = std::fs::File::create(out).unwrap();
    let mut rec = |v: serde_json::Value| { writeln!(f, "{}", v).unwrap(); };
    let opts = Options::default().with_compression_level(CompressionLevel::fast()).with_limits(1 << 22, 1 << 23);
    let mut ws = match WebSocket::connect(url.parse().unwrap()).with_options(opts).await {
        Ok(ws) => ws,
        Err(e) => { rec(json!({"error": e.to_string()})); std::process::exit(1) }
    };
    rec(json!({"client": "rust yawc 0.5 (context takeover offered)", "ext": "see relay log"}));
    ws.send(Frame::text(json!(["REQ", "live", {"kinds": [1], "since": since}]).to_string())).await.unwrap();
    let (mut live, mut q_sent) = (0u64, 0u64);
    while let Some(frame) = ws.next().await {
        if frame.opcode() != OpCode::Text { continue; }
        let text = frame.as_str().to_string();
        rec(json!({"m": text}));
        if text.starts_with("[\"EVENT\",\"live\"") {
            live += 1;
            if live % 25 == 0 {
                q_sent += 1;
                ws.send(Frame::text(json!(["REQ", "q", {"kinds": [1], "until": seed_until, "limit": 3}]).to_string())).await.unwrap();
            }
            if text.contains("\"content\":\"END\"") {
                rec(json!({"done": true, "qSent": q_sent}));
                let _ = ws.close().await;
                return;
            }
        }
    }
    rec(json!({"error": "stream ended"}));
    std::process::exit(1);
}
