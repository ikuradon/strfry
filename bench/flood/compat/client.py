# Subscriber for the compatibility test with the Python `websockets` package.
#   python client.py <url> <out.jsonl> <since> <seedUntil>
import asyncio, json, sys
import websockets

async def main(url, out, since, seed_until):
    f = open(out, "w")
    rec = lambda o: (f.write(json.dumps(o, ensure_ascii=False) + "\n"), f.flush())
    async with websockets.connect(url, max_size=1 << 22) as ws:
        rec({"client": f"python websockets {websockets.__version__}", "ext": ws.response.headers.get("Sec-WebSocket-Extensions")})
        await ws.send(json.dumps(["REQ", "live", {"kinds": [1], "since": int(since)}]))
        live = q_sent = 0
        async for text in ws:
            rec({"m": text})
            if text.startswith('["EVENT","live"'):
                live += 1
                if live % 25 == 0:
                    q_sent += 1
                    await ws.send(json.dumps(["REQ", "q", {"kinds": [1], "until": int(seed_until), "limit": 3}]))
                if '"content":"END"' in text:
                    rec({"done": True, "qSent": q_sent})
                    break

asyncio.run(main(*sys.argv[1:]))
