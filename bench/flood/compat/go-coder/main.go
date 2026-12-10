// Subscriber for the compatibility test with github.com/coder/websocket, which keeps
// a sliding window (context takeover) when the server allows it.
//   go run . <url> <out.jsonl> <since> <seedUntil>
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/coder/websocket"
)

func main() {
	url, out := os.Args[1], os.Args[2]
	since, _ := strconv.Atoi(os.Args[3])
	seedUntil, _ := strconv.Atoi(os.Args[4])
	f, _ := os.Create(out)
	rec := func(o any) { b, _ := json.Marshal(o); f.Write(append(b, '\n')) }
	ctx := context.Background()
	c, resp, err := websocket.Dial(ctx, url, &websocket.DialOptions{CompressionMode: websocket.CompressionContextTakeover})
	if err != nil {
		rec(map[string]any{"error": err.Error()})
		os.Exit(1)
	}
	c.SetReadLimit(1 << 22)
	rec(map[string]any{"client": "go coder/websocket (context takeover)", "ext": resp.Header.Get("Sec-WebSocket-Extensions")})
	send := func(v any) { b, _ := json.Marshal(v); c.Write(ctx, websocket.MessageText, b) }
	send([]any{"REQ", "live", map[string]any{"kinds": []int{1}, "since": since}})
	live, qSent := 0, 0
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			rec(map[string]any{"error": err.Error()})
			os.Exit(1)
		}
		text := string(data)
		rec(map[string]any{"m": text})
		if strings.HasPrefix(text, `["EVENT","live"`) {
			live++
			if live%25 == 0 {
				qSent++
				send([]any{"REQ", "q", map[string]any{"kinds": []int{1}, "until": seedUntil, "limit": 3}})
			}
			if strings.Contains(text, `"content":"END"`) {
				rec(map[string]any{"done": true, "qSent": qSent})
				c.Close(websocket.StatusNormalClosure, "")
				fmt.Println("done")
				return
			}
		}
	}
}
