// Subscriber for the compatibility test with github.com/gorilla/websocket, which only
// supports compression without context takeover (server_no_context_takeover).
//   go run . <url> <out.jsonl> <since> <seedUntil>
package main

import (
	"encoding/json"
	"os"
	"strconv"
	"strings"

	"github.com/gorilla/websocket"
)

func main() {
	url, out := os.Args[1], os.Args[2]
	since, _ := strconv.Atoi(os.Args[3])
	seedUntil, _ := strconv.Atoi(os.Args[4])
	f, _ := os.Create(out)
	rec := func(o any) { b, _ := json.Marshal(o); f.Write(append(b, '\n')) }
	d := websocket.Dialer{EnableCompression: true}
	c, resp, err := d.Dial(url, nil)
	if err != nil {
		rec(map[string]any{"error": err.Error()})
		os.Exit(1)
	}
	c.SetReadLimit(1 << 22)
	rec(map[string]any{"client": "go gorilla/websocket", "ext": resp.Header.Get("Sec-WebSocket-Extensions")})
	c.WriteJSON([]any{"REQ", "live", map[string]any{"kinds": []int{1}, "since": since}})
	live, qSent := 0, 0
	for {
		_, data, err := c.ReadMessage()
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
				c.WriteJSON([]any{"REQ", "q", map[string]any{"kinds": []int{1}, "until": seedUntil, "limit": 3}})
			}
			if strings.Contains(text, `"content":"END"`) {
				rec(map[string]any{"done": true, "qSent": qSent})
				c.Close()
				return
			}
		}
	}
}
