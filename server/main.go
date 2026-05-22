// server listens on a single port (:8080).
//
// - GET /tunnel  → WebSocket upgrade; daemon connects here
// - All other paths → HTTP reverse proxy through the tunnel
//
// Usage:
//
//	go run ./server
//	HTTP_ADDR=:8080 BASE_DOMAIN=tunnel.example.com go run ./server
package main

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Arnab-cloud/gotunnel/shared"
	"github.com/gorilla/websocket"
)

// ─── config ────────────────────────────────────────────────────────────────

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

var (
	httpAddr   = envOr("HTTP_ADDR", ":8080")
	baseDomain = envOr("BASE_DOMAIN", "localhost:8080")
)

// ─── tunnel registry ────────────────────────────────────────────────────────

type tunnel struct {
	id      string
	mux     *shared.Mux
	nextSID atomic.Uint32
}

func (t *tunnel) nextStreamID() uint32 {
	return t.nextSID.Add(2)
}

type registry struct {
	mu      sync.RWMutex
	tunnels map[string]*tunnel
}

func newRegistry() *registry { return &registry{tunnels: make(map[string]*tunnel)} }

func (r *registry) register(tok string, t *tunnel) {
	r.mu.Lock()
	r.tunnels[tok] = t
	r.mu.Unlock()
}

func (r *registry) remove(tok string) {
	r.mu.Lock()
	delete(r.tunnels, tok)
	r.mu.Unlock()
}

func (r *registry) get(tok string) (*tunnel, bool) {
	r.mu.RLock()
	t, ok := r.tunnels[tok]
	r.mu.RUnlock()
	return t, ok
}

// ─── token generation ───────────────────────────────────────────────────────

func randomToken() string {
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// ─── WebSocket upgrader ──────────────────────────────────────────────────────

var upgrader = websocket.Upgrader{
	HandshakeTimeout: 10 * time.Second,
	// Allow all origins — restrict this in production if needed.
	CheckOrigin: func(r *http.Request) bool { return true },
}

// ─── daemon handler ──────────────────────────────────────────────────────────

func tunnelHandler(reg *registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("websocket upgrade: %v", err)
			return
		}

		conn := shared.NewWSConn(ws)
		tok := randomToken()
		framer := shared.NewFramer(conn)
		mux := shared.NewMux(framer)

		t := &tunnel{id: tok, mux: mux}
		t.nextSID.Store(1) // server uses odd stream IDs

		reg.register(tok, t)
		log.Printf("[%s] daemon connected from %s", tok, r.RemoteAddr)

		// Send the assigned public URL to the daemon on the control stream (ID=0).
		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}
		// Railway (and most reverse proxies) set X-Forwarded-Proto.
		if proto := r.Header.Get("X-Forwarded-Proto"); proto != "" {
			scheme = proto
		}
		url := fmt.Sprintf("%s://%s/%s", scheme, baseDomain, tok)
		_ = framer.WriteFrame(shared.Frame{
			Type:     shared.FrameData,
			StreamID: 0,
			Payload:  []byte(url),
		})

		// Keepalive pings every 20 seconds.
		go func() {
			ticker := time.NewTicker(20 * time.Second)
			defer ticker.Stop()
			for range ticker.C {

				// WebSocket-level ping — visible to Render's proxy, resets idle timeout
				if err := ws.WriteControl(
					websocket.PingMessage,
					[]byte("ping"),
					time.Now().Add(5*time.Second),
				); err != nil {
					return
				}

				if err := framer.WriteFrame(shared.Frame{Type: shared.FramePing}); err != nil {
					return
				}
			}
		}()

		mux.Serve() // blocks until connection drops

		reg.remove(tok)
		ws.Close()
		log.Printf("[%s] daemon disconnected", tok)
	}
}

// ─── HTTP proxy handler ──────────────────────────────────────────────────────

type proxyHandler struct{ reg *registry }

func (h *proxyHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Route daemon WebSocket connections to the tunnel handler.
	if r.URL.Path == "/tunnel" {
		tunnelHandler(h.reg)(w, r)
		return
	}

	tok, rest := splitToken(r.URL.Path)
	if tok == "" {
		http.Error(w, "no tunnel token in path", http.StatusBadRequest)
		return
	}

	t, ok := h.reg.get(tok)
	if !ok {
		http.Error(w, fmt.Sprintf("tunnel %q not found or daemon not connected", tok), http.StatusNotFound)
		return
	}

	r.URL.Path = rest
	if r.URL.Path == "" {
		r.URL.Path = "/"
	}
	r.URL.Scheme = ""
	r.URL.Host = ""
	r.RequestURI = ""

	sid := t.nextStreamID()
	stream := t.mux.OpenStream(sid)
	defer func() {
		t.mux.RemoveStream(sid)
		stream.Close()
	}()

	if err := r.Write(stream); err != nil {
		http.Error(w, "failed to write request into tunnel: "+err.Error(), http.StatusBadGateway)
		return
	}
	if err := stream.CloseWrite(); err != nil {
		http.Error(w, "tunnel close-write error: "+err.Error(), http.StatusBadGateway)
		return
	}

	resp, err := http.ReadResponse(bufio.NewReader(stream), r)
	if err != nil {
		http.Error(w, "failed to read response from tunnel: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

// splitToken splits "/abc123/rest/of/path" → ("abc123", "/rest/of/path")
func splitToken(path string) (token, rest string) {
	if len(path) > 0 && path[0] == '/' {
		path = path[1:]
	}
	for i, c := range path {
		if c == '/' {
			return path[:i], path[i:]
		}
	}
	return path, "/"
}

// ─── main ────────────────────────────────────────────────────────────────────

func main() {
	reg := newRegistry()

	log.Printf("listening on %s (base domain: %s)", httpAddr, baseDomain)
	srv := &http.Server{
		Addr:         httpAddr,
		Handler:      &proxyHandler{reg: reg},
		ReadTimeout:  60 * time.Second,
		WriteTimeout: 60 * time.Second,
	}
	log.Fatal(srv.ListenAndServe())
}
