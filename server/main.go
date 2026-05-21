// server listens for:
//  1. Daemon TCP connections on TUNNEL_ADDR (default :7000)
//  2. Public HTTP requests on HTTP_ADDR  (default :8080)
//
// When a daemon connects it is assigned a random token/path prefix.
// Incoming HTTP requests whose first path segment matches the token are
// forwarded through the tunnel to the daemon.
//
// Usage:
//
//	go run ./server
//	TUNNEL_ADDR=:7000 HTTP_ADDR=:8080 BASE_DOMAIN=tunnel.example.com go run ./server
package main

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Arnab-cloud/gotunnel/shared"
)

// ─── config ────────────────────────────────────────────────────────────────

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

var (
	tunnelAddr = envOr("TUNNEL_ADDR", ":7000")
	httpAddr   = envOr("HTTP_ADDR", ":8080")
	baseDomain = envOr("BASE_DOMAIN", "localhost:8080")
)

// ─── tunnel registry ────────────────────────────────────────────────────────

type tunnel struct {
	id      string
	mux     *shared.Mux
	nextSID atomic.Uint32
}

// nextStreamID returns the next odd stream ID (server-initiated).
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

// ─── daemon listener ────────────────────────────────────────────────────────

func serveDaemon(reg *registry) {
	ln, err := net.Listen("tcp", tunnelAddr)
	if err != nil {
		log.Fatalf("tunnel listen %s: %v", tunnelAddr, err)
	}
	log.Printf("tunnel listener on %s", tunnelAddr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("tunnel accept: %v", err)
			continue
		}
		go handleDaemon(conn, reg)
	}
}

func handleDaemon(conn net.Conn, reg *registry) {
	tok := randomToken()
	framer := shared.NewFramer(conn)
	mux := shared.NewMux(framer)

	t := &tunnel{id: tok, mux: mux}
	t.nextSID.Store(1) // server uses odd stream IDs; first Add(2) → 3, so seed 1

	reg.register(tok, t)
	log.Printf("[%s] daemon connected from %s", tok, conn.RemoteAddr())

	// Send the assigned public URL to the daemon on the control stream (ID=0)
	url := fmt.Sprintf("http://%s/%s", baseDomain, tok)
	_ = framer.WriteFrame(shared.Frame{
		Type:     shared.FrameData,
		StreamID: 0,
		Payload:  []byte(url),
	})

	// Keepalive pings
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if err := framer.WriteFrame(shared.Frame{Type: shared.FramePing}); err != nil {
				return
			}
		}
	}()

	mux.Serve() // blocks until connection is closed

	reg.remove(tok)
	conn.Close()
	log.Printf("[%s] daemon disconnected", tok)
}

// ─── HTTP proxy handler ─────────────────────────────────────────────────────

type proxyHandler struct{ reg *registry }

func (h *proxyHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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

	// Rewrite URL so the daemon's local server sees a clean path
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

	// Forward the HTTP request into the tunnel stream
	if err := r.Write(stream); err != nil {
		http.Error(w, "failed to write request into tunnel: "+err.Error(), http.StatusBadGateway)
		return
	}
	// Signal no more data from our side
	if err := stream.CloseWrite(); err != nil {
		http.Error(w, "tunnel close-write error: "+err.Error(), http.StatusBadGateway)
		return
	}

	// Read HTTP response back from the stream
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

// ─── main ───────────────────────────────────────────────────────────────────

func main() {
	reg := newRegistry()
	go serveDaemon(reg)

	log.Printf("HTTP proxy on %s  (base domain: %s)", httpAddr, baseDomain)
	srv := &http.Server{
		Addr:         httpAddr,
		Handler:      &proxyHandler{reg: reg},
		ReadTimeout:  60 * time.Second,
		WriteTimeout: 60 * time.Second,
	}
	log.Fatal(srv.ListenAndServe())
}
