// server listens on a single port (:8080) for both daemon tunnel connections
// and public HTTP requests.
//
// When a new TCP connection arrives, the server peeks at the first bytes.
// If it matches the daemon handshake magic, the connection is handed to the
// tunnel handler. Otherwise it is served as a normal HTTP request.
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
	httpAddr   = envOr("HTTP_ADDR", ":8080")
	baseDomain = envOr("BASE_DOMAIN", "localhost:8080")
)

// handshake is the magic string the daemon sends immediately after connecting.
// It must not look like a valid HTTP method to avoid ambiguity.
const handshake = "TUNNEL-CONNECT\n"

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

// ─── connection dispatcher ───────────────────────────────────────────────────

// connDispatcher accepts raw TCP connections on a single port and routes them
// to either the daemon handler or the HTTP server based on the handshake magic.
type connDispatcher struct {
	reg        *registry
	httpServer *http.Server
}

func (d *connDispatcher) serve(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept: %v", err)
			continue
		}
		go d.dispatch(conn)
	}
}

func (d *connDispatcher) dispatch(conn net.Conn) {
	br := bufio.NewReader(conn)

	// Peek at exactly len(handshake) bytes — nothing is consumed from the conn.
	magic, err := br.Peek(len(handshake))
	if err != nil {
		// Not enough bytes or connection closed before we could decide.
		conn.Close()
		return
	}

	if string(magic) == handshake {
		// Consume the handshake bytes so the framer sees clean data.
		br.Discard(len(handshake))
		// Pass the bufio.Reader-wrapped conn so we don't lose buffered bytes.
		handleDaemon(&bufferedConn{br: br, Conn: conn}, d.reg)
	} else {
		// Wrap in bufferedConn so the HTTP server can read the already-peeked bytes.
		httpConn := &bufferedConn{br: br, Conn: conn}
		http.Serve(newSingleListener(httpConn), d.httpServer.Handler)
	}
}

// ─── bufferedConn ────────────────────────────────────────────────────────────

// bufferedConn wraps a net.Conn with a bufio.Reader so that bytes peeked
// during dispatch are not lost when subsequent reads are performed.
type bufferedConn struct {
	br *bufio.Reader
	net.Conn
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.br.Read(p)
}

// ─── singleListener ──────────────────────────────────────────────────────────

// singleListener is a net.Listener that yields exactly one connection then
// blocks forever. Used to hand a single conn to http.Serve.
type singleListener struct {
	conn net.Conn
	once sync.Once
	ch   chan net.Conn
}

func newSingleListener(conn net.Conn) *singleListener {
	ch := make(chan net.Conn, 1)
	ch <- conn
	return &singleListener{conn: conn, ch: ch}
}

func (l *singleListener) Accept() (net.Conn, error) {
	c, ok := <-l.ch
	if !ok {
		return nil, fmt.Errorf("listener closed")
	}
	return c, nil
}

func (l *singleListener) Close() error   { return nil }
func (l *singleListener) Addr() net.Addr { return l.conn.LocalAddr() }

// ─── daemon handler ──────────────────────────────────────────────────────────

func handleDaemon(conn net.Conn, reg *registry) {
	tok := randomToken()
	framer := shared.NewFramer(conn)
	mux := shared.NewMux(framer)

	t := &tunnel{id: tok, mux: mux}
	t.nextSID.Store(1) // server uses odd stream IDs

	reg.register(tok, t)
	log.Printf("[%s] daemon connected from %s", tok, conn.RemoteAddr())

	// Send the assigned public URL to the daemon on the control stream (ID=0).
	url := fmt.Sprintf("http://%s/%s", baseDomain, tok)
	_ = framer.WriteFrame(shared.Frame{
		Type:     shared.FrameData,
		StreamID: 0,
		Payload:  []byte(url),
	})

	// Keepalive pings every 30 seconds.
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if err := framer.WriteFrame(shared.Frame{Type: shared.FramePing}); err != nil {
				return
			}
		}
	}()

	mux.Serve() // blocks until connection drops

	reg.remove(tok)
	conn.Close()
	log.Printf("[%s] daemon disconnected", tok)
}

// ─── HTTP proxy handler ──────────────────────────────────────────────────────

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

	ln, err := net.Listen("tcp", httpAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", httpAddr, err)
	}
	log.Printf("listening on %s (HTTP + tunnel, base domain: %s)", httpAddr, baseDomain)

	httpSrv := &http.Server{
		Handler:      &proxyHandler{reg: reg},
		ReadTimeout:  60 * time.Second,
		WriteTimeout: 60 * time.Second,
	}

	dispatcher := &connDispatcher{reg: reg, httpServer: httpSrv}
	dispatcher.serve(ln) // blocks forever
}
