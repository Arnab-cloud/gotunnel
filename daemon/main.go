// daemon connects to the tunnel server and forwards tunneled HTTP requests
// to a local port on the host machine.
//
// Usage (Windows or Linux):
//
//	go run ./daemon --server=YOUR_SERVER:8080 --port=3000
//
// Flags:
//
//	--server   address of the tunnel server   (default: localhost:8080)
//	--port     local port to forward to       (default: 3000)
//	--retry    seconds between reconnects     (default: 5)
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Arnab-cloud/gotunnel/shared"
)

var (
	serverAddr = flag.String("server", "localhost:8080", "tunnel server address (host:port)")
	localPort  = flag.Int("port", 3000, "local port to forward to")
	retryDelay = flag.Int("retry", 5, "reconnect delay in seconds")
)

// handshake must match the constant in server/main.go exactly.
const handshake = "TUNNEL-CONNECT\n"

func main() {
	flag.Parse()

	for {
		log.Printf("connecting to tunnel server %s ...", *serverAddr)
		if err := run(); err != nil {
			log.Printf("disconnected: %v — retrying in %ds", err, *retryDelay)
		}
		time.Sleep(time.Duration(*retryDelay) * time.Second)
	}
}

func run() error {
	conn, err := net.DialTimeout("tcp", *serverAddr, 10*time.Second)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	// Send the magic handshake so the server routes this connection to the
	// tunnel handler instead of the HTTP handler.
	if _, err := fmt.Fprint(conn, handshake); err != nil {
		return fmt.Errorf("send handshake: %w", err)
	}

	framer := shared.NewFramer(conn)
	mux := shared.NewMux(framer)

	// The first frame on stream 0 carries our assigned public URL.
	urlFrame, err := framer.ReadFrame()
	if err != nil {
		return fmt.Errorf("read URL frame: %w", err)
	}
	publicURL := strings.TrimSpace(string(urlFrame.Payload))
	log.Printf("tunnel ready — public URL: %s", publicURL)
	fmt.Printf("\n  ✓ Forwarding %s  →  localhost:%d\n\n", publicURL, *localPort)

	go mux.Serve()

	for {
		stream, err := mux.Accept()
		if err != nil {
			return fmt.Errorf("accept stream: %w", err)
		}
		go handleStream(stream, *localPort)
	}
}

// handleStream reads an HTTP request from the tunnel stream, forwards it to
// localhost:<port>, and writes the HTTP response back into the stream.
func handleStream(stream *shared.Stream, port int) {
	defer stream.Close()

	req, err := http.ReadRequest(bufio.NewReader(stream))
	if err != nil {
		log.Printf("[stream %d] parse request: %v", stream.ID(), err)
		return
	}

	localAddr := fmt.Sprintf("localhost:%d", port)
	backend, err := net.DialTimeout("tcp", localAddr, 5*time.Second)
	if err != nil {
		log.Printf("[stream %d] dial local %s: %v", stream.ID(), localAddr, err)
		writeErrorResponse(stream, http.StatusBadGateway,
			fmt.Sprintf("daemon could not reach localhost:%d — is it running?", port))
		return
	}
	defer backend.Close()

	if err := req.Write(backend); err != nil {
		log.Printf("[stream %d] write to backend: %v", stream.ID(), err)
		writeErrorResponse(stream, http.StatusBadGateway, "daemon write error: "+err.Error())
		return
	}

	resp, err := http.ReadResponse(bufio.NewReader(backend), req)
	if err != nil {
		log.Printf("[stream %d] read backend response: %v", stream.ID(), err)
		writeErrorResponse(stream, http.StatusBadGateway, "daemon read error: "+err.Error())
		return
	}
	defer resp.Body.Close()

	if err := resp.Write(stream); err != nil {
		log.Printf("[stream %d] write response to stream: %v", stream.ID(), err)
	}
}

func writeErrorResponse(w io.Writer, code int, msg string) {
	body := msg + "\n"
	fmt.Fprintf(w,
		"HTTP/1.1 %d %s\r\nContent-Type: text/plain\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
		code, http.StatusText(code), len(body), body,
	)
}
