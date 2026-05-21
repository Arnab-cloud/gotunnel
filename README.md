# gotunnel

A lightweight reverse tunneling tool written in Go. Expose a local port on your machine to the public internet through a remote server — no firewall changes, no static IP required.

---

## How It Works

```
User → HTTP Request → Server (:8080) → Tunnel (:7000) → Daemon → localhost:<port>
```

The **server** runs on a publicly accessible machine. The **daemon** runs on your local machine (e.g. a Windows workstation behind NAT). The daemon initiates an outbound TCP connection to the server, which the server uses to forward incoming HTTP requests back through to your local port.

Communication over the tunnel uses a custom binary framing protocol that multiplexes multiple concurrent HTTP requests over a single persistent TCP connection.

---

## Project Structure

```
gotunnel/
├── go.mod
├── server/
│   └── main.go        # Public-facing server: HTTP proxy + tunnel listener
├── daemon/
│   └── main.go        # Local agent: connects to server, forwards to local port
└── shared/
    ├── framing.go     # Binary frame serialisation (type + stream ID + payload)
    └── mux.go         # Stream multiplexer over a single TCP connection
```

---

## Getting Started

### Prerequisites

- Go 1.21 or later
- A publicly accessible server (VPS, cloud VM, etc.) for the server component

### Build

```bash
# Clone or place the source in your Go workspace
cd gotunnel

# Build the server (runs on your remote machine)
go build -o tunnel-server ./server

# Build the daemon (runs on your local/Windows machine)
go build -o tunnel-daemon ./daemon

# Cross-compile daemon for Windows from Linux/macOS
GOOS=windows GOARCH=amd64 go build -o tunnel-daemon.exe ./daemon
```

---

## Usage

### 1. Start the server (on your remote machine)

```bash
./tunnel-server
```

By default the server listens on:

| Port | Purpose |
|------|---------|
| `:8080` | Public HTTP endpoint (users send requests here) |
| `:7000` | Tunnel listener (daemon connects here) |

### 2. Start the daemon (on your local machine)

```bash
# Forward localhost:3000 through the tunnel
./tunnel-daemon --server=YOUR_SERVER_IP:7000 --port=3000
```

On startup the daemon prints the public URL assigned to your session:

```
✓ Forwarding http://your-server:8080/a6f644e91a71  →  localhost:3000
```

Anyone with that URL can now reach your local service.

---

## Configuration

### Server

Configured via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `TUNNEL_ADDR` | `:7000` | Address the daemon connects to |
| `HTTP_ADDR` | `:8080` | Address users send HTTP requests to |
| `BASE_DOMAIN` | `localhost:8080` | Domain used when generating public URLs |

Example with a real domain:

```bash
BASE_DOMAIN=tunnel.example.com HTTP_ADDR=:80 TUNNEL_ADDR=:7000 ./tunnel-server
```

### Daemon

Configured via command-line flags:

| Flag | Default | Description |
|------|---------|-------------|
| `--server` | `localhost:7000` | Tunnel server address (`host:port`) |
| `--port` | `3000` | Local port to forward requests to |
| `--retry` | `5` | Reconnect delay in seconds on disconnect |

---

## Wire Protocol

Frames are transmitted in binary, big-endian format:

```
┌──────────┬─────────────┬────────────────┬─────────────────┐
│  1 byte  │   4 bytes   │    4 bytes     │     N bytes     │
│   Type   │  Stream ID  │ Payload Length │     Payload     │
└──────────┴─────────────┴────────────────┴─────────────────┘
```

| Frame Type | Value | Description |
|------------|-------|-------------|
| `DATA`     | `1`   | HTTP request or response bytes for a stream |
| `EOF`      | `2`   | Half-close: no more data from this side |
| `RESET`    | `3`   | Abruptly terminate a stream |
| `PING`     | `4`   | Keepalive sent by the server every 30 seconds |
| `PONG`     | `5`   | Keepalive reply from the daemon |

Stream ID `0` is reserved for the control channel (e.g. sending the assigned URL on connect). Server-initiated streams use odd IDs; this leaves even IDs available for future daemon-initiated streams.

---

## Limitations

- **Single daemon per token** — each daemon connection receives one unique URL. Multiple daemons can connect simultaneously and each gets its own independent token.
- **HTTP only** — the current implementation proxies HTTP/1.1. WebSocket and HTTPS termination are not yet supported.
- **No authentication** — the tunnel listener accepts any incoming daemon connection. For production use, add TLS mutual authentication or a pre-shared token handshake.
- **Single user assumed** — token URLs are not access-controlled; anyone who knows the URL can reach the tunneled service.

---

## Roadmap

- [ ] TLS support (server ↔ daemon and public HTTPS endpoint)
- [ ] Daemon authentication (pre-shared key or certificate)
- [ ] WebSocket proxying
- [ ] Custom subdomain support (e.g. `myapp.tunnel.example.com`)
- [ ] Multi-user support with isolated namespaces

---

## License

[MIT](LICENSE)
