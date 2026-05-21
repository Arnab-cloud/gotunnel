// Package shared defines the wire protocol between server and daemon.
//
// Frame layout (binary, big-endian):
//
//	[1 byte:  FrameType]
//	[4 bytes: StreamID ]
//	[4 bytes: Payload length]
//	[N bytes: Payload  ]
package shared

import (
	"encoding/binary"
	"fmt"
	"io"
	"sync"
)

// FrameType identifies the purpose of a frame.
type FrameType uint8

const (
	// FrameData carries raw HTTP request/response bytes for a stream.
	FrameData FrameType = iota + 1
	// FrameEOF signals that a stream's write side is done (half-close).
	FrameEOF
	// FrameReset abruptly terminates a stream (e.g. upstream error).
	FrameReset
	// FramePing is a keepalive sent by the server; daemon replies with FramePong.
	FramePing
	// FramePong is the daemon's reply to a ping.
	FramePong
)

const headerSize = 1 + 4 + 4 // type + streamID + length

// Frame is a single multiplexed message.
type Frame struct {
	Type     FrameType
	StreamID uint32
	Payload  []byte
}

// Framer serialises/deserialises frames on a single net.Conn.
// It is safe for concurrent writes (reads must be done by a single goroutine).
type Framer struct {
	conn io.ReadWriter
	mu   sync.Mutex // guards writes
}

// NewFramer wraps any ReadWriter (typically a net.Conn).
func NewFramer(conn io.ReadWriter) *Framer {
	return &Framer{conn: conn}
}

// WriteFrame sends a frame atomically.
func (f *Framer) WriteFrame(fr Frame) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	header := make([]byte, headerSize)
	header[0] = byte(fr.Type)
	binary.BigEndian.PutUint32(header[1:5], fr.StreamID)
	binary.BigEndian.PutUint32(header[5:9], uint32(len(fr.Payload)))

	if _, err := f.conn.Write(header); err != nil {
		return fmt.Errorf("write header: %w", err)
	}
	if len(fr.Payload) > 0 {
		if _, err := f.conn.Write(fr.Payload); err != nil {
			return fmt.Errorf("write payload: %w", err)
		}
	}
	return nil
}

// ReadFrame blocks until a full frame is available.
// Must be called by exactly one goroutine.
func (f *Framer) ReadFrame() (Frame, error) {
	header := make([]byte, headerSize)
	if _, err := io.ReadFull(f.conn, header); err != nil {
		return Frame{}, fmt.Errorf("read header: %w", err)
	}

	fr := Frame{
		Type:     FrameType(header[0]),
		StreamID: binary.BigEndian.Uint32(header[1:5]),
	}
	length := binary.BigEndian.Uint32(header[5:9])
	if length > 0 {
		fr.Payload = make([]byte, length)
		if _, err := io.ReadFull(f.conn, fr.Payload); err != nil {
			return Frame{}, fmt.Errorf("read payload: %w", err)
		}
	}
	return fr, nil
}
