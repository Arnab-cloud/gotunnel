package shared

import (
	"fmt"
	"io"
	"sync"
)

// Stream is a virtual bidirectional channel inside the tunnel connection.
// It implements io.ReadWriteCloser.
type Stream struct {
	id     uint32
	framer *Framer

	buf   []byte
	bufMu sync.Mutex
	bufCV *sync.Cond

	closed    bool
	closedMu  sync.RWMutex
	remoteEOF bool // remote half-closed (no more data coming)
}

func newStream(id uint32, framer *Framer) *Stream {
	s := &Stream{id: id, framer: framer}
	s.bufCV = sync.NewCond(&s.bufMu)
	return s
}

// ID returns the stream's identifier.
func (s *Stream) ID() uint32 { return s.id }

// Write sends data to the remote side.
func (s *Stream) Write(p []byte) (int, error) {
	s.closedMu.RLock()
	if s.closed {
		s.closedMu.RUnlock()
		return 0, fmt.Errorf("stream %d: write on closed stream", s.id)
	}
	s.closedMu.RUnlock()

	if err := s.framer.WriteFrame(Frame{Type: FrameData, StreamID: s.id, Payload: p}); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Read blocks until data is available from the remote side.
func (s *Stream) Read(p []byte) (int, error) {
	s.bufMu.Lock()
	defer s.bufMu.Unlock()

	for len(s.buf) == 0 {
		if s.remoteEOF {
			return 0, io.EOF
		}
		s.closedMu.RLock()
		closed := s.closed
		s.closedMu.RUnlock()
		if closed {
			return 0, io.ErrClosedPipe
		}
		s.bufCV.Wait()
	}

	n := copy(p, s.buf)
	s.buf = s.buf[n:]
	return n, nil
}

// CloseWrite sends EOF to the remote, signaling no more data from our side.
func (s *Stream) CloseWrite() error {
	return s.framer.WriteFrame(Frame{Type: FrameEOF, StreamID: s.id})
}

// Close terminates the stream locally and notifies the remote.
func (s *Stream) Close() error {
	s.closedMu.Lock()
	if s.closed {
		s.closedMu.Unlock()
		return nil
	}
	s.closed = true
	s.closedMu.Unlock()

	s.bufCV.Broadcast() // wake any blocked Read
	return s.framer.WriteFrame(Frame{Type: FrameReset, StreamID: s.id})
}

// ingest is called by the Mux to deliver data received from the network.
func (s *Stream) ingest(data []byte) {
	s.bufMu.Lock()
	s.buf = append(s.buf, data...)
	s.bufCV.Signal()
	s.bufMu.Unlock()
}

// signalEOF marks the remote write side as done.
func (s *Stream) signalEOF() {
	s.bufMu.Lock()
	s.remoteEOF = true
	s.bufCV.Broadcast()
	s.bufMu.Unlock()
}

// Mux multiplexes many Streams over one Framer.
type Mux struct {
	framer  *Framer
	streams sync.Map // map[uint32]*Stream

	accept    chan *Stream
	acceptErr chan error

	closeOnce sync.Once
	done      chan struct{}
}

// NewMux creates a Mux. Call Serve() in a goroutine to start reading frames.
func NewMux(framer *Framer) *Mux {
	return &Mux{
		framer:    framer,
		accept:    make(chan *Stream, 64),
		acceptErr: make(chan error, 1),
		done:      make(chan struct{}),
	}
}

// OpenStream creates a new outbound stream with the given ID.
func (m *Mux) OpenStream(id uint32) *Stream {
	s := newStream(id, m.framer)
	m.streams.Store(id, s)
	return s
}

// Accept returns the next inbound stream opened by the remote.
func (m *Mux) Accept() (*Stream, error) {
	select {
	case s := <-m.accept:
		return s, nil
	case err := <-m.acceptErr:
		return nil, err
	case <-m.done:
		return nil, io.EOF
	}
}

// Serve reads frames forever and dispatches to the right stream.
// Blocks until the connection is closed.
func (m *Mux) Serve() {
	for {
		fr, err := m.framer.ReadFrame()
		if err != nil {
			m.closeOnce.Do(func() {
				select {
				case m.acceptErr <- err:
				default:
				}
				close(m.done)
			})
			return
		}

		switch fr.Type {
		case FramePing:
			_ = m.framer.WriteFrame(Frame{Type: FramePong, StreamID: fr.StreamID})

		case FramePong:
			// keepalive reply — nothing to do

		case FrameData:
			s := m.getOrCreate(fr.StreamID)
			s.ingest(fr.Payload)

		case FrameEOF:
			if s, ok := m.streams.Load(fr.StreamID); ok {
				s.(*Stream).signalEOF()
			}

		case FrameReset:
			if s, ok := m.streams.LoadAndDelete(fr.StreamID); ok {
				s.(*Stream).signalEOF()
			}
		}
	}
}

func (m *Mux) getOrCreate(id uint32) *Stream {
	if v, ok := m.streams.Load(id); ok {
		return v.(*Stream)
	}
	s := newStream(id, m.framer)
	m.streams.Store(id, s)
	// notify Accept waiters that a new inbound stream arrived
	select {
	case m.accept <- s:
	default:
	}
	return s
}

// RemoveStream cleans up a stream from the mux table.
func (m *Mux) RemoveStream(id uint32) {
	m.streams.Delete(id)
}
