package shared

import (
	"io"
	"net"
	"time"

	"github.com/gorilla/websocket"
)

// WSConn adapts a *websocket.Conn to the net.Conn interface.
// Gorilla WebSocket is message-oriented; this adapter presents it as a
// continuous byte stream by buffering the current message's reader.
type WSConn struct {
	conn   *websocket.Conn
	reader io.Reader // current message reader, nil when exhausted
}

// NewWSConn wraps a gorilla WebSocket connection as a net.Conn.
func NewWSConn(conn *websocket.Conn) net.Conn {
	return &WSConn{conn: conn}
}

func (c *WSConn) Read(p []byte) (int, error) {
	for {
		if c.reader != nil {
			n, err := c.reader.Read(p)
			if err == io.EOF {
				// Current message exhausted; fetch next on the next call.
				c.reader = nil
				if n > 0 {
					return n, nil
				}
				continue
			}
			return n, err
		}

		// Fetch the next WebSocket message.
		_, r, err := c.conn.NextReader()
		if err != nil {
			return 0, err
		}
		c.reader = r
	}
}

func (c *WSConn) Write(p []byte) (int, error) {
	w, err := c.conn.NextWriter(websocket.BinaryMessage)
	if err != nil {
		return 0, err
	}
	n, err := w.Write(p)
	if err != nil {
		return n, err
	}
	return n, w.Close()
}

func (c *WSConn) Close() error                       { return c.conn.Close() }
func (c *WSConn) LocalAddr() net.Addr                { return c.conn.LocalAddr() }
func (c *WSConn) RemoteAddr() net.Addr               { return c.conn.RemoteAddr() }
func (c *WSConn) SetDeadline(t time.Time) error      { return c.conn.SetReadDeadline(t) }
func (c *WSConn) SetReadDeadline(t time.Time) error  { return c.conn.SetReadDeadline(t) }
func (c *WSConn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }
