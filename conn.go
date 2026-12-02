package uipc

import (
	"context"
	"net"
	"sync"
)

// Conn wraps a net.Conn with UIPC framing. Concurrent ReadMessage calls and
// concurrent WriteMessage calls are serialized independently. Raw Read/Write
// operations must not be mixed with framed operations in the same direction.
// A Conn must not be copied after first use.
type Conn struct {
	net.Conn
	readMu    sync.Mutex
	writeMu   sync.Mutex
	requestMu sync.Mutex
}

// NewConn takes ownership of conn. Closing the wrapper closes conn.
// Use net.FileConn to wrap an existing socket file descriptor first.
func NewConn(conn net.Conn) *Conn { return &Conn{Conn: conn} }

// Dial connects to a Unix-domain stream socket.
func Dial(path string) (*Conn, error) { return DialContext(context.Background(), path) }

// DialContext connects to a Unix-domain stream socket. The context controls
// connection establishment; use deadlines for subsequent reads and writes.
func DialContext(ctx context.Context, path string) (*Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	return NewConn(conn), nil
}

func (c *Conn) ReadMessage() (Message, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	return ReadMessage(c.Conn)
}

func (c *Conn) WriteMessage(m Message) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return WriteMessage(c.Conn, m)
}

// RoundTrip sends a request and reads its matching response. Concurrent
// RoundTrip calls are serialized; do not mix them with manual framed or raw
// I/O. SetDeadline can bound the complete exchange. I/O errors or mismatched
// responses close the connection because its protocol state is uncertain.
func (c *Conn) RoundTrip(request Message) (Message, error) {
	c.requestMu.Lock()
	defer c.requestMu.Unlock()
	if request.Type != Request {
		return Message{}, ErrInvalidMessage
	}
	if err := validateMessage(request.Version, request.Type, len(request.Payload)); err != nil {
		return Message{}, err
	}
	if err := c.WriteMessage(request); err != nil {
		c.Close()
		return Message{}, err
	}
	response, err := c.ReadMessage()
	if err != nil {
		c.Close()
		return Message{}, err
	}
	if response.Type != Response || response.Version != request.Version || response.RequestID != request.RequestID {
		c.Close()
		return Message{}, ErrUnexpectedResponse
	}
	return response, nil
}
