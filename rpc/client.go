package rpc

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	uipc "github.com/adalspace/uipc-go"
)

// Client owns a connection and serializes entire exchanges. Do not copy it or
// mix direct raw/framed I/O with its calls. Use separate clients for parallel I/O.
type Client struct {
	conn      *uipc.Conn
	gate      chan struct{}
	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

// NewClient takes ownership of conn. A nil connection panics immediately.
func NewClient(conn *uipc.Conn) *Client {
	if conn == nil {
		panic("rpc: nil connection")
	}
	return &Client{conn: conn, gate: make(chan struct{}, 1)}
}

// Dial connects using context.Background. The owner must close the client.
func Dial(path string) (*Client, error) { return DialContext(context.Background(), path) }

// DialContext controls dialing only; Call contexts control subsequent exchanges.
func DialContext(ctx context.Context, path string) (*Client, error) {
	c, e := uipc.DialContext(ctx, path)
	if e != nil {
		return nil, e
	}
	return NewClient(c), nil
}

// Close is idempotent and unblocks active I/O without waiting for the call gate.
func (c *Client) Close() error {
	c.closed.Store(true)
	c.closeOnce.Do(func() { c.closeErr = c.conn.Close() })
	return c.closeErr
}

// Call invokes an exact route. Nil data is an empty compound. Cancellation of
// active I/O retires the connection; queued cancellation leaves it untouched.
// A timeout does not prove that the operation was not executed: do not blindly retry.
func (c *Client) Call(ctx context.Context, endpoint, method string, data uipc.Compound) (uipc.Value, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	payload, err := encodeRequest(Request{Route{endpoint, method}, data})
	if err != nil {
		return nil, err
	}
	select {
	case c.gate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-c.gate }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.closed.Load() {
		return nil, net.ErrClosed
	}
	deadline, hasDeadline := ctx.Deadline()
	if hasDeadline {
		if err = c.conn.SetDeadline(deadline); err != nil {
			c.Close()
			return nil, err
		}
	}
	// Cancellation observed before starting I/O leaves the connection usable.
	if err = ctx.Err(); err != nil {
		if hasDeadline {
			if cleanupErr := c.conn.SetDeadline(time.Time{}); cleanupErr != nil {
				c.Close()
			}
		}
		return nil, err
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { c.Close(); close(done) })
	response, exchangeErr := c.conn.RoundTrip(uipc.NewRequest(payload))
	var value uipc.Value
	var remote *RPCError
	if exchangeErr == nil {
		value, remote, exchangeErr = decodeResponse(response.Payload)
		if exchangeErr == nil {
			exchangeErr = c.conn.SetDeadline(time.Time{})
		}
	}
	// Join a running callback before releasing the gate, including validation
	// and deadline cleanup. No callback can outlive this exchange.
	if !stop() {
		<-done
		c.Close()
		return nil, ctx.Err()
	}
	if err = ctx.Err(); err != nil {
		c.Close()
		return nil, err
	}
	if exchangeErr != nil {
		c.Close()
		var ne net.Error
		if hasDeadline && errors.As(exchangeErr, &ne) && ne.Timeout() && !time.Now().Before(deadline) {
			return nil, context.DeadlineExceeded
		}
		return nil, exchangeErr
	}
	if remote != nil {
		return nil, remote
	}
	return value, nil
}
