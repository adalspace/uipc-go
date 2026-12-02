package uipc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"
)

// A listener backed by net.Pipe exercises the complete server lifecycle even
// on hosts whose sandbox prohibits socket syscalls.
type memoryListener struct {
	pending chan net.Conn
	done    chan struct{}
	once    sync.Once
}

func newMemoryListener() *memoryListener {
	return &memoryListener{pending: make(chan net.Conn), done: make(chan struct{})}
}

func (l *memoryListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.pending:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l *memoryListener) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *memoryListener) Addr() net.Addr { return memoryAddr{} }

type memoryAddr struct{}

func (memoryAddr) Network() string { return "memory" }
func (memoryAddr) String() string  { return "memory" }

func (l *memoryListener) dial() (*Conn, error) {
	left, right := net.Pipe()
	left.SetDeadline(time.Now().Add(10 * time.Second))
	right.SetDeadline(time.Now().Add(10 * time.Second))
	select {
	case l.pending <- right:
		return NewConn(left), nil
	case <-l.done:
		left.Close()
		right.Close()
		return nil, net.ErrClosed
	case <-time.After(5 * time.Second):
		left.Close()
		right.Close()
		return nil, context.DeadlineExceeded
	}
}

func TestServerInMemory(t *testing.T) {
	l := newMemoryListener()
	s := NewServer(l)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx, echoHandler) }()
	t.Cleanup(func() {
		cancel()
		s.Close()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) && !errors.Is(err, net.ErrClosed) {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve did not stop")
		}
	})
	const clients = 16
	errs := make(chan error, clients)
	for i := 0; i < clients; i++ {
		go func(i int) {
			c, err := l.dial()
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			for j := 0; j < 10; j++ {
				payload := []byte(fmt.Sprintf("client %d request %d", i, j))
				response, err := c.RoundTrip(NewRequest(payload))
				if err != nil {
					errs <- err
					return
				}
				if !bytes.Equal(response.Payload, payload) {
					errs <- fmt.Errorf("wrong response")
					return
				}
			}
			errs <- nil
		}(i)
	}
	for i := 0; i < clients; i++ {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	for _, data := range [][]byte{{0, 0, 0, 5}, {0, 0, 0, 6, 1, 2, 0, 0, 0, 1}} {
		c, err := l.dial()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write(data); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ReadMessage(); err == nil {
			t.Fatal("malformed client was accepted")
		}
		c.Close()
	}
	c, err := l.dial()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	const calls = 32
	for i := 0; i < calls; i++ {
		go func(i int) {
			_, err := c.RoundTrip(NewRequest([]byte{byte(i)}))
			errs <- err
		}(i)
	}
	for i := 0; i < calls; i++ {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	if err := s.Serve(ctx, echoHandler); !errors.Is(err, ErrServerServing) {
		t.Fatalf("duplicate Serve: %v", err)
	}
	if s.Addr().String() != "memory" {
		t.Fatalf("address: %v", s.Addr())
	}
}

func TestServerShutdownInMemory(t *testing.T) {
	for _, closeFromHandler := range []bool{false, true} {
		t.Run(fmt.Sprint(closeFromHandler), func(t *testing.T) {
			l := newMemoryListener()
			s := NewServer(l)
			defer s.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			entered := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				done <- s.Serve(ctx, func(ctx context.Context, _ *Conn, _ Message) (*Message, error) {
					close(entered)
					if closeFromHandler {
						s.Close()
					}
					<-ctx.Done()
					return nil, ctx.Err()
				})
			}()
			idle, err := l.dial()
			if err != nil {
				t.Fatal(err)
			}
			defer idle.Close()
			client, err := l.dial()
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			if err := client.WriteMessage(NewRequest(nil)); err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not start")
			}
			if !closeFromHandler {
				cancel()
			}
			select {
			case err := <-done:
				want := error(context.Canceled)
				if closeFromHandler {
					want = net.ErrClosed
				}
				if !errors.Is(err, want) {
					t.Fatalf("Serve: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("server did not stop")
			}
			if _, err := idle.ReadMessage(); err == nil {
				t.Fatal("idle connection left open")
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if err := s.Serve(context.Background(), echoHandler); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("Serve after Close: %v", err)
			}
		})
	}
}

func TestServerHandlerOutcomes(t *testing.T) {
	for _, mode := range []string{"error", "mismatch", "no response"} {
		t.Run(mode, func(t *testing.T) {
			l := newMemoryListener()
			s := NewServer(l)
			defer s.Close()
			done := make(chan error, 1)
			calls := 0
			go func() {
				done <- s.Serve(context.Background(), func(_ context.Context, _ *Conn, request Message) (*Message, error) {
					calls++
					if mode == "error" {
						return nil, fmt.Errorf("handler error")
					}
					if mode == "no response" && calls == 1 {
						return nil, nil
					}
					response := request.Response(nil)
					if mode == "mismatch" {
						response.RequestID++
					}
					return &response, nil
				})
			}()
			c, err := l.dial()
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if mode == "no response" {
				if err := c.WriteMessage(NewRequest(nil)); err != nil {
					t.Fatal(err)
				}
				if _, err := c.RoundTrip(NewRequest(nil)); err != nil {
					t.Fatal(err)
				}
			} else if _, err := c.RoundTrip(NewRequest(nil)); err == nil {
				t.Fatal("unexpected response")
			}
			s.Close()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("server did not stop")
			}
		})
	}
}
