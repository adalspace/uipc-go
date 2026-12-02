package uipc

import (
	"context"
	"errors"
	"net"
	"sync"
)

var ErrServerServing = errors.New("uipc: server is already serving")

// Handler handles one request. Return nil, nil to send no response. Returning
// an error closes that client connection. Handlers run concurrently across
// clients and sequentially within a connection. The context is canceled on
// server shutdown; handlers must honor it if they perform blocking work.
type Handler func(context.Context, *Conn, Message) (*Message, error)

// Server listens on a Unix-domain stream socket. Use either Accept for manual
// connection handling or Serve for request/response handling, without mixing
// the two. A Server must be created with Listen or NewServer and must not be
// copied.
type Server struct {
	listener net.Listener
	mu       sync.Mutex
	active   map[*Conn]struct{}
	closed   bool
	serving  bool
	cancel   context.CancelFunc
}

// Listen binds and starts listening. It does not remove existing paths.
// Closing the server removes its socket path using net.UnixListener semantics.
func Listen(path string) (*Server, error) {
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	return NewServer(l), nil
}

// NewServer takes ownership of an existing listener. This also permits custom
// transports and listeners configured with net.ListenConfig.
func NewServer(listener net.Listener) *Server {
	return &Server{listener: listener, active: make(map[*Conn]struct{})}
}

func (s *Server) Addr() net.Addr { return s.listener.Addr() }

// Accept accepts a connection owned by the caller. Server.Close does not close
// manually accepted connections.
func (s *Server) Accept() (*Conn, error) {
	c, err := s.listener.Accept()
	if err != nil {
		return nil, err
	}
	return NewConn(c), nil
}

// Close is idempotent. It stops accepting clients, cancels handler contexts,
// and closes connections managed by Serve. Serve waits for handlers to return;
// Close itself does not wait and may safely be called by a handler.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	if s.cancel != nil {
		s.cancel()
	}
	clients := make([]*Conn, 0, len(s.active))
	for c := range s.active {
		clients = append(clients, c)
	}
	s.mu.Unlock()
	err := s.listener.Close()
	for _, c := range clients {
		c.Close()
	}
	return err
}

// Serve handles requests until ctx is canceled or the server is closed.
// Each connection may carry multiple requests. Invalid messages, mismatched
// responses, handler errors, and client I/O errors close only that client.
// Once started, Serve closes the server and waits for its handlers before
// returning.
// Cancellation returns ctx.Err(); explicit Close returns net.ErrClosed.
func (s *Server) Serve(ctx context.Context, handler Handler) error {
	if handler == nil {
		return errors.New("uipc: nil handler")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return net.ErrClosed
	}
	if s.serving {
		s.mu.Unlock()
		return ErrServerServing
	}
	s.serving = true
	serveCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.mu.Unlock()
	stop := context.AfterFunc(ctx, func() { s.Close() })
	var workers sync.WaitGroup
	defer func() {
		stop()
		s.Close()
		cancel()
		workers.Wait()
	}()
	for {
		c, err := s.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			c.Close()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return net.ErrClosed
		}
		s.active[c] = struct{}{}
		s.mu.Unlock()
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer func() {
				c.Close()
				s.mu.Lock()
				delete(s.active, c)
				s.mu.Unlock()
			}()
			for {
				request, err := c.ReadMessage()
				if err != nil || request.Type != Request {
					return
				}
				response, err := handler(serveCtx, c, request)
				if err != nil {
					return
				}
				if response == nil {
					continue
				}
				if response.Type != Response || response.Version != request.Version || response.RequestID != request.RequestID {
					return
				}
				if err := c.WriteMessage(*response); err != nil {
					return
				}
			}
		}()
	}
}
