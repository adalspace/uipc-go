package rpc

import (
	"context"
	"errors"
	"sync"

	uipc "github.com/adalspace/uipc-go"
)

// HandlerFunc processes an RPC. Conn is for peer metadata only: handlers must
// not read, write, or perform nested RoundTrip on the active stream.
type HandlerFunc func(context.Context, *uipc.Conn, Request) (uipc.Value, error)

// Middleware wraps a handler; the first registered middleware is outermost.
// Constructors must return a non-nil handler. Trusted middleware must preserve routes.
type Middleware func(HandlerFunc) HandlerFunc

// Router dispatches exact routes. Configure before serving; never copy after use.
// Its zero value is usable.
type Router struct {
	mu         sync.Mutex
	routes     map[Route]HandlerFunc
	middleware []Middleware
	frozen     bool
	once       sync.Once
	chain      HandlerFunc
}

// NewRouter creates an empty router.
func NewRouter() *Router { return &Router{routes: make(map[Route]HandlerFunc)} }

// Handle registers an exact pair, rejecting invalid, nil, duplicate or frozen registration.
func (r *Router) Handle(endpoint, method string, h HandlerFunc) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	route := Route{endpoint, method}
	if r.frozen || !validRoute(route) || h == nil {
		return errors.New("rpc: invalid or frozen registration")
	}
	if r.routes == nil {
		r.routes = make(map[Route]HandlerFunc)
	}
	if _, ok := r.routes[route]; ok {
		return errors.New("rpc: duplicate route")
	}
	r.routes[route] = h
	return nil
}

// Use appends middleware atomically, rejecting nil entries or frozen configuration.
func (r *Router) Use(m ...Middleware) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frozen {
		return errors.New("rpc: router frozen")
	}
	for _, v := range m {
		if v == nil {
			return errors.New("rpc: nil middleware")
		}
	}
	r.middleware = append(r.middleware, m...)
	return nil
}
func (r *Router) initialize() {
	r.mu.Lock()
	r.frozen = true
	routes := r.routes
	middleware := append([]Middleware(nil), r.middleware...)
	r.mu.Unlock()
	// Publish only a fully built chain. Panicking constructors leave it nil.
	defer func() {
		if recover() != nil {
			r.chain = nil
		}
	}()
	var h HandlerFunc = func(ctx context.Context, c *uipc.Conn, req Request) (uipc.Value, error) {
		if next := routes[req.Route]; next != nil {
			return next(ctx, c, req)
		}
		return nil, NewError(NotFound, "Operation not found")
	}
	for i := len(middleware) - 1; i >= 0; i-- {
		h = middleware[i](h)
		if h == nil {
			return
		}
	}
	r.chain = h
}
func invoke(h HandlerFunc, ctx context.Context, c *uipc.Conn, req Request) (value uipc.Value, err error) {
	defer func() {
		if recover() != nil {
			value = nil
			err = internalError()
		}
	}()
	if h == nil {
		return nil, internalError()
	}
	return h(ctx, c, req)
}

// ServeUIPC implements uipc.Handler. It freezes configuration on first entry,
// recovers user panics, and responds to every valid frame with an RPC envelope.
// Context cancellation is cooperative and uses the core server shutdown context.
func (r *Router) ServeUIPC(ctx context.Context, conn *uipc.Conn, request uipc.Message) (*uipc.Message, error) {
	r.once.Do(r.initialize)
	req, err := decodeRequest(request.Payload)
	var value uipc.Value
	var failure *RPCError
	if err != nil {
		failure = NewError(InvalidRequest, "Invalid RPC request")
	} else {
		value, err = invoke(r.chain, ctx, conn, req)
		if err != nil {
			failure = publicError(err)
		}
	}
	payload, err := encodeResponse(value, failure)
	if err != nil {
		payload, err = encodeResponse(nil, internalError())
	}
	if err != nil {
		return nil, err
	}
	response := request.Response(payload)
	return &response, nil
}
