package rpc

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	uipc "github.com/adalspace/uipc-go"
)

// Bound all in-memory transport operations, including failure paths.
func testPipe(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	a, b := net.Pipe()
	if err := a.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := b.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}
func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for synchronization")
	}
	var zero T
	return zero
}

func mustPacket(t *testing.T, v uipc.Value) []byte {
	t.Helper()
	b, e := uipc.MarshalPacket(v)
	if e != nil {
		t.Fatal(e)
	}
	return b
}
func envelope(t *testing.T, b []byte) uipc.Compound {
	t.Helper()
	v, e := uipc.UnmarshalPacket(b)
	if e != nil {
		t.Fatal(e)
	}
	return v.(uipc.Compound)
}
func TestFixtures(t *testing.T) {
	tests := []struct {
		name, wire string
		encode     func() ([]byte, error)
	}{
		{"request", "01330b7270635f76657273696f6e030108656e64706f696e7404072f6865616c7468066d6574686f64040367657404646174610100", func() ([]byte, error) { return encodeRequest(Request{Route{"/health", "get"}, nil}) }},
		{"success", "011e0b7270635f76657273696f6e030106737461747573030004646174610100", func() ([]byte, error) { return encodeResponse(nil, nil) }},
		{"failure", "01460b7270635f76657273696f6e0301067374617475730303056572726f72012704636f64650409464f5242494444454e076d657373616765040d4163636573732064656e696564", func() ([]byte, error) { return encodeResponse(nil, NewError(Forbidden, "Access denied")) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want, e := hex.DecodeString(tt.wire)
			if e != nil {
				t.Fatal(e)
			}
			got, e := tt.encode()
			if e != nil || !bytes.Equal(got, want) {
				t.Fatalf("got %x, err %v; want %x", got, e, want)
			}
			c := envelope(t, got)
			for i, j := 0, len(c)-1; i < j; i, j = i+1, j-1 {
				c[i], c[j] = c[j], c[i]
			}
			reordered := mustPacket(t, c)
			if tt.name == "request" {
				if _, e := decodeRequest(reordered); e != nil {
					t.Fatal(e)
				}
			} else {
				if _, _, e := decodeResponse(reordered); e != nil {
					t.Fatal(e)
				}
			}
		})
	}
}
func TestRoutes(t *testing.T) {
	for _, tt := range []struct {
		ep, m string
		valid bool
	}{{"/a", "a", true}, {"/a/b-0", "a-0", true}, {"/" + strings.Repeat("a", 127), strings.Repeat("b", 64), true}, {"/" + strings.Repeat("a", 128), "a", false}, {"/a", strings.Repeat("a", 65), false}, {"/A", "a", false}, {"/a/", "a", false}, {"//a", "a", false}, {"/a/../b", "a", false}, {"/a%2fb", "a", false}, {"/é", "a", false}, {"/a", "*", false}, {"/a", "", false}, {"a", "a", false}} {
		if got := validRoute(Route{tt.ep, tt.m}); got != tt.valid {
			t.Errorf("%q %q: %v", tt.ep, tt.m, got)
		}
	}
	r := NewRouter()
	h := func(context.Context, *uipc.Conn, Request) (uipc.Value, error) { return nil, nil }
	if r.Handle("/a", "a", nil) == nil {
		t.Fatal("nil")
	}
	if e := r.Handle("/a", "a", h); e != nil {
		t.Fatal(e)
	}
	if r.Handle("/a", "a", h) == nil {
		t.Fatal("duplicate")
	}
	if e := r.Handle("/a", "b", h); e != nil {
		t.Fatal(e)
	}
	dispatch(t, r, "/a", "a")
	if r.Handle("/b", "a", h) == nil || r.Use() == nil {
		t.Fatal("not frozen")
	}
}
func dispatch(t *testing.T, r *Router, ep, m string) (uipc.Value, *RPCError) {
	t.Helper()
	b, e := encodeRequest(Request{Route{ep, m}, nil})
	if e != nil {
		t.Fatal(e)
	}
	response, e := r.ServeUIPC(context.Background(), nil, uipc.NewRequest(b))
	if e != nil {
		t.Fatal(e)
	}
	v, re, e := decodeResponse(response.Payload)
	if e != nil {
		t.Fatal(e)
	}
	return v, re
}
func TestRequestRejection(t *testing.T) {
	good, _ := encodeRequest(Request{Route{"/a", "b"}, nil})
	base := envelope(t, good)
	for _, key := range []string{"rpc_version", "endpoint", "method", "data"} {
		t.Run(key, func(t *testing.T) {
			var missing uipc.Compound
			for _, f := range base {
				if f.Key != key {
					missing = append(missing, f)
				}
			}
			wrong := append(uipc.Compound(nil), base...)
			wrong.Set(key, uipc.Array{})
			for _, c := range []uipc.Compound{missing, wrong} {
				if _, e := decodeRequest(mustPacket(t, c)); e == nil {
					t.Fatal("accepted")
				}
			}
		})
	}
	badVersion := append(uipc.Compound(nil), base...)
	badVersion.Set("rpc_version", uipc.Integer(2))
	extra := append(append(uipc.Compound(nil), base...), uipc.Field{Key: "extra", Value: uipc.Integer(0)})
	duplicate := append([]byte(nil), good...)
	duplicate = append(duplicate, 4, 'd', 'a', 't', 'a', 1, 0)
	duplicate[1] += 7
	for _, b := range [][]byte{nil, {1, 2}, duplicate, mustPacket(t, badVersion), mustPacket(t, extra)} {
		if _, e := decodeRequest(b); e == nil {
			t.Fatal("accepted malformed")
		}
		r := NewRouter()
		resp, e := r.ServeUIPC(context.Background(), nil, uipc.NewRequest(b))
		if e != nil {
			t.Fatal(e)
		}
		_, re, e := decodeResponse(resp.Payload)
		if e != nil || re.Status != InvalidRequest {
			t.Fatalf("%v %v", re, e)
		}
	}
}
func TestResponseRejection(t *testing.T) {
	b, _ := encodeResponse(nil, nil)
	good := envelope(t, b)
	cases := []uipc.Compound{}
	for _, key := range []string{"rpc_version", "status", "data"} {
		c := append(uipc.Compound(nil), good...)
		if key == "data" {
			c.Set("error", uipc.Compound{})
		} else {
			c.Set(key, uipc.String("bad"))
		}
		cases = append(cases, c)
	}
	for _, status := range []int32{-1, 9} {
		c := append(uipc.Compound(nil), good...)
		c.Set("status", uipc.Integer(status))
		cases = append(cases, c)
	}
	c := append(uipc.Compound(nil), good...)
	c.Set("rpc_version", uipc.Integer(2))
	cases = append(cases, c)
	b, _ = encodeResponse(nil, NewError(Forbidden, "Denied"))
	bad := envelope(t, b)
	for _, ev := range []uipc.Value{uipc.String("bad"), uipc.Compound{{Key: "code", Value: uipc.String("NOT_FOUND")}, {Key: "message", Value: uipc.String("Denied")}}, uipc.Compound{{Key: "code", Value: uipc.String("FORBIDDEN")}, {Key: "message", Value: uipc.String("")}}, uipc.Compound{{Key: "code", Value: uipc.String("FORBIDDEN")}, {Key: "message", Value: uipc.String("\xff")}}} {
		c := append(uipc.Compound(nil), bad...)
		c.Set("error", ev)
		cases = append(cases, c)
	}
	cases = append(cases, append(good, uipc.Field{Key: "error", Value: uipc.Compound{}}))
	for i, c := range cases {
		if _, _, e := decodeResponse(mustPacket(t, c)); e == nil {
			t.Errorf("accepted %d", i)
		}
	}
}
func TestPublicErrors(t *testing.T) {
	var typedNil *RPCError
	for _, tt := range []struct {
		err     error
		status  Status
		message string
	}{
		{fmt.Errorf("private: %w", NewError(Forbidden, "Denied")), Forbidden, "Denied"},
		{errors.Join(NewError(Conflict, "Conflict"), context.DeadlineExceeded), Conflict, "Conflict"},
		{fmt.Errorf("private: %w", context.DeadlineExceeded), Timeout, "Request timed out"},
		{errors.New("credentials"), InternalError, "Internal server error"}, {typedNil, InternalError, "Internal server error"},
		{NewError(OK, "bad"), InternalError, "Internal server error"}, {&RPCError{Forbidden, "BAD", "secret"}, InternalError, "Internal server error"},
		{NewError(Forbidden, "\xff"), InternalError, "Internal server error"}, {NewError(Forbidden, strings.Repeat("a", 1025)), InternalError, "Internal server error"},
	} {
		got := publicError(tt.err)
		if got.Status != tt.status || got.Message != tt.message {
			t.Fatalf("%+v", got)
		}
	}
	for s := OK; s <= Conflict; s++ {
		if s.Code() == "" {
			t.Fatal(s)
		}
	}
	if Status(99).Code() != "" {
		t.Fatal("unknown")
	}
}
func TestMiddlewareAndResults(t *testing.T) {
	r := NewRouter()
	var order []int
	wrap := func(n int) Middleware {
		return func(next HandlerFunc) HandlerFunc {
			return func(ctx context.Context, c *uipc.Conn, q Request) (uipc.Value, error) {
				if q.Endpoint != "/a" || q.Method != "b" {
					t.Error(q)
				}
				order = append(order, n)
				v, e := next(ctx, c, q)
				order = append(order, -n)
				return v, e
			}
		}
	}
	if e := r.Use(wrap(1), wrap(2)); e != nil {
		t.Fatal(e)
	}
	_, re := dispatch(t, r, "/a", "b")
	if re.Status != NotFound || !reflect.DeepEqual(order, []int{1, 2, -2, -1}) {
		t.Fatalf("%v %v", order, re)
	}
	for _, mw := range []Middleware{func(HandlerFunc) HandlerFunc { return nil }, func(HandlerFunc) HandlerFunc { panic("secret") }, func(HandlerFunc) HandlerFunc {
		return func(context.Context, *uipc.Conn, Request) (uipc.Value, error) { panic("secret") }
	}, func(HandlerFunc) HandlerFunc {
		return func(context.Context, *uipc.Conn, Request) (uipc.Value, error) {
			return nil, NewError(Forbidden, "Denied")
		}
	}} {
		r := NewRouter()
		r.Use(mw)
		_, re := dispatch(t, r, "/a", "b")
		if re == nil || strings.Contains(re.Message, "secret") {
			t.Fatal(re)
		}
	}
	r = NewRouter()
	if r.Use(wrap(1), nil) == nil || len(r.middleware) != 0 {
		t.Fatal("non atomic Use")
	}
	for _, value := range []uipc.Value{nil, uipc.Integer(4), uipc.String("hi"), uipc.Array(nil), uipc.Compound(nil), uipc.String("\x00")} {
		r := NewRouter()
		r.Handle("/a", "b", func(context.Context, *uipc.Conn, Request) (uipc.Value, error) { return value, nil })
		v, re := dispatch(t, r, "/a", "b")
		if value == uipc.Value(uipc.String("\x00")) {
			if re == nil || re.Status != InternalError {
				t.Fatal(re)
			}
		} else if re != nil || v == nil {
			t.Fatalf("%v %v", v, re)
		}
	}
}
func pipeClient(t *testing.T, r *Router) *Client {
	t.Helper()
	a, b := testPipe(t)
	a.SetDeadline(time.Now().Add(5 * time.Second))
	b.SetDeadline(time.Now().Add(5 * time.Second))
	c := NewClient(uipc.NewConn(a))
	t.Cleanup(func() { c.Close(); b.Close() })
	go func() {
		defer b.Close()
		for {
			q, e := uipc.ReadMessage(b)
			if e != nil {
				return
			}
			resp, e := r.ServeUIPC(context.Background(), nil, q)
			if e != nil {
				return
			}
			if uipc.WriteMessage(b, *resp) != nil {
				return
			}
		}
	}()
	return c
}
func TestClientConcurrentAndRemoteError(t *testing.T) {
	r := NewRouter()
	r.Handle("/a", "ok", func(context.Context, *uipc.Conn, Request) (uipc.Value, error) { return uipc.Integer(42), nil })
	c := pipeClient(t, r)
	_, e := c.Call(context.Background(), "/a", "missing", nil)
	var re *RPCError
	if !errors.As(e, &re) || re.Status != NotFound {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, e := c.Call(context.Background(), "/a", "ok", nil)
			if e != nil || v != uipc.Integer(42) {
				t.Errorf("%v %v", v, e)
			}
		}()
	}
	wg.Wait()
	c.Close()
	c.Close()
	if _, e := c.Call(context.Background(), "/a", "ok", nil); !errors.Is(e, net.ErrClosed) {
		t.Fatal(e)
	}
}
func TestCanceledWaitDoesNotAffectActive(t *testing.T) {
	r := NewRouter()
	entered := make(chan struct{})
	release := make(chan struct{})
	r.Handle("/a", "b", func(context.Context, *uipc.Conn, Request) (uipc.Value, error) {
		close(entered)
		<-release
		return nil, nil
	})
	c := pipeClient(t, r)
	done := make(chan error, 1)
	go func() { _, e := c.Call(context.Background(), "/a", "b", nil); done <- e }()
	receive(t, entered)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e := c.Call(ctx, "/a", "b", nil); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	close(release)
	if e := receive(t, done); e != nil {
		t.Fatal(e)
	}
}
func TestActiveCancellation(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		t.Run(fmt.Sprint(deadline), func(t *testing.T) {
			a, b := testPipe(t)
			defer b.Close()
			c := NewClient(uipc.NewConn(a))
			defer c.Close()
			ctx, cancel := context.WithCancel(context.Background())
			if deadline {
				ctx, cancel = context.WithTimeout(context.Background(), 30*time.Millisecond)
			}
			defer cancel()
			read := make(chan struct{})
			go func() { uipc.ReadMessage(b); close(read) }()
			done := make(chan error, 1)
			go func() { _, e := c.Call(ctx, "/a", "b", nil); done <- e }()
			receive(t, read)
			if !deadline {
				cancel()
			}
			select {
			case e := <-done:
				if !errors.Is(e, context.Canceled) && !errors.Is(e, context.DeadlineExceeded) {
					t.Fatal(e)
				}
			case <-time.After(time.Second):
				t.Fatal("stuck")
			}
			if _, e := c.Call(context.Background(), "/a", "b", nil); !errors.Is(e, net.ErrClosed) {
				t.Fatal(e)
			}
		})
	}
}
func TestMalformedResponseRetires(t *testing.T) {
	for _, mismatch := range []bool{false, true} {
		a, b := testPipe(t)
		c := NewClient(uipc.NewConn(a))
		go func() {
			defer b.Close()
			q, e := uipc.ReadMessage(b)
			if e != nil {
				return
			}
			reply := q.Response([]byte{1, 0})
			if mismatch {
				reply.RequestID++
			}
			uipc.WriteMessage(b, reply)
		}()
		_, e := c.Call(context.Background(), "/a", "b", nil)
		var re *RPCError
		if e == nil || errors.As(e, &re) {
			t.Fatal(e)
		}
		if _, e := c.Call(context.Background(), "/a", "b", nil); !errors.Is(e, net.ErrClosed) {
			t.Fatal(e)
		}
		c.Close()
	}
}
func TestMetadataAndFreezeRace(t *testing.T) {
	r := NewRouter()
	b, _ := encodeRequest(Request{Route{"/a", "b"}, nil})
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				r.Handle("/a", fmt.Sprintf("m%d", i), func(context.Context, *uipc.Conn, Request) (uipc.Value, error) { return nil, nil })
			} else {
				q := uipc.Message{Version: uint8(i % 2), Type: uipc.Request, RequestID: uint32(i), Payload: b}
				resp, e := r.ServeUIPC(context.Background(), nil, q)
				if e != nil || resp.Version != q.Version || resp.RequestID != q.RequestID || resp.Type != uipc.Response {
					t.Errorf("%+v %v", resp, e)
				}
			}
		}(i)
	}
	wg.Wait()
	for _, version := range []uint8{0, 1} {
		q := uipc.Message{Version: version, Type: uipc.Request, RequestID: 0x12345678, Payload: b}
		resp, _ := r.ServeUIPC(context.Background(), nil, q)
		wire, e := resp.MarshalBinary()
		if e != nil || wire[4] != version || wire[5] != 2 || !bytes.Equal(wire[6:10], []byte{0x12, 0x34, 0x56, 0x78}) {
			t.Fatalf("%x %v", wire, e)
		}
	}
}
func TestNilClient(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	NewClient(nil)
}
func FuzzRequest(f *testing.F) {
	b, _ := encodeRequest(Request{Route{"/a", "b"}, nil})
	f.Add(b)
	f.Fuzz(func(t *testing.T, b []byte) { decodeRequest(b) })
}
func FuzzResponse(f *testing.F) {
	b, _ := encodeResponse(nil, nil)
	f.Add(b)
	f.Fuzz(func(t *testing.T, b []byte) { decodeResponse(b) })
}

func TestUnixServer(t *testing.T) {
	dir, err := os.MkdirTemp("", "rpc-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	s, err := uipc.Listen(filepath.Join(dir, "rpc.sock"))
	if err != nil {
		t.Fatal(err)
	}
	r := NewRouter()
	r.Handle("/health", "get", func(context.Context, *uipc.Conn, Request) (uipc.Value, error) { return uipc.String("running"), nil })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx, r.ServeUIPC) }()
	defer func() { s.Close(); receive(t, done) }()
	c, err := DialContext(ctx, s.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	v, err := c.Call(ctx, "/health", "get", nil)
	if err != nil || v != uipc.String("running") {
		t.Fatalf("%v %v", v, err)
	}
}
func TestQueuedCancellationAndDeadlineIsolation(t *testing.T) {
	a, b := testPipe(t)
	defer b.Close()
	c := NewClient(uipc.NewConn(a))
	defer c.Close()
	firstRead := make(chan struct{})
	release := make(chan struct{})
	serverDone := make(chan error, 1)
	go func() {
		q, e := uipc.ReadMessage(b)
		if e != nil {
			serverDone <- e
			return
		}
		close(firstRead)
		<-release
		payload, _ := encodeResponse(uipc.Integer(1), nil)
		if e = uipc.WriteMessage(b, q.Response(payload)); e != nil {
			serverDone <- e
			return
		}
		q, e = uipc.ReadMessage(b)
		if e == nil {
			req, decodeErr := decodeRequest(q.Payload)
			if decodeErr != nil || req.Method != "next" {
				serverDone <- fmt.Errorf("unexpected queued request: %+v, %v", req, decodeErr)
				return
			}
			e = uipc.WriteMessage(b, q.Response(payload))
		}
		serverDone <- e
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, e := c.Call(ctx, "/a", "first", nil); done <- e }()
	receive(t, firstRead)
	waitBase, stop := context.WithCancel(context.Background())
	waitCtx := &observedContext{Context: waitBase, observed: make(chan struct{})}
	queued := make(chan error, 1)
	go func() { _, e := c.Call(waitCtx, "/a", "canceled", nil); queued <- e }()
	receive(t, waitCtx.observed)
	stop()
	if e := receive(t, queued); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	close(release)
	if e := receive(t, done); e != nil {
		t.Fatal(e)
	}
	// Cancellation of a completed call must never close the next exchange.
	cancel()
	nextCtx, nextCancel := context.WithTimeout(context.Background(), time.Second)
	defer nextCancel()
	if _, e := c.Call(nextCtx, "/a", "next", nil); e != nil {
		t.Fatal(e)
	}
	if e := receive(t, serverDone); e != nil {
		t.Fatal(e)
	}
}

type deadlineConn struct {
	net.Conn
	failAt int
	calls  int
}

func (c *deadlineConn) SetDeadline(t time.Time) error {
	c.calls++
	if c.calls == c.failAt {
		return errors.New("deadline failure")
	}
	return c.Conn.SetDeadline(t)
}
func TestDeadlineFailureRetires(t *testing.T) {
	for _, at := range []int{1, 2} {
		a, b := testPipe(t)
		wrapped := &deadlineConn{Conn: a, failAt: at}
		c := NewClient(uipc.NewConn(wrapped))
		go func() {
			defer b.Close()
			q, e := uipc.ReadMessage(b)
			if e != nil {
				return
			}
			p, _ := encodeResponse(nil, nil)
			uipc.WriteMessage(b, q.Response(p))
		}()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, e := c.Call(ctx, "/a", "b", nil)
		cancel()
		if e == nil {
			t.Fatal("deadline error lost")
		}
		if _, e = c.Call(context.Background(), "/a", "b", nil); !errors.Is(e, net.ErrClosed) {
			t.Fatal(e)
		}
		c.Close()
	}
}
func TestConcurrentClose(t *testing.T) {
	a, b := testPipe(t)
	defer b.Close()
	c := NewClient(uipc.NewConn(a))
	done := make(chan error, 1)
	go func() { _, e := c.Call(context.Background(), "/a", "b", nil); done <- e }()
	if _, e := uipc.ReadMessage(b); e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); c.Close() }()
	}
	wg.Wait()
	select {
	case e := <-done:
		if e == nil {
			t.Fatal("unexpected success")
		}
	case <-time.After(time.Second):
		t.Fatal("close stuck")
	}
}
func TestCompletionCancellationRace(t *testing.T) {
	for i := 0; i < 40; i++ {
		a, b := testPipe(t)
		c := NewClient(uipc.NewConn(a))
		ctx, cancel := context.WithCancel(context.Background())
		serverDone := make(chan struct{})
		go func() {
			defer close(serverDone)
			defer b.Close()
			q, e := uipc.ReadMessage(b)
			if e != nil {
				return
			}
			p, _ := encodeResponse(nil, nil)
			go cancel()
			uipc.WriteMessage(b, q.Response(p))
		}()
		_, e := c.Call(ctx, "/a", "b", nil)
		if e != nil && !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
		cancel()
		c.Close()
		receive(t, serverDone)
	}
}
func TestInvalidInputNeverWrites(t *testing.T) {
	a, b := testPipe(t)
	defer b.Close()
	c := NewClient(uipc.NewConn(a))
	defer c.Close()
	for _, tt := range []struct {
		ep   string
		data uipc.Compound
	}{{"/BAD", nil}, {"/a", uipc.Compound{{Key: "bad", Value: nil}}}} {
		if _, e := c.Call(context.Background(), tt.ep, "b", tt.data); e == nil {
			t.Fatal("accepted")
		}
	}
	if c.closed.Load() {
		t.Fatal("local input retired connection")
	}
}

func TestAuthorizationAndHandlerFailure(t *testing.T) {
	r := NewRouter()
	called := false
	r.Handle("/a", "b", func(context.Context, *uipc.Conn, Request) (uipc.Value, error) { called = true; return nil, nil })
	r.Use(func(HandlerFunc) HandlerFunc {
		return func(context.Context, *uipc.Conn, Request) (uipc.Value, error) {
			return nil, NewError(Forbidden, "Denied")
		}
	})
	if _, re := dispatch(t, r, "/a", "b"); re.Status != Forbidden || called {
		t.Fatal("authorization bypass")
	}
	for _, panicHandler := range []bool{false, true} {
		r := NewRouter()
		r.Handle("/a", "b", func(context.Context, *uipc.Conn, Request) (uipc.Value, error) {
			if panicHandler {
				panic("private stack")
			}
			return uipc.String("private result"), fmt.Errorf("private wrapper: %w", NewError(Forbidden, "Denied"))
		})
		value, re := dispatch(t, r, "/a", "b")
		if value != nil || re == nil || strings.Contains(re.Error(), "private") {
			t.Fatalf("%v %v", value, re)
		}
	}
}

// Signal when Call evaluates the gate wait's Done channel.
type observedContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *observedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func TestBoundedFallback(t *testing.T) {
	cycle := uipc.Array{nil}
	cycle[0] = cycle
	for _, v := range []uipc.Value{cycle, (*uipc.Integer)(nil), uipc.Compound{{Key: "duplicate", Value: uipc.Integer(1)}, {Key: "duplicate", Value: uipc.Integer(2)}}} {
		r := NewRouter()
		r.Handle("/a", "b", func(context.Context, *uipc.Conn, Request) (uipc.Value, error) { return v, nil })
		b, _ := encodeRequest(Request{Route{"/a", "b"}, nil})
		response, e := r.ServeUIPC(context.Background(), nil, uipc.NewRequest(b))
		if e != nil || len(response.Payload) > 128 {
			t.Fatalf("unbounded fallback: %v", e)
		}
		_, re, e := decodeResponse(response.Payload)
		if e != nil || re == nil || re.Status != InternalError {
			t.Fatalf("%v %v", re, e)
		}
	}
}
func TestResponseMissingDuplicateAndErrorFields(t *testing.T) {
	b, _ := encodeResponse(nil, NewError(Forbidden, "Denied"))
	base := envelope(t, b)
	for _, key := range []string{"rpc_version", "status", "error"} {
		var c uipc.Compound
		for _, f := range base {
			if f.Key != key {
				c = append(c, f)
			}
		}
		if _, _, e := decodeResponse(mustPacket(t, c)); e == nil {
			t.Fatal("accepted missing", key)
		}
	}
	for _, ec := range []uipc.Compound{{{Key: "code", Value: uipc.String("FORBIDDEN")}}, {{Key: "code", Value: uipc.String("FORBIDDEN")}, {Key: "message", Value: uipc.String("Denied")}, {Key: "extra", Value: uipc.Integer(0)}}, {{Key: "code", Value: uipc.Integer(3)}, {Key: "message", Value: uipc.String("Denied")}}} {
		c := append(uipc.Compound(nil), base...)
		c.Set("error", ec)
		if _, _, e := decodeResponse(mustPacket(t, c)); e == nil {
			t.Fatal("accepted error fields")
		}
	}
	duplicate := append(append([]byte(nil), b...), 6, 's', 't', 'a', 't', 'u', 's', 3, 3)
	duplicate[1] += 9
	if _, _, e := decodeResponse(duplicate); e == nil {
		t.Fatal("accepted duplicate response key")
	}
	for _, v := range []uipc.Value{uipc.Integer(-1), uipc.String("abc"), uipc.Array{uipc.Integer(1)}, uipc.Compound{{Key: "k", Value: uipc.String("v")}}} {
		b, e := encodeResponse(v, nil)
		if e != nil {
			t.Fatal(e)
		}
		got, re, e := decodeResponse(b)
		if e != nil || re != nil || !reflect.DeepEqual(got, v) {
			t.Fatalf("%v %v %v", got, re, e)
		}
	}
}

type cancelOnDeadlineConn struct {
	net.Conn
	cancel context.CancelFunc
	writes int
}

func (c *cancelOnDeadlineConn) SetDeadline(deadline time.Time) error {
	if !deadline.IsZero() {
		c.cancel()
	}
	return c.Conn.SetDeadline(deadline)
}
func (c *cancelOnDeadlineConn) Write(b []byte) (int, error) { c.writes++; return c.Conn.Write(b) }
func TestCancellationBeforeIOKeepsConnection(t *testing.T) {
	a, b := testPipe(t)
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	wrapped := &cancelOnDeadlineConn{Conn: a, cancel: cancel}
	c := NewClient(uipc.NewConn(wrapped))
	defer c.Close()
	if _, e := c.Call(ctx, "/a", "b", nil); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if c.closed.Load() || wrapped.writes != 0 {
		t.Fatal("canceled before I/O poisoned connection")
	}
}

// Model the brief interval where a deadline has passed but context cancellation
// has not yet been published, while the transport has already timed out.
type unpublishedDeadline struct {
	context.Context
	deadline time.Time
}

func (c unpublishedDeadline) Deadline() (time.Time, bool) { return c.deadline, true }
func TestTransportDeadlineNormalization(t *testing.T) {
	a, b := testPipe(t)
	defer b.Close()
	c := NewClient(uipc.NewConn(a))
	defer c.Close()
	ctx := unpublishedDeadline{context.Background(), time.Now().Add(-time.Second)}
	if _, err := c.Call(ctx, "/a", "b", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
func TestBrokenFrameRetires(t *testing.T) {
	for _, kind := range []string{"length", "truncated", "type", "version"} {
		t.Run(kind, func(t *testing.T) {
			a, b := testPipe(t)
			c := NewClient(uipc.NewConn(a))
			defer c.Close()
			go func() {
				defer b.Close()
				q, e := uipc.ReadMessage(b)
				if e != nil {
					return
				}
				switch kind {
				case "length":
					b.Write([]byte{0, 0, 0, 5})
				case "truncated":
					b.Write([]byte{0, 0, 0, 8, 1})
				case "type":
					q.Type = uipc.Event
					uipc.WriteMessage(b, q)
				case "version":
					q.Version = 0
					q.Type = uipc.Response
					uipc.WriteMessage(b, q)
				}
			}()
			_, err := c.Call(context.Background(), "/a", "b", nil)
			var remote *RPCError
			if err == nil || errors.As(err, &remote) {
				t.Fatal(err)
			}
			if _, err = c.Call(context.Background(), "/a", "b", nil); !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
		})
	}
}
