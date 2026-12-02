package uipc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"
)

func socketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "uipc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	// Probe the standard library separately so sandbox restrictions cannot be
	// mistaken for a regression in UIPC's Listen implementation.
	probe, err := net.Listen("unix", filepath.Join(dir, "probe"))
	if err != nil {
		if runtime.GOOS == "windows" || errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
			t.Skipf("Unix sockets unavailable in this environment: %v", err)
		}
		t.Fatal(err)
	}
	probe.Close()
	return filepath.Join(dir, "socket")
}

func echoHandler(_ context.Context, _ *Conn, request Message) (*Message, error) {
	response := request.Response(request.Payload)
	return &response, nil
}

func startServer(t *testing.T, handler Handler) (*Server, string) {
	t.Helper()
	path := socketPath(t)
	s, err := Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx, handler) }()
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
	return s, path
}

func dialTest(t *testing.T, path string) *Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := DialContext(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestServerConcurrentPersistentClients(t *testing.T) {
	_, path := startServer(t, echoHandler)
	const clients = 16
	errors := make(chan error, clients)
	for client := 0; client < clients; client++ {
		go func(id int) {
			c, err := Dial(path)
			if err != nil {
				errors <- err
				return
			}
			defer c.Close()
			c.SetDeadline(time.Now().Add(10 * time.Second))
			for i := 0; i < 10; i++ {
				payload := []byte(fmt.Sprintf("client %d request %d", id, i))
				response, err := c.RoundTrip(NewRequest(payload))
				if err != nil {
					errors <- err
					return
				}
				if !bytes.Equal(response.Payload, payload) {
					errors <- fmt.Errorf("wrong echo: %q", response.Payload)
					return
				}
			}
			errors <- nil
		}(client)
	}
	for i := 0; i < clients; i++ {
		if err := <-errors; err != nil {
			t.Error(err)
		}
	}
}

func TestConcurrentRoundTrips(t *testing.T) {
	_, path := startServer(t, echoHandler)
	c := dialTest(t, path)
	const count = 32
	errors := make(chan error, count)
	for i := 0; i < count; i++ {
		go func(i int) {
			payload := []byte(fmt.Sprintf("request %d", i))
			response, err := c.RoundTrip(NewRequest(payload))
			if err == nil && !bytes.Equal(response.Payload, payload) {
				err = fmt.Errorf("wrong response")
			}
			errors <- err
		}(i)
	}
	for i := 0; i < count; i++ {
		if err := <-errors; err != nil {
			t.Error(err)
		}
	}
}

func TestServerLifecycle(t *testing.T) {
	path := socketPath(t)
	for i := 0; i < 3; i++ {
		s, err := Listen(path)
		if err != nil {
			t.Fatal(err)
		}
		if s.Addr().String() != path {
			t.Fatalf("address: %v", s.Addr())
		}
		if other, err := Listen(path); err == nil {
			other.Close()
			t.Fatal("replaced active listener")
		}
		c := dialTest(t, path)
		accepted, err := s.Accept()
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS == "linux" {
			pid, err := accepted.PeerPID()
			if err != nil || pid != os.Getpid() {
				t.Fatalf("peer PID %d: %v", pid, err)
			}
		}
		accepted.Close()
		c.Close()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("socket remains: %v", err)
		}
		if _, err := s.Accept(); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("accept after close: %v", err)
		}
		if err := s.Serve(context.Background(), echoHandler); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("serve after close: %v", err)
		}
	}
	if _, err := Dial(path); err == nil {
		t.Fatal("connected without listener")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := DialContext(ctx, path); err == nil {
		t.Fatal("canceled dial succeeded")
	}
	filePath := filepath.Join(filepath.Dir(path), "regular-file")
	if err := os.WriteFile(filePath, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if s, err := Listen(filePath); err == nil {
		s.Close()
		t.Fatal("replaced regular file")
	}
	if data, _ := os.ReadFile(filePath); string(data) != "keep" {
		t.Fatal("regular file changed")
	}
}

func TestServerCancellation(t *testing.T) {
	path := socketPath(t)
	s, err := Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- s.Serve(ctx, func(ctx context.Context, _ *Conn, _ Message) (*Message, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		})
	}()
	idle := dialTest(t, path) // shutdown must also unblock clients with no frame
	client := dialTest(t, path)
	if err := client.WriteMessage(NewRequest(nil)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	if err := s.Serve(ctx, echoHandler); !errors.Is(err, ErrServerServing) {
		t.Fatalf("second Serve: %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation did not stop server")
	}
	if _, err := idle.ReadMessage(); err == nil {
		t.Fatal("idle connection left open")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("socket remains: %v", err)
	}
}

func TestServerRejectsBadClients(t *testing.T) {
	_, path := startServer(t, echoHandler)
	for _, data := range [][]byte{{0, 0, 0, 5}, {0, 0, 0, 6, 1, 2, 0, 0, 0, 1}, {0, 0, 0, 6, 2, 1, 0, 0, 0, 1}} {
		c := dialTest(t, path)
		if _, err := c.Write(data); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ReadMessage(); err == nil {
			t.Fatal("bad client received response")
		}
		c.Close()
	}
	c := dialTest(t, path)
	if _, err := c.RoundTrip(NewRequest([]byte("still serving"))); err != nil {
		t.Fatal(err)
	}
}

func TestRoundTripMismatchAndDeadline(t *testing.T) {
	for _, change := range []func(*Message){
		func(m *Message) { m.RequestID++ }, func(m *Message) { m.Type = Event }, func(m *Message) { m.Version = 0 },
	} {
		left, right := net.Pipe()
		c := NewConn(left)
		c.SetDeadline(time.Now().Add(5 * time.Second))
		go func() {
			defer right.Close()
			request, err := ReadMessage(right)
			if err != nil {
				return
			}
			response := request.Response(nil)
			change(&response)
			WriteMessage(right, response)
		}()
		if _, err := c.RoundTrip(NewRequest(nil)); !errors.Is(err, ErrUnexpectedResponse) {
			t.Fatalf("mismatch: %v", err)
		}
		c.Close()
	}
	left, right := net.Pipe()
	defer right.Close()
	c := NewConn(left)
	defer c.Close()
	c.SetDeadline(time.Now().Add(20 * time.Millisecond))
	if _, err := c.RoundTrip(NewRequest(nil)); err == nil {
		t.Fatal("deadline ignored")
	}
	if _, err := c.PeerPID(); !errors.Is(err, ErrPeerPIDUnsupported) {
		t.Fatalf("pipe PID: %v", err)
	}
}

type chunkConn struct{ net.Conn }

func (c chunkConn) Write(p []byte) (int, error) {
	if len(p) > 7 {
		p = p[:7]
	}
	return c.Conn.Write(p)
}

func TestConcurrentFramedWrites(t *testing.T) {
	left, right := net.Pipe()
	defer right.Close()
	c := NewConn(chunkConn{left})
	defer c.Close()
	c.SetDeadline(time.Now().Add(10 * time.Second))
	right.SetDeadline(time.Now().Add(10 * time.Second))
	const count = 32
	done := make(chan error, count)
	var workers sync.WaitGroup
	for i := 0; i < count; i++ {
		workers.Add(1)
		go func(id int) {
			defer workers.Done()
			done <- c.WriteMessage(Message{Version: 1, Type: Event, RequestID: uint32(id), Payload: bytes.Repeat([]byte{byte(id)}, 1024)})
		}(i)
	}
	seen := make(map[uint32]bool)
	for i := 0; i < count; i++ {
		m, err := ReadMessage(right)
		if err != nil {
			t.Fatal(err)
		}
		if seen[m.RequestID] || !bytes.Equal(m.Payload, bytes.Repeat([]byte{byte(m.RequestID)}, 1024)) {
			t.Fatal("interleaved frames")
		}
		seen[m.RequestID] = true
	}
	workers.Wait()
	for i := 0; i < count; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

// This test also runs in a child test process for TestSeparateProcesses.
func TestProcessPeer(t *testing.T) {
	path := os.Getenv("UIPC_TEST_SOCKET")
	if path == "" {
		return
	}
	c := dialTest(t, path)
	for _, payload := range [][]byte{nil, {'a', 0, 255, 'b'}, bytes.Repeat([]byte("large payload"), 160000)} {
		response, err := c.RoundTrip(NewRequest(payload))
		if err != nil || !bytes.Equal(response.Payload, payload) {
			t.Fatalf("process exchange: %v", err)
		}
	}
}

func TestSeparateProcesses(t *testing.T) {
	pids := make(chan int, 3)
	_, path := startServer(t, func(ctx context.Context, c *Conn, request Message) (*Message, error) {
		if runtime.GOOS == "linux" {
			pid, err := c.PeerPID()
			if err != nil {
				return nil, err
			}
			pids <- pid
		}
		return echoHandler(ctx, c, request)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProcessPeer$", "-test.timeout=10s")
	cmd.Env = append(os.Environ(), "UIPC_TEST_SOCKET="+path)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child process: %v\n%s", err, output)
	}
	if runtime.GOOS == "linux" {
		for i := 0; i < 3; i++ {
			select {
			case pid := <-pids:
				if pid != cmd.Process.Pid {
					t.Fatalf("peer PID %d, want %d", pid, cmd.Process.Pid)
				}
			default:
				t.Fatal("missing child request")
			}
		}
	}
}

func TestClosedPeer(t *testing.T) {
	left, right := net.Pipe()
	c := NewConn(left)
	defer c.Close()
	right.Close()
	if _, err := c.ReadMessage(); !errors.Is(err, io.EOF) {
		t.Fatalf("read closed peer: %v", err)
	}
	if err := c.WriteMessage(NewRequest(nil)); err == nil {
		t.Fatal("write closed peer succeeded")
	}
}
