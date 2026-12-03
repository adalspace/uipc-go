package uipc

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func interopSample() Value {
	return Compound{
		{Key: "values", Value: Array{Integer(-1), Integer(-2147483648), String(""), String("hello"), Array{}}},
		{Key: "empty", Value: Compound{}},
	}
}

func TestCInterop(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the reference C library uses Linux SO_PEERCRED")
	}
	for _, path := range []string{"uipc/include", "uipc/src/uipc.c", "uipc/src/upack.c"} {
		if _, err := os.Stat(path); os.IsNotExist(err) {
			t.Skipf("external C reference file absent: %s", path)
		} else if err != nil {
			t.Fatal(err)
		}
	}
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("optional C compatibility tests require cc")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	helper := filepath.Join(t.TempDir(), "interop")
	compile := exec.CommandContext(ctx, cc, "-std=gnu11", "-Iuipc/include", "testdata/interop.c", "uipc/src/uipc.c", "uipc/src/upack.c", "-o", helper)
	if output, err := compile.CombinedOutput(); err != nil {
		t.Fatalf("compile reference test peer: %v\n%s", err, output)
	}
	t.Run("packets", func(t *testing.T) {
		data, err := exec.CommandContext(ctx, helper, "emit").Output()
		if err != nil {
			t.Fatal(err)
		}
		root, err := UnmarshalPacket(data)
		if err != nil || !reflect.DeepEqual(root, interopSample()) {
			t.Fatalf("C to Go: %#v, %v", root, err)
		}
		roots := []Value{interopSample()}
		for _, size := range []int{127, 128, 16383, 16384} {
			roots = append(roots, Compound{{Key: "sized", Value: Array{String(strings.Repeat("x", size)), Integer(16384)}}})
		}
		for _, root := range roots {
			data, err = MarshalPacket(root)
			if err != nil {
				t.Fatal(err)
			}
			peer := exec.CommandContext(ctx, helper, "roundtrip")
			peer.Stdin = bytes.NewReader(data)
			encoded, err := peer.Output()
			if err != nil || !bytes.Equal(encoded, data) {
				t.Fatalf("Go to C packet length %d: %v", len(data), err)
			}
		}
	})
	t.Run("C_client_Go_server", func(t *testing.T) {
		_, path := startServer(t, func(_ context.Context, _ *Conn, request Message) (*Message, error) {
			root, err := request.Packet()
			if err != nil {
				return nil, err
			}
			if !reflect.DeepEqual(root, interopSample()) {
				return nil, fmt.Errorf("wrong C packet")
			}
			data, err := MarshalPacket(root)
			if err != nil {
				return nil, err
			}
			response := request.Response(data)
			return &response, nil
		})
		if output, err := exec.CommandContext(ctx, helper, "client", path).CombinedOutput(); err != nil {
			t.Fatalf("C client: %v\n%s", err, output)
		}
	})
	t.Run("Go_client_C_server", func(t *testing.T) {
		path := socketPath(t)
		peerCtx, stopPeer := context.WithTimeout(ctx, 10*time.Second)
		defer stopPeer()
		peer := exec.CommandContext(peerCtx, helper, "server", path)
		stdout, err := peer.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		var stderr bytes.Buffer
		peer.Stderr = &stderr
		if err := peer.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() { stopPeer(); peer.Wait() }()
		ready, err := bufio.NewReader(stdout).ReadString('\n')
		if err != nil || ready != "ready\n" {
			t.Fatalf("C server not ready: %q, %v", ready, err)
		}
		client := dialTest(t, path)
		data, err := MarshalPacket(interopSample())
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.RoundTrip(NewRequest(data))
		if err != nil || !bytes.Equal(response.Payload, data) {
			t.Fatalf("C response: %x, %v", response.Payload, err)
		}
		if err := peer.Wait(); err != nil {
			t.Fatalf("C server: %v\n%s", err, stderr.Bytes())
		}
	})
}

// A separate process also checks framing through pipes, independently of the
// optional socket tests. Nothing is linked into or bound to C.
func TestProcessStreamPeer(t *testing.T) {
	if os.Getenv("UIPC_TEST_STREAM_PEER") != "1" {
		return
	}
	for {
		request, err := ReadMessage(os.Stdin)
		if err == io.EOF {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteMessage(os.Stdout, request.Response(request.Payload)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSeparateProcessStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	peer := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProcessStreamPeer$", "-test.timeout=10s")
	peer.Env = append(os.Environ(), "UIPC_TEST_STREAM_PEER=1")
	input, err := peer.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := peer.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	peer.Stderr = &stderr
	if err := peer.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); peer.Wait() }()
	for _, payload := range [][]byte{nil, {'a', 0, 255, 'b'}, bytes.Repeat([]byte("large payload"), 160000)} {
		request := NewRequest(payload)
		// Pipe capacity is limited, so write and read simultaneously.
		written := make(chan error, 1)
		go func() { written <- WriteMessage(input, request) }()
		response, err := ReadMessage(output)
		if err != nil {
			t.Fatal(err)
		}
		if err := <-written; err != nil {
			t.Fatal(err)
		}
		if response.Type != Response || response.RequestID != request.RequestID || !bytes.Equal(response.Payload, payload) {
			t.Fatal("incorrect process response")
		}
	}
	input.Close()
	// Drain the testing harness's final PASS line before waiting for exit.
	io.Copy(io.Discard, output)
	if err := peer.Wait(); err != nil {
		t.Fatalf("stream peer: %v\n%s", err, stderr.Bytes())
	}
}
