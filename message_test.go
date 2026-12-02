package uipc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/iotest"
)

var goldenFrame = []byte{0, 0, 0, 9, 1, 2, 0, 0, 0, 42, 'a', 0, 'b'}

func TestMessageWire(t *testing.T) {
	want := Message{Version: 1, Type: Response, RequestID: 42, Payload: []byte{'a', 0, 'b'}}
	encoded, err := want.MarshalBinary()
	if err != nil || !bytes.Equal(encoded, goldenFrame) {
		t.Fatalf("encoded %x, error %v", encoded, err)
	}
	readers := []io.Reader{bytes.NewReader(goldenFrame), iotest.OneByteReader(bytes.NewReader(goldenFrame))}
	for _, reader := range readers {
		got, err := ReadMessage(reader)
		if err != nil || got.Version != want.Version || got.Type != want.Type || got.RequestID != want.RequestID || !bytes.Equal(got.Payload, want.Payload) {
			t.Fatalf("decoded %+v, error %v", got, err)
		}
	}
	var got Message
	input := bytes.Clone(goldenFrame)
	if err := got.UnmarshalBinary(input); err != nil {
		t.Fatal(err)
	}
	input[10] = 'x'
	if got.Payload[0] != 'a' {
		t.Fatal("payload aliases input")
	}
	var output shortWriter
	if err := WriteMessage(&output, want); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(output.Bytes(), goldenFrame) {
		t.Fatalf("short writes: %x", output.Bytes())
	}
	if err := WriteMessage(zeroWriter{}, want); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("zero writer: %v", err)
	}
}

type shortWriter struct{ bytes.Buffer }

func (w *shortWriter) Write(p []byte) (int, error) { return w.Buffer.Write(p[:1]) }

type zeroWriter struct{}

func (zeroWriter) Write([]byte) (int, error) { return 0, nil }

func TestMessageTruncation(t *testing.T) {
	for n := 0; n < len(goldenFrame); n++ {
		_, err := ReadMessage(bytes.NewReader(goldenFrame[:n]))
		want := io.ErrUnexpectedEOF
		if n == 0 {
			want = io.EOF
		}
		if !errors.Is(err, want) {
			t.Errorf("length %d: got %v, want %v", n, err, want)
		}
		var m Message
		if err := m.UnmarshalBinary(goldenFrame[:n]); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("unmarshal length %d: %v", n, err)
		}
	}
}

func TestMessageValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func([]byte)
		want   error
	}{
		{"short body", func(b []byte) { binary.BigEndian.PutUint32(b, 5) }, ErrInvalidMessage},
		{"large body", func(b []byte) { binary.BigEndian.PutUint32(b, MaxMessageSize+1) }, ErrMessageTooLarge},
		{"version", func(b []byte) { b[4] = 2 }, ErrUnsupportedVersion},
		{"type", func(b []byte) { b[5] = 0 }, ErrInvalidMessage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.Clone(goldenFrame)
			tc.mutate(data)
			_, err := ReadMessage(bytes.NewReader(data))
			if !errors.Is(err, tc.want) {
				t.Fatalf("read: %v", err)
			}
			m := NewRequest([]byte("unchanged"))
			if err := m.UnmarshalBinary(data); !errors.Is(err, tc.want) {
				t.Fatalf("unmarshal: %v", err)
			}
			if string(m.Payload) != "unchanged" {
				t.Fatal("failed decode changed receiver")
			}
		})
	}
	var m Message
	if err := m.UnmarshalBinary(append(bytes.Clone(goldenFrame), 0)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("trailing: %v", err)
	}
	for _, m := range []Message{{Version: 2, Type: Request}, {Version: 1, Type: 0}, {Version: 1, Type: Request, Payload: make([]byte, MaxMessageSize-messageHeaderSize+1)}} {
		if _, err := m.MarshalBinary(); err == nil {
			t.Fatalf("accepted invalid message %+v", m.Type)
		}
	}
}

func TestMessageBoundaries(t *testing.T) {
	for _, size := range []int{0, 1, MaxMessageSize - messageHeaderSize} {
		m := Message{Version: 0, Type: Event, Payload: bytes.Repeat([]byte{0xff}, size)}
		var stream bytes.Buffer
		if err := WriteMessage(&stream, m); err != nil {
			t.Fatal(err)
		}
		if err := WriteMessage(&stream, NewRequest(nil)); err != nil {
			t.Fatal(err)
		}
		got, err := ReadMessage(&stream)
		if err != nil || got.Type != Event || got.Version != 0 || !bytes.Equal(got.Payload, m.Payload) {
			t.Fatalf("size %d: %v", size, err)
		}
		got, err = ReadMessage(&stream)
		if err != nil || got.Type != Request || len(got.Payload) != 0 {
			t.Fatalf("second frame: %+v, %v", got, err)
		}
	}
}

func TestRequestOwnershipAndIDs(t *testing.T) {
	data := []byte{0, 255, 1}
	request := NewRequest(data)
	response := request.Response(data)
	data[0] = 99
	if request.Payload[0] != 0 || response.Payload[0] != 0 || response.Type != Response || response.Version != request.Version || response.RequestID != request.RequestID {
		t.Fatal("request or response ownership/metadata")
	}
	const count = 1000
	ids := make(chan uint32, count)
	var workers sync.WaitGroup
	for i := 0; i < count; i++ {
		workers.Add(1)
		go func() { defer workers.Done(); ids <- NewRequest(nil).RequestID }()
	}
	workers.Wait()
	close(ids)
	seen := make(map[uint32]bool)
	for id := range ids {
		if id == 0 || seen[id] {
			t.Fatalf("duplicate or zero ID: %d", id)
		}
		seen[id] = true
	}
}

func FuzzMessage(f *testing.F) {
	f.Add(goldenFrame)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var m Message
		if err := m.UnmarshalBinary(data); err != nil {
			return
		}
		encoded, err := m.MarshalBinary()
		if err != nil || !bytes.Equal(encoded, data) {
			t.Fatalf("roundtrip: %x, %v", encoded, err)
		}
	})
}
