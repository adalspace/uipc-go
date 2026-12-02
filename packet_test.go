package uipc

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestPacketGolden(t *testing.T) {
	for _, tc := range []struct {
		value Value
		bytes []byte
	}{
		{Integer(0), []byte{3, 0}}, {Integer(127), []byte{3, 127}},
		{Integer(128), []byte{3, 128, 1}}, {Integer(16383), []byte{3, 255, 127}},
		{Integer(16384), []byte{3, 128, 128, 1}},
		{Integer(math.MaxInt32), []byte{3, 255, 255, 255, 255, 7}},
		{Integer(math.MinInt32), []byte{3, 128, 128, 128, 128, 8}},
		{Integer(-1), []byte{3, 255, 255, 255, 255, 15}},
		{String(""), []byte{4, 0}}, {String("hi"), []byte{4, 2, 'h', 'i'}},
		{Array{}, []byte{2, 0}}, {Compound{}, []byte{1, 0}},
		{Compound{{Key: "k", Value: String("hi")}}, []byte{1, 6, 1, 'k', 4, 2, 'h', 'i'}},
		{Array{Integer(1), String("")}, []byte{2, 4, 3, 1, 4, 0}},
	} {
		t.Run(fmt.Sprintf("%x", tc.bytes), func(t *testing.T) {
			encoded, err := MarshalPacket(tc.value)
			if err != nil || !bytes.Equal(encoded, tc.bytes) {
				t.Fatalf("encoded %x, %v", encoded, err)
			}
			got, err := UnmarshalPacket(tc.bytes)
			if err != nil || !reflect.DeepEqual(got, tc.value) {
				t.Fatalf("decoded %#v, %v", got, err)
			}
		})
	}
}

func TestPacketNestedAndStrings(t *testing.T) {
	for _, n := range []int{0, 1, 127, 128, 16383, 16384, 65536, 4 * 1024 * 1024} {
		root := Compound{
			{Key: "nested", Value: Array{String(strings.Repeat("x", n)), Integer(-19), Array{}, Compound{}}},
			{Key: "", Value: String("")},
			{Key: "binary", Value: String("\xff\xfe")},
		}
		data, err := MarshalPacket(root)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := UnmarshalPacket(data)
		if err != nil || !reflect.DeepEqual(parsed, root) {
			t.Fatalf("size %d: %v", n, err)
		}
		reencoded, err := MarshalPacket(parsed)
		if err != nil || !bytes.Equal(data, reencoded) {
			t.Fatalf("size %d reencode: %v", n, err)
		}
		clear(data)
		if !reflect.DeepEqual(parsed, root) {
			t.Fatal("decoded strings alias input")
		}
	}
	var root Value = String("leaf")
	for depth := 1; depth < MaxPacketDepth; depth++ {
		root = Array{root}
	}
	data, err := MarshalPacket(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := UnmarshalPacket(data); err != nil {
		t.Fatal(err)
	}
	if _, err := MarshalPacket(Array{root}); !errors.Is(err, ErrPacketLimit) {
		t.Fatalf("depth: %v", err)
	}
	tooDeep := binary.AppendUvarint([]byte{2}, uint64(len(data)))
	tooDeep = append(tooDeep, data...)
	if _, err := UnmarshalPacket(tooDeep); !errors.Is(err, ErrPacketLimit) {
		t.Fatalf("decode depth: %v", err)
	}
}

func TestPacketMalformed(t *testing.T) {
	for _, data := range [][]byte{
		nil, {255}, {3}, {4, 127, 'x'}, {3, 128, 128, 128, 128, 128},
		{3, 255, 255, 255, 255, 16}, {3, 128, 0}, {2, 100, 3, 1},
		{3, 1, 0}, {2, 1, 3, 1}, {1, 100}, {1, 1, 0},
		{1, 6, 0, 3, 1, 0, 3, 2},      // duplicate empty keys
		{4, 1, 0}, {1, 4, 1, 0, 3, 1}, // NUL string/key
	} {
		if _, err := UnmarshalPacket(data); !errors.Is(err, ErrInvalidPacket) {
			t.Errorf("%x: %v", data, err)
		}
	}
	var nilArray *Array
	for _, value := range []Value{nil, nilArray, Array{nil}, String("a\x00b"), Compound{{Key: "\x00", Value: Integer(1)}}, Compound{{Key: "a", Value: Integer(1)}, {Key: "a", Value: Integer(2)}}} {
		if _, err := MarshalPacket(value); !errors.Is(err, ErrInvalidPacket) {
			t.Errorf("%#v: %v", value, err)
		}
	}
	cycle := make(Array, 1)
	cycle[0] = cycle
	if _, err := MarshalPacket(cycle); !errors.Is(err, ErrPacketLimit) {
		t.Fatalf("cycle: %v", err)
	}
}

func TestPacketLimits(t *testing.T) {
	if testing.Short() {
		t.Skip("large boundary cases")
	}
	// The type and four-byte length prefix occupy five bytes.
	root := String(strings.Repeat("x", MaxPacketSize-5))
	data, err := MarshalPacket(root)
	if err != nil || len(data) != MaxPacketSize {
		t.Fatalf("maximum packet: length %d, %v", len(data), err)
	}
	if _, err := UnmarshalPacket(data); err != nil {
		t.Fatal(err)
	}
	if _, err := MarshalPacket(String(string(root) + "x")); !errors.Is(err, ErrPacketLimit) {
		t.Fatalf("oversize encode: %v", err)
	}
	if _, err := UnmarshalPacket(append(data, 0)); !errors.Is(err, ErrPacketLimit) {
		t.Fatalf("oversize decode: %v", err)
	}
	array := make(Array, MaxPacketValues)
	for i := range array {
		array[i] = Integer(0)
	}
	if _, err := MarshalPacket(array); !errors.Is(err, ErrPacketLimit) {
		t.Fatalf("encode count: %v", err)
	}
	body := bytes.Repeat([]byte{3, 0}, MaxPacketValues)
	tooMany := binary.AppendUvarint([]byte{2}, uint64(len(body)))
	tooMany = append(tooMany, body...)
	if _, err := UnmarshalPacket(tooMany); !errors.Is(err, ErrPacketLimit) {
		t.Fatalf("decode count: %v", err)
	}
}

func TestCompoundAndFormatting(t *testing.T) {
	var c Compound
	c.Set("z", String("old"))
	c.Set("a", Integer(2))
	c.Set("z", Array{String("quote\"\n"), Integer(-1)})
	if len(c) != 2 || c[0].Key != "z" {
		t.Fatal("replacement changed order")
	}
	if value, ok := c.Lookup("a"); !ok || value != Integer(2) {
		t.Fatalf("lookup: %v, %v", value, ok)
	}
	if _, ok := c.Lookup("missing"); ok {
		t.Fatal("missing lookup")
	}
	text, err := FormatPacket(c)
	if err != nil || !json.Valid([]byte(text)) || text != `{"z":["quote\"\n",-1],"a":2}` {
		t.Fatalf("format %q: %v", text, err)
	}
	if _, err := FormatPacket(nil); err == nil {
		t.Fatal("formatted nil")
	}
}

func FuzzPacket(f *testing.F) {
	for _, data := range [][]byte{{3, 0}, {1, 6, 1, 'k', 4, 2, 'h', 'i'}, {2, 0}, {4, 0}, {3, 255, 255, 255, 255, 15}, {2, 1, 3}, {}} {
		f.Add(data)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		value, err := UnmarshalPacket(data)
		if err != nil {
			return
		}
		encoded, err := MarshalPacket(value)
		if err != nil || !bytes.Equal(encoded, data) {
			t.Fatalf("roundtrip %x: %v", encoded, err)
		}
	})
}
