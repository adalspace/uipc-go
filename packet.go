package uipc

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	// MaxPacketSize permits a packet to fit in a single message payload.
	MaxPacketSize = MaxMessageSize - messageHeaderSize
	// MaxPacketDepth limits nesting, including the root value.
	MaxPacketDepth = 128
	// MaxPacketValues bounds allocation amplification during decoding.
	MaxPacketValues = 1 << 20
)

var (
	ErrInvalidPacket = errors.New("uipc: invalid packet")
	ErrPacketLimit   = errors.New("uipc: packet exceeds size, depth, or value limit")
)

// Value is a packet value: Integer, String, Array, or Compound. Use values of
// these types directly, rather than pointers. Containers must not be mutated
// during serialization. Type assertions and type switches inspect values.
type Value interface{ packetValue() }

// Integer is a signed 32-bit integer. The wire representation is the unsigned
// varint of its two's-complement bits, matching C int without zigzag encoding.
type Integer int32

// String is a byte string. NUL bytes are rejected for C string compatibility;
// UTF-8 is not required.
type String string

// Array is an ordered sequence. A nil Array encodes an empty array.
type Array []Value

// Field associates a compound key with a value.
type Field struct {
	Key   string
	Value Value
}

// Compound preserves field insertion order, including across decoding and
// re-encoding. Keys must be unique and contain no NUL bytes. A nil Compound
// encodes an empty compound.
type Compound []Field

func (Integer) packetValue()  {}
func (String) packetValue()   {}
func (Array) packetValue()    {}
func (Compound) packetValue() {}

// Lookup finds a field by key.
func (c Compound) Lookup(key string) (Value, bool) {
	for _, field := range c {
		if field.Key == key {
			return field.Value, true
		}
	}
	return nil, false
}

// Set replaces an existing field without changing its position, or appends a
// new field. Values and keys are validated when marshaling.
func (c *Compound) Set(key string, value Value) {
	for i := range *c {
		if (*c)[i].Key == key {
			(*c)[i].Value = value
			return
		}
	}
	*c = append(*c, Field{Key: key, Value: value})
}

// MarshalPacket encodes a root value using the UIPC packet format. It rejects
// nil values, duplicate keys, NUL strings, and resource-limit violations.
// Cyclic containers are rejected by the nesting limit.
func MarshalPacket(root Value) ([]byte, error) {
	// Record body sizes in preorder, then write once into a single buffer.
	// This avoids repeatedly copying the contents of nested containers.
	var sizes []int
	size, err := measurePacket(root, 1, &sizes)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, 0, size)
	index := 0
	return appendPacket(buf, root, sizes, &index), nil
}

func varintSize(n uint32) int {
	size := 1
	for n >= 128 {
		n >>= 7
		size++
	}
	return size
}

func measurePacket(value Value, depth int, sizes *[]int) (int, error) {
	if depth > MaxPacketDepth || len(*sizes) >= MaxPacketValues {
		return 0, ErrPacketLimit
	}
	index := len(*sizes)
	*sizes = append(*sizes, 0)
	body := 0
	switch v := value.(type) {
	case Integer:
		size := 1 + varintSize(uint32(v))
		(*sizes)[index] = size
		return size, nil
	case String:
		if len(v) > MaxPacketSize {
			return 0, ErrPacketLimit
		}
		if strings.IndexByte(string(v), 0) >= 0 {
			return 0, fmt.Errorf("%w: NUL in string", ErrInvalidPacket)
		}
		body = len(v)
	case Array:
		for _, child := range v {
			n, err := measurePacket(child, depth+1, sizes)
			if err != nil {
				return 0, err
			}
			body += n
			if body > MaxPacketSize {
				return 0, ErrPacketLimit
			}
		}
	case Compound:
		keys := make(map[string]struct{})
		for _, field := range v {
			if len(field.Key) > MaxPacketSize {
				return 0, ErrPacketLimit
			}
			if strings.IndexByte(field.Key, 0) >= 0 {
				return 0, fmt.Errorf("%w: NUL in key", ErrInvalidPacket)
			}
			if _, exists := keys[field.Key]; exists {
				return 0, fmt.Errorf("%w: duplicate key %q", ErrInvalidPacket, field.Key)
			}
			keys[field.Key] = struct{}{}
			n, err := measurePacket(field.Value, depth+1, sizes)
			if err != nil {
				return 0, err
			}
			body += varintSize(uint32(len(field.Key))) + len(field.Key) + n
			if body > MaxPacketSize {
				return 0, ErrPacketLimit
			}
		}
	default:
		return 0, fmt.Errorf("%w: nil or unsupported value %T", ErrInvalidPacket, value)
	}
	size := 1 + varintSize(uint32(body)) + body
	if size > MaxPacketSize {
		return 0, ErrPacketLimit
	}
	(*sizes)[index] = body
	return size, nil
}

func appendPacket(buf []byte, value Value, sizes []int, index *int) []byte {
	body := sizes[*index]
	*index += 1
	switch v := value.(type) {
	case Integer:
		return binary.AppendUvarint(append(buf, 3), uint64(uint32(v)))
	case String:
		buf = binary.AppendUvarint(append(buf, 4), uint64(len(v)))
		return append(buf, string(v)...)
	case Array:
		buf = binary.AppendUvarint(append(buf, 2), uint64(body))
		for _, child := range v {
			buf = appendPacket(buf, child, sizes, index)
		}
	case Compound:
		buf = binary.AppendUvarint(append(buf, 1), uint64(body))
		for _, field := range v {
			buf = binary.AppendUvarint(buf, uint64(len(field.Key)))
			buf = append(buf, field.Key...)
			buf = appendPacket(buf, field.Value, sizes, index)
		}
	}
	return buf
}

// UnmarshalPacket decodes exactly one complete packet. Returned values own
// their strings and containers. Malformed input, trailing bytes, overlong or
// overflowing varints, and values crossing container boundaries are rejected.
func UnmarshalPacket(data []byte) (Value, error) {
	if len(data) > MaxPacketSize {
		return nil, ErrPacketLimit
	}
	count := 0
	root, err := readPacket(&data, 1, &count)
	if err != nil {
		return nil, err
	}
	if len(data) != 0 {
		return nil, fmt.Errorf("%w: trailing data", ErrInvalidPacket)
	}
	return root, nil
}

// Packet decodes a message payload as a structured packet.
func (m Message) Packet() (Value, error) { return UnmarshalPacket(m.Payload) }

func readVarint(data *[]byte) (uint32, error) {
	var result uint32
	for i := 0; i < 5; i++ {
		if len(*data) == 0 {
			return 0, fmt.Errorf("%w: truncated varint", ErrInvalidPacket)
		}
		b := (*data)[0]
		*data = (*data)[1:]
		if i == 4 && b > 15 {
			return 0, fmt.Errorf("%w: overflowing varint", ErrInvalidPacket)
		}
		result |= uint32(b&127) << (7 * i)
		if b < 128 {
			if i > 0 && b == 0 {
				return 0, fmt.Errorf("%w: overlong varint", ErrInvalidPacket)
			}
			return result, nil
		}
	}
	return 0, ErrInvalidPacket
}

func readBlock(data *[]byte) ([]byte, error) {
	n, err := readVarint(data)
	if err != nil {
		return nil, err
	}
	if uint64(n) > uint64(len(*data)) {
		return nil, fmt.Errorf("%w: truncated value", ErrInvalidPacket)
	}
	block := (*data)[:int(n)]
	*data = (*data)[int(n):]
	return block, nil
}

func readString(data *[]byte) (string, error) {
	block, err := readBlock(data)
	if err != nil {
		return "", err
	}
	if bytes.IndexByte(block, 0) >= 0 {
		return "", fmt.Errorf("%w: NUL in string or key", ErrInvalidPacket)
	}
	return string(block), nil
}

func readPacket(data *[]byte, depth int, count *int) (Value, error) {
	if depth > MaxPacketDepth || *count >= MaxPacketValues {
		return nil, ErrPacketLimit
	}
	*count += 1
	if len(*data) == 0 {
		return nil, fmt.Errorf("%w: missing value", ErrInvalidPacket)
	}
	tag := (*data)[0]
	*data = (*data)[1:]
	switch tag {
	case 3:
		n, err := readVarint(data)
		if err != nil {
			return nil, err
		}
		return Integer(int32(n)), nil
	case 4:
		s, err := readString(data)
		if err != nil {
			return nil, err
		}
		return String(s), nil
	case 1, 2:
		block, err := readBlock(data)
		if err != nil {
			return nil, err
		}
		if tag == 2 {
			array := make(Array, 0)
			for len(block) != 0 {
				child, err := readPacket(&block, depth+1, count)
				if err != nil {
					return nil, err
				}
				array = append(array, child)
			}
			return array, nil
		}
		compound := make(Compound, 0)
		keys := make(map[string]struct{})
		for len(block) != 0 {
			key, err := readString(&block)
			if err != nil {
				return nil, err
			}
			if _, exists := keys[key]; exists {
				return nil, fmt.Errorf("%w: duplicate key %q", ErrInvalidPacket, key)
			}
			keys[key] = struct{}{}
			child, err := readPacket(&block, depth+1, count)
			if err != nil {
				return nil, err
			}
			compound = append(compound, Field{Key: key, Value: child})
		}
		return compound, nil
	default:
		return nil, fmt.Errorf("%w: unknown type %d", ErrInvalidPacket, tag)
	}
}

// FormatPacket returns a JSON rendering for inspection. Non-UTF-8 bytes are
// replaced with the Unicode replacement character in this display only.
func FormatPacket(root Value) (string, error) {
	var sizes []int
	if _, err := measurePacket(root, 1, &sizes); err != nil {
		return "", err
	}
	return string(appendPacketJSON(nil, root)), nil
}

func appendPacketJSON(buf []byte, value Value) []byte {
	switch v := value.(type) {
	case Integer:
		return strconv.AppendInt(buf, int64(v), 10)
	case String:
		quoted, _ := json.Marshal(string(v))
		return append(buf, quoted...)
	case Array:
		buf = append(buf, '[')
		for i, child := range v {
			if i != 0 {
				buf = append(buf, ',')
			}
			buf = appendPacketJSON(buf, child)
		}
		return append(buf, ']')
	case Compound:
		buf = append(buf, '{')
		for i, field := range v {
			if i != 0 {
				buf = append(buf, ',')
			}
			quoted, _ := json.Marshal(field.Key)
			buf = append(buf, quoted...)
			buf = append(buf, ':')
			buf = appendPacketJSON(buf, field.Value)
		}
		return append(buf, '}')
	}
	return buf
}
