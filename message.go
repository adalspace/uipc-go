package uipc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
)

const (
	// Version is the newest supported UIPC protocol version. Version 0 is
	// also accepted, matching the C implementation.
	Version uint8 = 1
	// MaxMessageSize limits the frame body, including its six metadata bytes.
	MaxMessageSize    = 16 * 1024 * 1024
	messageHeaderSize = 6
)

// MessageType identifies the purpose of a message.
type MessageType uint8

const (
	Request  MessageType = 1
	Response MessageType = 2
	Event    MessageType = 3
)

var (
	ErrInvalidMessage     = errors.New("uipc: invalid message")
	ErrUnsupportedVersion = errors.New("uipc: unsupported protocol version")
	ErrMessageTooLarge    = errors.New("uipc: message exceeds size limit")
	ErrUnexpectedResponse = errors.New("uipc: response does not match request")
)

// Message is a UIPC frame. Its wire length is derived from Payload rather than
// stored separately. Do not mutate a message while it is being written.
type Message struct {
	Version   uint8
	Type      MessageType
	RequestID uint32
	Payload   []byte
}

var requestID atomic.Uint32

// NewRequest copies payload and assigns a process-local, concurrency-safe ID.
// IDs wrap after 2^32-1 requests; zero is skipped.
func NewRequest(payload []byte) Message {
	id := requestID.Add(1)
	for id == 0 {
		id = requestID.Add(1)
	}
	return Message{Version: Version, Type: Request, RequestID: id, Payload: bytes.Clone(payload)}
}

// Response creates a response with the same version and ID, copying payload.
func (m Message) Response(payload []byte) Message {
	return Message{Version: m.Version, Type: Response, RequestID: m.RequestID, Payload: bytes.Clone(payload)}
}

func validateMessage(version uint8, kind MessageType, payloadSize int) error {
	if version > Version {
		return fmt.Errorf("%w: %d", ErrUnsupportedVersion, version)
	}
	if kind < Request || kind > Event {
		return fmt.Errorf("%w: type %d", ErrInvalidMessage, kind)
	}
	if payloadSize > MaxMessageSize-messageHeaderSize {
		return ErrMessageTooLarge
	}
	return nil
}

func validateLength(n uint32) error {
	if n < messageHeaderSize {
		return fmt.Errorf("%w: body length %d", ErrInvalidMessage, n)
	}
	if n > MaxMessageSize {
		return ErrMessageTooLarge
	}
	return nil
}

// MarshalBinary encodes a complete frame, including the big-endian length.
func (m Message) MarshalBinary() ([]byte, error) {
	if err := validateMessage(m.Version, m.Type, len(m.Payload)); err != nil {
		return nil, err
	}
	buf := make([]byte, 4+messageHeaderSize+len(m.Payload))
	binary.BigEndian.PutUint32(buf, uint32(messageHeaderSize+len(m.Payload)))
	buf[4], buf[5] = m.Version, byte(m.Type)
	binary.BigEndian.PutUint32(buf[6:10], m.RequestID)
	copy(buf[10:], m.Payload)
	return buf, nil
}

// UnmarshalBinary decodes exactly one frame, copying its payload. On failure,
// the receiver is unchanged.
func (m *Message) UnmarshalBinary(data []byte) error {
	if len(data) < 4 {
		return io.ErrUnexpectedEOF
	}
	n := binary.BigEndian.Uint32(data)
	if err := validateLength(n); err != nil {
		return err
	}
	if len(data)-4 < int(n) {
		return io.ErrUnexpectedEOF
	}
	if len(data)-4 != int(n) {
		return fmt.Errorf("%w: trailing frame data", ErrInvalidMessage)
	}
	if err := validateMessage(data[4], MessageType(data[5]), int(n)-messageHeaderSize); err != nil {
		return err
	}
	*m = Message{Version: data[4], Type: MessageType(data[5]), RequestID: binary.BigEndian.Uint32(data[6:10]), Payload: bytes.Clone(data[10:])}
	return nil
}

// ReadMessage reads one complete frame without consuming the next one. EOF
// before a frame is io.EOF; a truncated frame is io.ErrUnexpectedEOF.
// After any error, discard the stream rather than attempting to resynchronize.
func ReadMessage(r io.Reader) (Message, error) {
	var header [10]byte
	if _, err := io.ReadFull(r, header[:4]); err != nil {
		return Message{}, err
	}
	n := binary.BigEndian.Uint32(header[:4])
	if err := validateLength(n); err != nil {
		return Message{}, err
	}
	if _, err := io.ReadFull(r, header[4:]); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return Message{}, err
	}
	if err := validateMessage(header[4], MessageType(header[5]), int(n)-messageHeaderSize); err != nil {
		return Message{}, err
	}
	m := Message{Version: header[4], Type: MessageType(header[5]), RequestID: binary.BigEndian.Uint32(header[6:]), Payload: make([]byte, int(n)-messageHeaderSize)}
	if _, err := io.ReadFull(r, m.Payload); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return Message{}, err
	}
	return m, nil
}

// WriteMessage writes a complete frame, handling short writes. A transport
// error may leave a partial frame; discard the stream after such an error.
func WriteMessage(w io.Writer, m Message) error {
	buf, err := m.MarshalBinary()
	if err != nil {
		return err
	}
	for len(buf) != 0 {
		n, err := w.Write(buf)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(buf) {
			return io.ErrShortWrite
		}
		buf = buf[n:]
	}
	return nil
}
