package rpc

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"
)

// Version is the RPC envelope version, independent of the frame version.
const Version = 1

// Status is an RPC application outcome.
type Status int32

const (
	// OK indicates success.
	OK Status = iota
	// InvalidRequest indicates a malformed RPC envelope.
	InvalidRequest
	// NotFound indicates an unknown route.
	NotFound
	// Forbidden indicates access denied.
	Forbidden
	// Unauthenticated indicates missing authentication.
	Unauthenticated
	// InternalError indicates an unexpected server failure.
	InternalError
	// Unavailable indicates temporary unavailability.
	Unavailable
	// Timeout indicates an application timeout.
	Timeout
	// Conflict indicates conflicting application state.
	Conflict
)

// Code returns the canonical code, or an empty string for unknown status.
func (s Status) Code() string {
	codes := [...]string{"OK", "INVALID_REQUEST", "NOT_FOUND", "FORBIDDEN", "UNAUTHENTICATED", "INTERNAL_ERROR", "UNAVAILABLE", "TIMEOUT", "CONFLICT"}
	if s < OK || s > Conflict {
		return ""
	}
	return codes[s]
}

// RPCError is a deliberate public server error or a validated remote error.
// Message must be safe for disclosure to clients.
type RPCError struct {
	// Status is a nonzero application outcome.
	Status Status
	// Code must equal Status.Code().
	Code string
	// Message is safe for client disclosure, nonempty UTF-8, NUL-free, and at most 1024 bytes.
	Message string
}

// Error returns the public code and message.
func (e *RPCError) Error() string {
	if e == nil {
		return "rpc: nil RPCError"
	}
	return e.Code + ": " + e.Message
}

// NewError derives the canonical code. OK and unknown statuses are invalid errors.
func NewError(status Status, message string) *RPCError {
	return &RPCError{status, status.Code(), message}
}
func safeMessage(s string) bool {
	return len(s) > 0 && len(s) <= 1024 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
func validError(e *RPCError) bool {
	return e != nil && e.Status > OK && e.Status <= Conflict && e.Code == e.Status.Code() && safeMessage(e.Message)
}
func internalError() *RPCError { return NewError(InternalError, "Internal server error") }
func publicError(err error) *RPCError {
	var e *RPCError
	if errors.As(err, &e) {
		if validError(e) {
			return e
		}
		return internalError()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return NewError(Timeout, "Request timed out")
	}
	return internalError()
}
