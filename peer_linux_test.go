//go:build linux

package uipc

import (
	"errors"
	"net"
	"syscall"
	"testing"
)

type credentialConn struct {
	net.Conn
	raw syscall.RawConn
	err error
}

func (c credentialConn) SyscallConn() (syscall.RawConn, error) { return c.raw, c.err }

type credentialRaw struct {
	err     error
	control bool
}

func (r credentialRaw) Control(fn func(uintptr)) error {
	if r.control {
		fn(^uintptr(0))
	}
	return r.err
}
func (r credentialRaw) Read(func(uintptr) bool) error  { return nil }
func (r credentialRaw) Write(func(uintptr) bool) error { return nil }
func TestPeerCredentialErrors(t *testing.T) {
	sentinel := errors.New("syscall failure")
	for _, tt := range []struct {
		name string
		conn credentialConn
		want error
	}{
		{"SyscallConn", credentialConn{err: sentinel}, sentinel},
		{"Control", credentialConn{raw: credentialRaw{err: sentinel}}, sentinel},
		{"socket", credentialConn{raw: credentialRaw{control: true}}, syscall.EBADF},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := NewConn(tt.conn)
			if _, err := c.PeerCredentials(); !errors.Is(err, tt.want) {
				t.Fatalf("%v, want %v", err, tt.want)
			}
			if _, err := c.PeerPID(); !errors.Is(err, tt.want) {
				t.Fatal(err)
			}
		})
	}
	c := NewConn(credentialConn{raw: credentialRaw{}})
	if _, err := c.PeerCredentials(); err == nil {
		t.Fatal("nil credentials accepted")
	}
}
