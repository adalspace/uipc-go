//go:build !linux

package uipc

import (
	"errors"
	"testing"
)

func TestPeerCredentialsNonLinux(t *testing.T) {
	c := &Conn{}
	if _, err := c.PeerCredentials(); !errors.Is(err, ErrPeerPIDUnsupported) {
		t.Fatal(err)
	}
	if _, err := c.PeerPID(); !errors.Is(err, ErrPeerPIDUnsupported) {
		t.Fatal(err)
	}
}
