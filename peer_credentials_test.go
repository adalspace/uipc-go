package uipc

import (
	"errors"
	"net"
	"os"
	"runtime"
	"testing"
)

func TestPeerCredentialsUnsupported(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c := NewConn(a)
	if _, e := c.PeerCredentials(); !errors.Is(e, ErrPeerPIDUnsupported) {
		t.Fatal(e)
	}
	if _, e := c.PeerPID(); !errors.Is(e, ErrPeerPIDUnsupported) {
		t.Fatal(e)
	}
}
func TestPeerCredentialsSocket(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux SO_PEERCRED required")
	}
	s, e := Listen(socketPath(t))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	c, e := Dial(s.Addr().String())
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	peer, e := s.Accept()
	if e != nil {
		t.Fatal(e)
	}
	defer peer.Close()
	cred, e := peer.PeerCredentials()
	if e != nil {
		t.Fatal(e)
	}
	if cred.PID != os.Getpid() || cred.UID != uint32(os.Getuid()) || cred.GID != uint32(os.Getgid()) {
		t.Fatalf("%+v", cred)
	}
	pid, e := peer.PeerPID()
	if e != nil || pid != cred.PID {
		t.Fatalf("%d %v", pid, e)
	}
}
