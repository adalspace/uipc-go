//go:build linux

package uipc

import "syscall"

// PeerPID returns the peer's process ID using Linux SO_PEERCRED.
func (c *Conn) PeerPID() (int, error) {
	conn, ok := c.Conn.(syscall.Conn)
	if !ok {
		return 0, ErrPeerPIDUnsupported
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var cred *syscall.Ucred
	var socketErr error
	err = raw.Control(func(fd uintptr) {
		cred, socketErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	})
	if err != nil {
		return 0, err
	}
	if socketErr != nil {
		return 0, socketErr
	}
	return int(cred.Pid), nil
}
