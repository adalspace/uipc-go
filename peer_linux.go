//go:build linux

package uipc

import (
	"errors"
	"syscall"
)

// PeerCredentials returns Linux SO_PEERCRED credentials for the socket peer.
func (c *Conn) PeerCredentials() (PeerCredentials, error) {
	conn, ok := c.Conn.(syscall.Conn)
	if !ok {
		return PeerCredentials{}, ErrPeerPIDUnsupported
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return PeerCredentials{}, err
	}
	var cred *syscall.Ucred
	var socketErr error
	err = raw.Control(func(fd uintptr) {
		cred, socketErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	})
	if err != nil {
		return PeerCredentials{}, err
	}
	if socketErr != nil {
		return PeerCredentials{}, socketErr
	}
	if cred == nil {
		return PeerCredentials{}, errors.New("uipc: missing peer credentials")
	}
	return PeerCredentials{PID: int(cred.Pid), UID: cred.Uid, GID: cred.Gid}, nil
}
