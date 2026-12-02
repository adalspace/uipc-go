//go:build !linux

package uipc

// PeerPID returns ErrPeerPIDUnsupported on non-Linux systems.
func (c *Conn) PeerPID() (int, error) { return 0, ErrPeerPIDUnsupported }
