//go:build !linux

package uipc

// PeerCredentials returns ErrPeerPIDUnsupported on non-Linux systems.
func (c *Conn) PeerCredentials() (PeerCredentials, error) {
	return PeerCredentials{}, ErrPeerPIDUnsupported
}
