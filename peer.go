package uipc

import "errors"

// ErrPeerPIDUnsupported indicates that peer PID, UID and GID credentials are unavailable
// on this platform or for the wrapped connection type.
var ErrPeerPIDUnsupported = errors.New("uipc: peer PID lookup is unsupported")

// PeerCredentials identifies the OS socket peer, not an application identity.
// Consider PID namespaces, PID reuse, and the trust of the peer's OS credentials.
type PeerCredentials struct {
	// PID is the peer process ID.
	PID int
	// UID is the peer user ID.
	UID uint32
	// GID is the peer group ID.
	GID uint32
}

// PeerPID returns the peer PID; unsupported transports/platforms return ErrPeerPIDUnsupported.
func (c *Conn) PeerPID() (int, error) { cred, err := c.PeerCredentials(); return cred.PID, err }
