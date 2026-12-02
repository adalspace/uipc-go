package uipc

import "errors"

// ErrPeerPIDUnsupported indicates that peer process credentials are unavailable
// on this platform or for the wrapped connection type.
var ErrPeerPIDUnsupported = errors.New("uipc: peer PID lookup is unsupported")
