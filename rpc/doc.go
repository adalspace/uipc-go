// Package rpc adds optional named operations using the existing UIPC binary
// packet codec and framing. It provides exact routing, trusted middleware and a
// connection-owning client. RPC versioning is independent of frame versioning.
// It provides no multiplexing, events, streaming, retries or descriptor passing.
package rpc
