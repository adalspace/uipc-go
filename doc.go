// Package uipc provides pure Go Unix-domain socket communication compatible
// with the UIPC C library's message and packet wire formats.
//
// Listen and Dial create servers and connections. Connections support framed
// messages as well as the underlying net.Conn operations. MarshalPacket and
// UnmarshalPacket encode structured payloads independently of the transport.
package uipc
