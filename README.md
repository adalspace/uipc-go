# UIPC for Go

A pure Go implementation of the UIPC C/C++ wire protocol.
It uses Unix-domain stream sockets and preserves the original message and
packet wire formats. The library uses only the Go standard library and works
with `CGO_ENABLED=0`. Requires Go 1.27.4 or newer and an OS with Unix sockets.
Peer PID lookup uses Linux `SO_PEERCRED`; other systems return
`ErrPeerPIDUnsupported` for that operation.

The root module and import path are `github.com/adalspace/uipc-go`
(import it as `uipc`). The external C/C++ reference sources are optional and
are not included in this checkout.
The original starter program is preserved in `examples/raw/`.

## Run the examples

In separate terminals:

```sh
go run ./examples/server -socket /tmp/uipc.socket
go run ./examples/client -socket /tmp/uipc.socket
```

The client sends each input line as a compound packet and prints the echoed
message. Type `exit` to quit. Ctrl+C stops the server and removes its socket.
Each example can also communicate with the corresponding reference C/C++ peer.
The client reconnects for each line because the C server handles one request
per connection. Go servers also support persistent connections.

## Server

```go
server, err := uipc.Listen("/tmp/my-app.socket")
if err != nil {
    return err
}
defer server.Close()

return server.Serve(ctx, func(ctx context.Context, conn *uipc.Conn, request uipc.Message) (*uipc.Message, error) {
    response := request.Response(request.Payload)
    return &response, nil
})
```

`Serve` runs handlers concurrently across connections, in order within each
connection. A nil response sends nothing; a handler error closes that client.
Responses must match the request's version and ID and have type `Response`.
Malformed clients are disconnected without stopping the server.

Canceling the context closes the listener and managed connections, cancels
handler contexts, waits for handlers, and returns `ctx.Err()`. Handlers doing
blocking application work must honor their context. `Close` can be called from
a handler and does not wait; `Serve` returns `net.ErrClosed` after explicit
closure. No signal handlers are installed by the library.

For manual handling, use `server.Accept()`, then `conn.ReadMessage()` and
`conn.WriteMessage()`. Manually accepted connections belong to the caller and
must be closed separately. Use either `Accept` or `Serve` on a server.
`NewServer(net.Listener)` supports an existing listener, and `NewConn(net.Conn)`
wraps an existing connection. Both take ownership of the supplied object.
`net.FileConn` can import an existing socket file descriptor.

`Listen` never deletes an existing path to force a bind. Keep the socket in an
application-owned directory; directory and socket permissions control access.

## Client

```go
conn, err := uipc.DialContext(ctx, "/tmp/my-app.socket")
if err != nil {
    return err
}
defer conn.Close()
if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
    return err
}
reply, err := conn.RoundTrip(uipc.NewRequest([]byte("hello")))
```

`DialContext` uses its context for dialing; deadlines control subsequent I/O.
`NewRequest` copies the payload and generates a concurrency-safe process-local
ID. `request.Response(payload)` copies payload and preserves request metadata.
Direct `Message` literals borrow their payload slice until writing completes.

`RoundTrip` serializes concurrent exchanges on a connection and validates
responses. I/O errors or mismatched responses close that connection. Do not mix
`RoundTrip` with other I/O on the same connection. For lower-level protocols,
`ReadMessage` and `WriteMessage` each serialize concurrent callers independently.
The embedded `net.Conn` exposes raw I/O, addresses, and deadlines; avoid mixing
raw and framed I/O in the same direction. `io.ReadFull` provides exact raw reads.
`conn.PeerPID()` retrieves Linux peer process credentials.

## Structured packets

```go
root := uipc.Compound{
    {Key: "message", Value: uipc.String("hello")},
    {Key: "numbers", Value: uipc.Array{uipc.Integer(42), uipc.Integer(-1)}},
}
root.Set("message", uipc.String("updated"))
payload, err := uipc.MarshalPacket(root)
// Send payload with NewRequest; decode a reply using reply.Packet().
```

`Value` supports four concrete types: `Integer` (`int32`), `String`, `Array`
(`[]Value`), and `Compound` (`[]Field`). Type assertions or switches inspect
decoded values; `Compound.Lookup` finds keys. Compounds retain insertion order
so decoding and re-encoding preserve bytes. `Set` replaces a value in place or
appends a new field. Nil arrays and compounds encode empty containers; a nil
`Value` is invalid. Use concrete values, rather than pointers to values.
`FormatPacket` renders packets as JSON for inspection.

`MarshalPacket` and `UnmarshalPacket` operate independently of sockets.
Decoding owns its strings and containers. Duplicate keys, NUL bytes in strings
or keys, overflowing or noncanonical varints, truncated containers, and
trailing bytes are rejected. Strings otherwise contain arbitrary bytes;
UTF-8 is not required. `FormatPacket` replaces invalid UTF-8 for display.

Resource limits apply to both encoding and decoding: `MaxPacketSize` bytes,
128 levels including the root, and 1,048,576 values including the root.
Depth limits also reject cyclic values. Errors support `errors.Is` with the
exported `ErrInvalidPacket` and `ErrPacketLimit` sentinels.

## Wire format

Message frames are:

| Field | Encoding |
| --- | --- |
| Body length | 4 bytes, big-endian; excludes the length prefix |
| Version | 1 byte; 0 or 1 |
| Type | 1 byte; request=1, response=2, event=3 |
| Request ID | 4 bytes, big-endian |
| Payload | Body length minus 6 bytes |

Body lengths must be between 6 bytes and 16 MiB inclusive. Arbitrary binary
payloads, including NUL bytes, are supported. `Message.MarshalBinary` and
`UnmarshalBinary` handle complete frames; package-level `ReadMessage` and
`WriteMessage` work with any `io.Reader` and `io.Writer`. EOF before a frame is
`io.EOF`, while a partial frame is `io.ErrUnexpectedEOF`. Discard streams after
framing or transport errors because they may no longer be synchronized.

Packets begin with a type byte: compound=1, array=2, integer=3, string=4.
Lengths and integers use unsigned 32-bit base-128 varints. Signed integers
encode their two's-complement bits, without zigzag encoding. String lengths
count bytes. Container lengths count encoded body bytes, not elements.
Compound bodies alternate length-prefixed keys and typed values. Arrays
contain typed values. There is no extra packet envelope.

The Go decoder is stricter about malformed input than the C decoder. Valid
packets produced by the C library are compatible within the documented limits.
Go's garbage collector replaces C's explicit allocation/free APIs.

## Validation

```sh
go test ./...
go test -race ./...
go vet ./...
CGO_ENABLED=0 go test ./...
go test -run='^$' -fuzz=FuzzPacket -fuzztime=10s
go test -run='^$' -fuzz=FuzzMessage -fuzztime=10s
```

Tests cover wire fixtures, boundaries, malformed input, ownership, concurrent
framing and requests, handler behavior, and cancellation. They include separate
processes and Unix socket lifecycle/peer PID tests. An in-memory listener also
exercises the server without socket syscalls.

On Linux, when `cc` and the external `uipc/include` and `uipc/src` reference
sources are available, `TestCInterop` compiles a standalone peer from
the reference C sources and checks packet compatibility in both directions,
plus Go-client/C-server and C-client/Go-server exchanges. The compiler is only
used for these optional tests; it is never a library dependency. Socket tests
explicitly skip when the environment denies Unix socket operations. Use
`go test -v ./...` to see any skipped tests.

Optional named operations are available in the [`rpc` package](RPC.md).
