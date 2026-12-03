# UIPC RPC v1

`github.com/adalspace/uipc-go/rpc` is an optional named-operation layer over
UIPC Unix stream sockets. It depends only on the root library and Go's standard
library. Core UIPC remains generic; raw packets, framing, and existing server
APIs are unchanged. Existing C wire compatibility is preserved, but existing C
applications do not automatically understand the new RPC payload convention.

## Run the examples

Requires the module's Go 1.27.4 toolchain and Unix sockets. From the repository:

```sh
# Use a fresh private directory; do not remove another service's socket.
(umask 077; mkdir /tmp/uipc-rpc-demo)
go run ./examples/rpc-server -socket /tmp/uipc-rpc-demo/rpc.sock
```

In another terminal, from the same repository:

```sh
go run ./examples/rpc-client -socket /tmp/uipc-rpc-demo/rpc.sock
```

The client prints `{"state":"running"}` then `{"text":"hello"}`.
Stop the server with Ctrl-C, then `rmdir /tmp/uipc-rpc-demo`. The server uses
signal cancellation and the client uses a three-second timeout. Server shutdown
removes its socket via the core Unix listener. The directory restricts access;
choose deliberate directory ownership and socket permissions in deployments.

## Register and call

```go
import (
    "context"
    uipc "github.com/adalspace/uipc-go"
    "github.com/adalspace/uipc-go/rpc"
)

router := rpc.NewRouter()
err := router.Handle("/node-ipc", "connect",
    func(ctx context.Context, conn *uipc.Conn, req rpc.Request) (uipc.Value, error) {
        // Validate req.Data and application identity/policy here.
        return uipc.Compound{{Key: "state", Value: uipc.String("running")}}, nil
    })
// Check err; then pass router.ServeUIPC to server.Serve(ctx, ...).
// client.Call(ctx, "/node-ipc", "connect", args) invokes this route.
```

Names match exactly; no case folding, slash normalization, percent decoding,
wildcards, or traversal resolution occurs. Endpoint is 2–128 ASCII bytes and
matches `/[a-z][a-z0-9-]*(/[a-z][a-z0-9-]*)*` over the whole string. Method is
1–64 ASCII bytes matching `[a-z][a-z0-9-]*`. Duplicate pairs and nil handlers
are rejected; an endpoint can have multiple methods. Handlers validate their
own data schema. A connect operation does **not** transfer a file descriptor.

## Public API

Every signature below is in package `rpc`, except the peer additions noted below.

```go
const Version = 1 // envelope version, not uipc.Version

type Route struct { Endpoint string; Method string }
type Request struct { Route; Data uipc.Compound }
type HandlerFunc func(context.Context, *uipc.Conn, Request) (uipc.Value, error)
type Middleware func(HandlerFunc) HandlerFunc

type Status int32
const (
    OK Status = iota
    InvalidRequest
    NotFound
    Forbidden
    Unauthenticated
    InternalError
    Unavailable
    Timeout
    Conflict
)
func (s Status) Code() string

type RPCError struct { Status Status; Code string; Message string }
func (e *RPCError) Error() string
func NewError(status Status, message string) *RPCError

type Router struct { /* private state */ }
func NewRouter() *Router
func (r *Router) Handle(endpoint, method string, handler HandlerFunc) error
func (r *Router) Use(middleware ...Middleware) error
func (r *Router) ServeUIPC(ctx context.Context, conn *uipc.Conn, request uipc.Message) (*uipc.Message, error)

type Client struct { /* private state */ }
func Dial(path string) (*Client, error)
func DialContext(ctx context.Context, path string) (*Client, error)
func NewClient(conn *uipc.Conn) *Client
func (c *Client) Call(ctx context.Context, endpoint, method string, data uipc.Compound) (uipc.Value, error)
func (c *Client) Close() error
```

`Status.Code()` returns an empty string for unknown status. `NewError` derives
the canonical code; OK and unknown statuses are invalid error statuses.
`NewClient(nil)` panics immediately with `rpc: nil connection`.

## Binary wire convention

Each request or response payload is exactly one binary UIPC packet, rooted in a
Compound. These JSON examples illustrate fields; JSON is not transmitted.
Field order is irrelevant. Duplicate keys, missing fields, unknown fields,
wrong types, malformed packets, and unsupported envelope versions are rejected.
All existing packet size, depth and value limits apply.

Request has exactly four fields, with Integer `rpc_version`, String endpoint
and method, and Compound data (empty Compound for no arguments):

```json
{"rpc_version":1,"endpoint":"/node-ipc","method":"connect","data":{"target":"uGuard"}}
```

Success has exactly three fields, with Integer status 0 and any valid packet
value as data:

```json
{"rpc_version":1,"status":0,"data":{"state":"running"}}
```

Failure has exactly three fields, with Integer status and an error Compound
containing exactly String code and String message:

```json
{"rpc_version":1,"status":3,"error":{"code":"FORBIDDEN","message":"Access denied"}}
```

| Status | Canonical code |
| --- | --- |
| 0 | OK |
| 1 | INVALID_REQUEST |
| 2 | NOT_FOUND |
| 3 | FORBIDDEN |
| 4 | UNAUTHENTICATED |
| 5 | INTERNAL_ERROR |
| 6 | UNAVAILABLE |
| 7 | TIMEOUT |
| 8 | CONFLICT |

Success cannot contain error; failure cannot contain data. Unknown statuses,
code/status mismatches, and invalid error shapes are invalid responses.
Messages must be nonempty, safe for client disclosure, valid UTF-8, NUL-free,
and at most 1024 bytes. Invalid public errors become a fixed INTERNAL_ERROR.
Unsupported request RPC versions receive a v1 INVALID_REQUEST; clients reject
unsupported response RPC versions and retire the connection.

The original frame remains a 4-byte big-endian body length followed by one-byte
frame version, one-byte type, four-byte request ID, and payload. RPC uses Request
and Response types and `request.Response(payload)` to preserve frame version
and ID. Both core frame versions 0 and 1 support RPC v1. Neither request ID nor
frame type/version is an operation code. `rpc_version` evolves independently.

Values are `uipc.Integer` (signed int32), `uipc.String` (NUL-free bytes),
`uipc.Array`, and `uipc.Compound`. There are no null or boolean packet types.
Strings generally need not be UTF-8; public error messages must be. A nil
handler result with nil error becomes an empty Compound. Typed nil Array and
Compound retain their codec semantics (empty containers). Nil Call arguments
encode an empty Compound. Arbitrary valid nested keys/values are allowed in data.

## Middleware and public errors

Configure Handle and Use before serving. First ServeUIPC atomically freezes
configuration; later Handle/Use return errors. Do not copy Router after use.
The first middleware registered is outermost. Constructors run once outside
router locks and must return non-nil handlers; a panic or nil chain fails closed
with INTERNAL_ERROR. Nil entries cause Use to reject the whole batch.

Middleware sees every structurally valid request, including unknown routes.
Terminal dispatch looks up the pair after middleware, so authentication can
reject callers before revealing route existence. Malformed envelopes bypass
middleware and receive INVALID_REQUEST. For example, an application can install:

```go
err := router.Use(func(next rpc.HandlerFunc) rpc.HandlerFunc {
    return func(ctx context.Context, conn *uipc.Conn, req rpc.Request) (uipc.Value, error) {
        peer, err := conn.PeerCredentials()
        if err != nil {
            return nil, rpc.NewError(rpc.Unauthenticated, "Peer credentials unavailable")
        }
        if peer.UID != allowedUID { // configured application policy
            return nil, rpc.NewError(rpc.Forbidden, "Access denied")
        }
        return next(ctx, conn, req)
    }
})
// Check err before serving.
```

Request is immutable by convention: trusted middleware must not rewrite routing
identity after authentication or bypass policy. Data may be inspected or
validated. Conn access is for peer metadata; handlers must not perform raw
reads/writes, nested RoundTrip, or otherwise consume the active framed stream.

Return `rpc.NewError` only with messages safe to disclose. Wrapped public errors
are detected using errors.As; only their validated fields are exposed, never
wrapper text. A handler error overrides returned data. Precedence is explicit
RPCError first (invalid/typed nil/inconsistent ones become INTERNAL_ERROR), then
wrapped context.DeadlineExceeded becomes TIMEOUT, then generic INTERNAL_ERROR.
Unexpected handler errors, ordinary panics and invalid result encoding get a
small constant fallback; panic text and internal errors are never disclosed.
If even that fallback cannot be encoded, ServeUIPC returns a Go error and core
closes the connection. Recovering a panic does not undo side effects.

Client-side handling:

```go
value, err := client.Call(ctx, "/health", "get", nil)
if err != nil {
    var remote *rpc.RPCError
    if errors.As(err, &remote) {
        // Valid remote application failure; connection remains usable.
        log.Printf("%s: %s", remote.Code, remote.Message)
    } else {
        // Local input, cancellation, transport or response validation failure.
        // errors.Is(err, context.DeadlineExceeded) detects deadline expiration.
        log.Print(err)
    }
    return
}
_ = value
```

## Ownership, cancellation and deployment limits

The owner must close Client. Dial uses context.Background; DialContext controls
only dialing. Concurrent Call is safe with one in-flight exchange per connection,
not multiplexing. Queued callers can cancel without interrupting the active
caller or sending a request. Active cancellation unblocks I/O by retiring the
owned connection. Deadlines are scoped to a complete exchange and cleared after
a healthy response. Close is idempotent, safe during calls and unblocks I/O.
Framing/I/O failures, invalid responses and uncertain deadline state retire the
connection; subsequent calls fail with net.ErrClosed. No redial or retries occur.
Do not mix raw I/O or direct RoundTrip with an owned Client. Use separate
connections for parallel in-flight exchanges.

Cancellation or timeout does not prove that the operation was not executed.
Do not automatically retry non-idempotent operations. Client cancellation does
not automatically interrupt remote handlers. Server context is the existing
shutdown context. Middleware/handlers may derive and propagate a request timeout
with context.WithTimeout; cancellation is cooperative. There is no goroutine
racing each handler against a timer; handlers must return for shutdown to finish.

Core peer additions (package `uipc`):

```go
type PeerCredentials struct { PID int; UID uint32; GID uint32 }
func (c *Conn) PeerCredentials() (PeerCredentials, error)
func (c *Conn) PeerPID() (int, error) // compatibility wrapper
```

Linux uses SO_PEERCRED and propagates syscall/control errors. Unsupported
platforms or wrapped transports without syscall.Conn return the existing
ErrPeerPIDUnsupported sentinel (use errors.Is). Credentials identify the OS socket
peer, not a stable application or Docker node identity. Account for PID namespace
visibility, PID reuse, inherited sockets, and the trust of OS credentials. Do not
trust client-asserted node identity. Application authentication and policy belong
in the application; user authorization is not implemented here.

The core bounds frame size before payload allocation and the codec bounds packet
size/depth/value count. However, the existing server has no configurable connection
limit, per-client pre-allocation budget, read/idle deadlines, or aggregate memory
budget: each connection may allocate up to the permitted frame size before RPC
middleware runs. Slow or numerous clients can consume resources. RPC middleware
cannot protect those allocations or authenticate before frame reading. Deploy
with restrictive socket access, process/resource limits and appropriate transport
hardening. Connection limits and configurable pre-allocation frame limits remain
separate transport work. Separate administrative and node-facing sockets/routers
are a useful deployment pattern, not a requirement.

This layer provides no asynchronous events, streaming, descriptor passing,
HTTP/gRPC semantics, distributed discovery, code generation, or authentication
implementation. Core Event frames remain a separate low-level facility.
