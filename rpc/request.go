package rpc

import (
	"errors"
	"strings"

	uipc "github.com/adalspace/uipc-go"
)

// Route identifies an exact endpoint and method pair.
type Route struct {
	// Endpoint is an exact absolute RPC endpoint.
	Endpoint string
	// Method is the operation name within Endpoint.
	Method string
}

// Request is immutable by convention: trusted middleware must not rewrite its
// Route or bypass authorization policy. Data may be inspected and validated.
type Request struct {
	Route
	// Data contains application-defined arguments.
	Data uipc.Compound
}

func segment(s string) bool {
	if len(s) == 0 || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}
func validRoute(r Route) bool {
	if len(r.Endpoint) < 2 || len(r.Endpoint) > 128 || r.Endpoint[0] != '/' || len(r.Method) > 64 || !segment(r.Method) {
		return false
	}
	for _, s := range strings.Split(r.Endpoint[1:], "/") {
		if !segment(s) {
			return false
		}
	}
	return true
}

var errEnvelope = errors.New("rpc: invalid envelope")

func fields(payload []byte) (uipc.Compound, error) {
	v, e := uipc.UnmarshalPacket(payload)
	if e != nil {
		return nil, e
	}
	c, ok := v.(uipc.Compound)
	if !ok {
		return nil, errEnvelope
	}
	return c, nil
}
func encodeRequest(r Request) ([]byte, error) {
	if !validRoute(r.Route) {
		return nil, errors.New("rpc: invalid route")
	}
	return uipc.MarshalPacket(uipc.Compound{
		{Key: "rpc_version", Value: uipc.Integer(Version)},
		{Key: "endpoint", Value: uipc.String(r.Endpoint)},
		{Key: "method", Value: uipc.String(r.Method)},
		{Key: "data", Value: r.Data},
	})
}
func decodeRequest(payload []byte) (Request, error) {
	c, e := fields(payload)
	if e != nil {
		return Request{}, e
	}
	if len(c) != 4 {
		return Request{}, errEnvelope
	}
	v, _ := c.Lookup("rpc_version")
	endpoint, _ := c.Lookup("endpoint")
	method, _ := c.Lookup("method")
	data, _ := c.Lookup("data")
	ver, ok := v.(uipc.Integer)
	ep, epOK := endpoint.(uipc.String)
	m, mOK := method.(uipc.String)
	d, dOK := data.(uipc.Compound)
	r := Request{Route{string(ep), string(m)}, d}
	if !ok || ver != Version || !epOK || !mOK || !dOK || !validRoute(r.Route) {
		return Request{}, errEnvelope
	}
	return r, nil
}
