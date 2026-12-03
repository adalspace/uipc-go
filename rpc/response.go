package rpc

import uipc "github.com/adalspace/uipc-go"

func encodeResponse(value uipc.Value, failure *RPCError) ([]byte, error) {
	c := uipc.Compound{{Key: "rpc_version", Value: uipc.Integer(Version)}}
	if failure != nil {
		c = append(c,
			uipc.Field{Key: "status", Value: uipc.Integer(failure.Status)},
			uipc.Field{Key: "error", Value: uipc.Compound{
				{Key: "code", Value: uipc.String(failure.Code)},
				{Key: "message", Value: uipc.String(failure.Message)},
			}},
		)
	} else {
		if value == nil {
			value = uipc.Compound{}
		}
		c = append(c, uipc.Field{Key: "status", Value: uipc.Integer(OK)}, uipc.Field{Key: "data", Value: value})
	}
	return uipc.MarshalPacket(c)
}
func decodeResponse(payload []byte) (uipc.Value, *RPCError, error) {
	c, e := fields(payload)
	if e != nil {
		return nil, nil, e
	}
	if len(c) != 3 {
		return nil, nil, errEnvelope
	}
	v, _ := c.Lookup("rpc_version")
	s, _ := c.Lookup("status")
	ver, vOK := v.(uipc.Integer)
	status, sOK := s.(uipc.Integer)
	if !vOK || ver != Version || !sOK || Status(status).Code() == "" {
		return nil, nil, errEnvelope
	}
	if Status(status) == OK {
		d, ok := c.Lookup("data")
		if !ok {
			return nil, nil, errEnvelope
		}
		return d, nil, nil
	}
	ev, _ := c.Lookup("error")
	ec, ok := ev.(uipc.Compound)
	if !ok || len(ec) != 2 {
		return nil, nil, errEnvelope
	}
	code, _ := ec.Lookup("code")
	message, _ := ec.Lookup("message")
	cs, cOK := code.(uipc.String)
	ms, mOK := message.(uipc.String)
	re := &RPCError{Status(status), string(cs), string(ms)}
	if !cOK || !mOK || !validError(re) {
		return nil, nil, errEnvelope
	}
	return nil, re, nil
}
