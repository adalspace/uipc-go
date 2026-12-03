package uipc_test

import (
	"fmt"

	"github.com/adalspace/uipc-go"
)

func ExampleMarshalPacket() {
	root := uipc.Compound{
		{Key: "message", Value: uipc.String("hello")},
		{Key: "numbers", Value: uipc.Array{uipc.Integer(42), uipc.Integer(-1)}},
	}
	data, err := uipc.MarshalPacket(root)
	if err != nil {
		panic(err)
	}
	decoded, err := uipc.UnmarshalPacket(data)
	if err != nil {
		panic(err)
	}
	text, err := uipc.FormatPacket(decoded)
	if err != nil {
		panic(err)
	}
	fmt.Println(text)
	// Output: {"message":"hello","numbers":[42,-1]}
}
