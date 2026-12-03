package rpc_test

import (
	"context"
	"fmt"

	uipc "github.com/adalspace/uipc-go"
	"github.com/adalspace/uipc-go/rpc"
)

func ExampleRouter() {
	r := rpc.NewRouter()
	err := r.Handle("/health", "get", func(context.Context, *uipc.Conn, rpc.Request) (uipc.Value, error) { return uipc.String("running"), nil })
	fmt.Println(err)
	// Output: <nil>
}
