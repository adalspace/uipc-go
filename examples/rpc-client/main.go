package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	uipc "github.com/adalspace/uipc-go"
	"github.com/adalspace/uipc-go/rpc"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	path := flag.String("socket", "/tmp/uipc-rpc-demo/rpc.sock", "Unix socket path")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := rpc.DialContext(ctx, *path)
	if err != nil {
		return err
	}
	defer client.Close()
	for _, route := range []rpc.Route{{Endpoint: "/health", Method: "get"}, {Endpoint: "/echo", Method: "send"}} {
		value, err := client.Call(ctx, route.Endpoint, route.Method, uipc.Compound{{Key: "text", Value: uipc.String("hello")}})
		if err != nil {
			return err
		}
		text, err := uipc.FormatPacket(value)
		if err != nil {
			return err
		}
		fmt.Println(text)
	}
	return nil
}
