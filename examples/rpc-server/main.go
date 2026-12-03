// Run with a socket path inside a private directory; see RPC.md.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	uipc "github.com/adalspace/uipc-go"
	"github.com/adalspace/uipc-go/rpc"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	path := flag.String("socket", "/tmp/uipc-rpc-demo/rpc.sock", "Unix socket path in a private directory")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	router := rpc.NewRouter()
	if err := router.Handle("/health", "get", func(context.Context, *uipc.Conn, rpc.Request) (uipc.Value, error) {
		return uipc.Compound{{Key: "state", Value: uipc.String("running")}}, nil
	}); err != nil {
		return err
	}
	if err := router.Handle("/echo", "send", func(_ context.Context, _ *uipc.Conn, req rpc.Request) (uipc.Value, error) { return req.Data, nil }); err != nil {
		return err
	}
	server, err := uipc.Listen(*path)
	if err != nil {
		return err
	}
	defer server.Close()
	if err = server.Serve(ctx, router.ServeUIPC); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}
