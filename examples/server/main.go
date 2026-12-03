// An echo server compatible with the reference C/C++ client.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/adalspace/uipc-go"
)

func main() {
	path := flag.String("socket", "/tmp/uipc.socket", "Unix socket path")
	flag.Parse()
	if err := run(*path); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run(path string) error {
	server, err := uipc.Listen(path)
	if err != nil {
		return err
	}
	defer server.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Printf("listening on %s", server.Addr())
	err = server.Serve(ctx, func(_ context.Context, _ *uipc.Conn, request uipc.Message) (*uipc.Message, error) {
		response := request.Response(request.Payload)
		return &response, nil
	})
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
