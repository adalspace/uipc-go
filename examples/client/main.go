// A line-oriented client compatible with the reference C/C++ echo server.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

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
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 4096), 1024*1024)
	for scanner.Scan() {
		if scanner.Text() == "exit" {
			break
		}
		if err := exchange(path, scanner.Text()); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func exchange(path, text string) error {
	data, err := uipc.MarshalPacket(uipc.Compound{{Key: "message", Value: uipc.String(text)}})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := uipc.DialContext(ctx, path)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	response, err := conn.RoundTrip(uipc.NewRequest(data))
	if err != nil {
		return err
	}
	root, err := response.Packet()
	if err != nil {
		return err
	}
	compound, ok := root.(uipc.Compound)
	if !ok {
		return fmt.Errorf("expected compound response")
	}
	value, ok := compound.Lookup("message")
	if !ok {
		return fmt.Errorf("response has no message")
	}
	message, ok := value.(uipc.String)
	if !ok {
		return fmt.Errorf("response message is not a string")
	}
	fmt.Println(string(message))
	return nil
}
