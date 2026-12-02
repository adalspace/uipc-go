package main

import (
	"net"
)

func main() {
	socket, err := net.Listen("unix", "/tmp/mysocket.sock")
	if err != nil {
		panic(err)
	}

	socket.Close()
}
