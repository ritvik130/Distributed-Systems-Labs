package main

import (
	"fmt"
	"net"
	"os"
)

// Initializes the node and starts its server, maintenance and CLI.
func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}

	node, err := NewNode(cfg, call)
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}

	// Bind the listener before starting the ring.
	listener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}

	// Initialize routing state before accepting requests.
	if cfg.JoinAddress == "" {
		node.create()
	} else {
		err = node.join(cfg.JoinAddress)
		if err != nil {
			listener.Close()
			fmt.Println("error: could not join ring:", err)
			os.Exit(1)
		}
	}

	go rpcServer(listener, node)

	node.startMaintenance()

	commandLoop(node)
}
