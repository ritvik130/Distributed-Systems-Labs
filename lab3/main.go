package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

func printState(node *Node) {
	node.mu.Lock()
	self := node.SelfRef

	var predecessor *NodeRef
	if node.Predecessor != nil {
		predCopy := *node.Predecessor
		predecessor = &predCopy
	}

	successors := make([]NodeRef, len(node.Successors))
	copy(successors, node.Successors)

	fingers := make([]NodeRef, len(node.FingerTable))
	copy(fingers, node.FingerTable)
	node.mu.Unlock()

	fmt.Println("Node:", nodeInfo(self))

	if predecessor == nil {
		fmt.Println("Predecessor: none")
	} else {
		fmt.Println("Predecessor:", nodeInfo(*predecessor))
	}

	fmt.Println("Stored files:")
	for _, name := range node.fileNames() {
		fmt.Printf("  %s (key %x)\n", name, hashString(name))
	}

	fmt.Println("Successors:")
	for i, successor := range successors {
		fmt.Printf("  %d: %s\n", i+1, nodeInfo(successor))
	}

	fmt.Println("Fingers:")
	var previous NodeRef
	for i := 1; i < len(fingers); i++ {
		finger := fingers[i]

		if finger.ID == nil {
			continue
		}

		if previous.ID != nil && finger.ID.Cmp(previous.ID) == 0 {
			continue
		}

		fmt.Printf("  %d: %s\n", i, nodeInfo(finger))
		previous = finger
	}
}

func commandLoop(node *Node) {
	scanner := bufio.NewScanner(os.Stdin)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())

		if line == "" {
			continue
		}

		parts := strings.SplitN(line, " ", 2)
		command := parts[0]
		argument := ""
		if len(parts) == 2 {
			argument = strings.TrimSpace(parts[1])
		}

		switch command {
		case "PrintState":
			printState(node)
		case "StoreFile":
			if argument == "" {
				fmt.Println("usage: StoreFile <path>")
			} else {
				storeFileCommand(node, argument)
			}
		case "Lookup":
			if argument == "" {
				fmt.Println("usage: Lookup <filename>")
			} else {
				lookupCommand(node, argument)
			}
		default:
			fmt.Println("unknown command:", command)
		}
	}

	// Input has closed, but the node should keep running.
	select {}
}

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

	listener, err := listen(cfg.Address)
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}

	go acceptLoop(listener, node)

	if cfg.JoinAddress == "" {
		node.create()
	} else {
		err = node.join(cfg.JoinAddress)
		if err != nil {
			fmt.Println("error: could not join ring:", err)
			os.Exit(1)
		}
	}

	node.startMaintenance()

	commandLoop(node)
}