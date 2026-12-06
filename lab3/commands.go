package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Reads and executes commands from standard input.
func commandLoop(node *Node) {
	scanner := bufio.NewScanner(os.Stdin)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())

		if line == "" {
			continue
		}

		command, argument, _ := strings.Cut(line, " ")
		argument = strings.TrimSpace(argument)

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

	if err := scanner.Err(); err != nil {
		fmt.Println("error reading input:", err)
	}

	// Input has closed, but the node should keep running.
	select {}
}

// Prints a snapshot of the local routing and storage state.
func printState(node *Node) {
	// Copy topology state before printing so maintenance can continue.
	node.mu.Lock()

	self := node.SelfRef
	predecessor := node.Predecessor
	successors := slices.Clone(node.Successors)
	fingers := slices.Clone(node.FingerTable)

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

	fmt.Println("Replicas:")

	for name, replica := range node.snapshotReplicas() {
		fmt.Printf("  %s (owner %s, version %d)\n",
			name, nodeInfo(replica.Owner), replica.Version)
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

		// Skip consecutive finger entries that point to the same node.
		if sameNode(previous, finger) {
			continue
		}

		fmt.Printf("  %d: %s\n", i, nodeInfo(finger))
		previous = finger
	}
}

// Reads a local file and stores it on the node responsible for its key.
func storeFileCommand(node *Node, path string) {
	content, err := os.ReadFile(path)
	if err != nil {
		fmt.Println("StoreFile: cannot read file:", err)
		return
	}

	// Hash the filename rather than the full local path.
	filename := filepath.Base(path)
	key := hashString(filename)

	owner, err := node.Find(key)
	if err != nil {
		fmt.Println("StoreFile: could not find the owner:", err)
		return
	}

	if owner.Address == node.SelfRef.Address {
		if err := node.storeFileAndReplicate(filename, string(content)); err != nil {
			fmt.Println("StoreFile: could not store the file locally:", err)
			return
		}
	} else {
		var ack Ack

		err = node.rpcCall(
			owner.Address,
			"Chord.PutFile",
			PutFileArgs{
				Filename: filename,
				Content:  string(content),
			},
			&ack,
		)

		if err == nil && !ack.OK {
			err = fmt.Errorf("PutFile: negative ack")
		}

		if err != nil {
			fmt.Println("StoreFile: could not store the file on the owner:", err)
			return
		}
	}

	fmt.Println("Stored", filename, "on node:", nodeInfo(owner))
}

// Finds the owner of a filename and retrieves its contents.
func lookupCommand(node *Node, filename string) {
	key := hashString(filename)

	owner, err := node.Find(key)
	if err != nil {
		fmt.Println("Lookup: could not find the owner:", err)
		return
	}

	var content string
	var found bool

	if owner.Address == node.SelfRef.Address {
		content, _, found = node.loadFileWithVersion(filename)
	} else {
		var reply GetFileReply

		getErr := node.rpcCall(
			owner.Address,
			"Chord.GetFile",
			GetFileArgs{Filename: filename},
			&reply,
		)

		if getErr != nil {
			fmt.Println("Lookup: could not reach the owner:", getErr)
			return
		}

		content = reply.Content
		found = reply.Found
	}

	fmt.Println("Owner:", nodeInfo(owner))

	if !found {
		fmt.Println("File not found:", filename)
		return
	}

	fmt.Println("Content:")
	fmt.Println(content)
}

// Formats a node reference for CLI output.
func nodeInfo(ref NodeRef) string {
	host, port, err := net.SplitHostPort(ref.Address)

	if err != nil {
		return fmt.Sprintf("ID %x  address %s", ref.ID, ref.Address)
	}

	return fmt.Sprintf("ID %x  IP %s  port %s", ref.ID, host, port)
}
