package main

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
)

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
		err = putFile(owner.Address, filename, string(content))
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
		content, found = node.loadFile(filename)
	} else {
		reply, getErr := getFile(owner.Address, filename)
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
