package main

import "sync"

// Holds the local state of a Chord node.
type Node struct {
	SelfRef     NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	FingerTable []NodeRef

	Files map[string]string

	Config Config

	// Accessed only by the fixFingers maintenance goroutine.
	nextFinger int

	mu      sync.Mutex // Protects topology state.
	filesMu sync.Mutex // Protects local file storage.

	// RPC implementation used for communication with other nodes.
	rpcCall RPCFunc
}
