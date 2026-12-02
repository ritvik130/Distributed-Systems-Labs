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

	nextFinger int

	mu      sync.Mutex // Protects topology state.
	filesMu sync.Mutex // Protects local file storage.

	rpcCall RPCFunc
}
