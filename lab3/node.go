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

	mu      sync.Mutex
	filesMu sync.Mutex

	// RPC implementation used for communication with other nodes.
	rpcCall RPCFunc
}
