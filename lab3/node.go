package main

import "sync"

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

	rpcCall RPCFunc
}
