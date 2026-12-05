package main

import (
	"os"
	"sync"
)

// Holds the local state of a Chord node.
type Node struct {
	SelfRef     NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	FingerTable []NodeRef

	Files    map[string]string
	Versions map[string]uint64
	Replicas map[string]ReplicaFile

	StorageDir        string
	PrimaryStorageDir string
	ReplicaStorageDir string

	PrimaryRoot *os.Root
	ReplicaRoot *os.Root

	Config Config

	nextFinger int

	mu      sync.Mutex
	filesMu sync.Mutex

	rpcCall RPCFunc
}
