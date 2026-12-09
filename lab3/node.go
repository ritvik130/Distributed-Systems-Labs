package main

import (
	"os"
	"sync"
)

// Holds the local state of a Chord node.
type Node struct {
	SelfRef        NodeRef
	Successors     []NodeRef
	Predecessor    *NodeRef
	KBuckets       [m][]NodeRef
	bucketRevision [m]uint64

	Files    map[string]StoredFile
	Replicas map[string]ReplicaFile

	StorageDir        string
	PrimaryStorageDir string
	ReplicaStorageDir string

	PrimaryRoot *os.Root
	ReplicaRoot *os.Root

	Config Config

	mu      sync.Mutex
	filesMu sync.Mutex

	rpcCall    RPCFunc
	nextBucket int
}
