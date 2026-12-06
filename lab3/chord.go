package main

import (
	"fmt"
	"math/big"
	"os"
	"path/filepath"
)

// Initializes a node with its identifier, configuration and local state.
func NewNode(cfg Config, rpcCall RPCFunc) (*Node, error) {
	var id *big.Int

	if cfg.IDOverride == "" {
		id = hashString(cfg.Address)
	} else {
		var ok bool
		id, ok = new(big.Int).SetString(cfg.IDOverride, 16)
		if !ok {
			return nil, fmt.Errorf("invalid ID override")
		}
	}

	if id.Sign() < 0 || id.Cmp(hashMod) >= 0 {
		return nil, fmt.Errorf("ID out of bounds")
	}

	selfRef := NodeRef{
		Address: cfg.Address,
		ID:      id,
	}
	// Give each node its own default persistent directory.
	storageDir := cfg.StorageRoot
	if storageDir == "" {
		storageDir = filepath.Join("files", fmt.Sprintf("%040x", hashString(cfg.Address+"/"+id.Text(16))))
	}

	storageDir, err := filepath.Abs(storageDir)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve storage directory: %w", err)
	}

	primaryDir := filepath.Join(storageDir, "primary")
	replicaDir := filepath.Join(storageDir, "replicas")

	if err := os.MkdirAll(primaryDir, 0700); err != nil {
		return nil, fmt.Errorf("failed to create primary storage directory: %w", err)
	}
	if err := os.MkdirAll(replicaDir, 0700); err != nil {
		return nil, fmt.Errorf("failed to create replica storage directory: %w", err)
	}

	primaryRoot, err := os.OpenRoot(primaryDir)
	if err != nil {
		return nil, fmt.Errorf("failed to open primary storage: %w", err)
	}

	replicaRoot, err := os.OpenRoot(replicaDir)
	if err != nil {
		primaryRoot.Close()
		return nil, fmt.Errorf("failed to open replica storage: %w", err)
	}

	node := &Node{
		SelfRef:           selfRef,
		Successors:        make([]NodeRef, 0, cfg.SuccessorCount),
		Predecessor:       nil,
		FingerTable:       make([]NodeRef, m+1),
		Files:             make(map[string]string),
		Versions:          make(map[string]uint64),
		Replicas:          make(map[string]ReplicaFile),
		StorageDir:        storageDir,
		PrimaryStorageDir: primaryDir,
		ReplicaStorageDir: replicaDir,
		PrimaryRoot:       primaryRoot,
		ReplicaRoot:       replicaRoot,
		Config:            cfg,
		nextFinger:        0,
		rpcCall:           rpcCall,
	}

	err = node.loadStorageFromDisk()
	if err != nil {
		node.PrimaryRoot.Close()
		node.ReplicaRoot.Close()
		return nil, fmt.Errorf("failed to recover primary storage: %w", err)
	}
	err = node.loadReplicasFromDisk()
	if err != nil {
		node.PrimaryRoot.Close()
		node.ReplicaRoot.Close()
		return nil, fmt.Errorf("failed to recover replica storage: %w", err)
	}
	return node, nil
}

// Creates a new ring containing only the local node.
func (n *Node) create() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.Successors = make([]NodeRef, n.Config.SuccessorCount)

	// Initially, all successors and fingers point to the local node.
	for i := range n.Successors {
		n.Successors[i] = n.SelfRef
	}

	for i := 1; i <= m; i++ {
		n.FingerTable[i] = n.SelfRef
	}
}
