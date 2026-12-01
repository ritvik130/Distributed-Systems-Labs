package main

import (
	"fmt"
	"math/big"
)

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

	node := &Node{
		SelfRef:     selfRef,
		Successors:  make([]NodeRef, 0, cfg.SuccessorCount),
		Predecessor: nil,
		FingerTable: make([]NodeRef, m+1),
		Files:       make(map[string]string),
		Config:      cfg,
		nextFinger:  0,
		rpcCall:     rpcCall,
	}

	return node, nil
}

func (n *Node) create() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.Successors = make([]NodeRef, n.Config.SuccessorCount)

	for i := range n.Successors {
		n.Successors[i] = n.SelfRef
	}

	for i := 1; i <= m; i++ {
		n.FingerTable[i] = n.SelfRef
	}
}
