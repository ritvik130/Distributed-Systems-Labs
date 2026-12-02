package main

import (
	"fmt"
	"math/big"
)

// Returns the best preceding node or falls back to the immediate successor.
func (n *Node) closestPrecedingNode(id *big.Int) NodeRef {
	candidates := n.routingCandidates(id)

	if len(candidates) > 0 {
		return candidates[0]
	}

	return n.Successors[0]
}

// Collects possible routing hops from the finger table and successor list.
func (n *Node) routingCandidates(id *big.Int) []NodeRef {
	var candidates []NodeRef
	seen := make(map[string]bool)

	// Avoid adding the same node more than once.
	add := func(ref NodeRef) {
		if !seen[ref.Address] {
			candidates = append(candidates, ref)
			seen[ref.Address] = true
		}
	}

	// Prefer shortcuts from the finger table.
	for i := m; i > 0; i-- {
		ref := n.FingerTable[i]

		if ref.ID != nil &&
			between(ref.ID, n.SelfRef.ID, id, false) {
			add(ref)
		}
	}

	// Include successors as alternative routing hops.
	for _, ref := range n.Successors {
		if ref.ID != nil &&
			between(ref.ID, n.SelfRef.ID, id, false) {
			add(ref)
		}
	}

	return candidates
}

// Returns the owner of the ID or suggests nodes to continue the lookup.
func (n *Node) findSuccessor(id *big.Int) (FindSuccessorReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := FindSuccessorReply{}

	if len(n.Successors) == 0 {
		return reply, fmt.Errorf("no successors available")
	}

	successor := n.Successors[0]

	if id == nil || successor.ID == nil {
		return reply, fmt.Errorf("invalid ID")
	}

	// Check if the immediate successor owns the requested ID.
	if between(id, n.SelfRef.ID, successor.ID, true) {
		reply.Found = true
		reply.Node = successor

		return reply, nil
	}

	// Return the preferred hop and its alternatives.
	candidates := n.routingCandidates(id)

	if len(candidates) == 0 {
		reply.Node = successor
	} else {
		reply.Node = candidates[0]
		reply.Candidates = candidates[1:]
	}

	return reply, nil
}

// Performs an iterative lookup starting from the given address.
func (n *Node) find(id *big.Int, startAddress string) (NodeRef, error) {
	pending := []string{startAddress}
	visited := make(map[string]bool)

	args := FindSuccessorArgs{ID: id}

	for steps := 0; len(pending) > 0 && steps < m; {
		address := pending[0]
		pending = pending[1:]

		// Avoid routing loops and repeated attempts.
		if visited[address] {
			continue
		}

		visited[address] = true
		steps++

		var reply FindSuccessorReply
		var err error

		// Use a local call when querying our own node.
		if address == n.SelfRef.Address {
			reply, err = n.findSuccessor(id)
		} else {
			err = n.rpcCall(
				address,
				"Chord.FindSuccessor",
				args,
				&reply,
			)
		}

		// Try another candidate if the current node is unreachable.
		if err != nil {
			continue
		}

		if reply.Found {
			return reply.Node, nil
		}

		// Collect the next hop and its alternatives.
		next := []string{reply.Node.Address}

		for _, ref := range reply.Candidates {
			next = append(next, ref.Address)
		}

		// Prioritize new routing information while keeping older alternatives.
		pending = append(next, pending...)
	}

	return NodeRef{}, fmt.Errorf("lookup failed: no available route")
}

// Starts a lookup from the local node.
func (n *Node) Find(id *big.Int) (NodeRef, error) {
	return n.find(id, n.SelfRef.Address)
}

// Joins an existing ring through a bootstrap node.
func (n *Node) join(bootstrapAddress string) error {
	successor, err := n.find(n.SelfRef.ID, bootstrapAddress)

	if err != nil {
		return err
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	n.Successors = append(n.Successors, successor)

	// Initialize fingers until periodic maintenance updates them.
	for i := 1; i <= m; i++ {
		n.FingerTable[i] = successor
	}

	return nil
}
