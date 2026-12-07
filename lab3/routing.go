package main

import (
	"fmt"
	"math/big"
)

// Finds the node responsible for the requested ID.
func (n *Node) Find(target *big.Int) (NodeRef, error) {
	if target == nil || target.Sign() < 0 || target.BitLen() > m {
		return NodeRef{}, fmt.Errorf("invalid target ID")
	}

	if target.Cmp(n.SelfRef.ID) == 0 {
		return n.SelfRef, nil
	}

	predecessor := n.getPredecessor()

	if predecessor.HasPredecessor &&
		predecessor.Node.ID != nil &&
		between(target, predecessor.Node.ID, n.SelfRef.ID, true) {
		return n.SelfRef, nil
	}

	closest, err := n.kademliaLookup(target)
	if err != nil {
		return NodeRef{}, err
	}

	return n.ringOwner(target, closest)
}

// Joins an existing ring through a bootstrap node.
func (n *Node) join(bootstrapAddress string) error {
	args := FindNodeArgs{
		Target: n.SelfRef.ID,
		Sender: n.SelfRef,
	}

	var reply FindNodeReply

	err := n.rpcCall(
		bootstrapAddress,
		"Kademlia.FindNode",
		args,
		&reply,
	)

	if err != nil {
		return err
	}

	if reply.Node.ID == nil || reply.Node.Address == "" ||
		reply.Node.ID.Sign() < 0 || reply.Node.ID.BitLen() > m {
		return fmt.Errorf("invalid bootstrap node")
	}

	successor, err := n.ringOwner(n.SelfRef.ID, reply.Node)
	if err != nil {
		return err
	}

	if successor.ID.Cmp(n.SelfRef.ID) == 0 {
		return fmt.Errorf("node ID already exists in the ring")
	}

	n.mu.Lock()
	n.Successors = append(n.Successors, successor)
	n.mu.Unlock()

	n.rememberContact(reply.Node)
	n.rememberContact(successor)

	return nil
}
