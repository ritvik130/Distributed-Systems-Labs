package main

import (
	"fmt"
	"math/big"
)

func (n *Node) closestPrecedingNode(id *big.Int) NodeRef {
	for i := m; i > 0; i-- {
		ref := n.FingerTable[i]

		if ref.ID != nil && between(ref.ID, n.SelfRef.ID, id, false) {
			return ref
		}
	}

	return n.Successors[0]
}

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

	if between(id, n.SelfRef.ID, successor.ID, true) {
		reply.Found = true
		reply.Node = successor
	} else {
		reply.Found = false
		reply.Node = n.closestPrecedingNode(id)
	}

	return reply, nil
}

func (n *Node) find(id *big.Int, startAddress string) (NodeRef, error) {
	currentAddress := startAddress

	args := FindSuccessorArgs{
		ID: id,
	}

	for i := 0; i < m; i++ {
		var reply FindSuccessorReply
		var err error

		if currentAddress == n.SelfRef.Address {
			reply, err = n.findSuccessor(id)
		} else {
			err = n.rpcCall(
				currentAddress,
				"Chord.FindSuccessor",
				args,
				&reply,
			)
		}

		if err != nil {
			return NodeRef{}, fmt.Errorf("Error in RPC")
		}

		if reply.Found == true {
			return reply.Node, nil
		}
		currentAddress = reply.Node.Address

	}

	return NodeRef{}, fmt.Errorf("Max steps reached!")

}

func (n *Node) Find(id *big.Int) (NodeRef, error) {
	return n.find(id, n.SelfRef.Address)
}

func (n *Node) join(bootstrapAddress string) error {
	successor, err := n.find(n.SelfRef.ID, bootstrapAddress)

	if err != nil {
		return err
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	n.Successors = append(n.Successors, successor)

	for i := 1; i <= m; i++ {
		n.FingerTable[i] = successor
	}

	return nil
}
