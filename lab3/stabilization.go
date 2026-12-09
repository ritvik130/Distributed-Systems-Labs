package main

import (
	"crypto/rand"
	"fmt"
	"math/big"
	"time"
)

// Returns a snapshot of the current predecessor.
func (n *Node) getPredecessor() GetPredecessorReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	var reply GetPredecessorReply

	if n.Predecessor == nil {
		reply.HasPredecessor = false
		reply.Node = NodeRef{}
	} else {
		reply.HasPredecessor = true
		reply.Node = *n.Predecessor
	}

	return reply
}

// Returns a copy of the successor list.
func (n *Node) getSuccessors() []NodeRef {
	n.mu.Lock()
	defer n.mu.Unlock()

	successors := make([]NodeRef, len(n.Successors))
	copy(successors, n.Successors)

	return successors
}

// Accepts a candidate if it is a better predecessor.
func (n *Node) notify(candidate NodeRef) error {
	if candidate.ID == nil {
		return fmt.Errorf("invalid ID")
	}

	if candidate.ID.Cmp(n.SelfRef.ID) == 0 {
		return nil
	}

	n.mu.Lock()

	if n.Predecessor == nil ||
		between(candidate.ID, n.Predecessor.ID, n.SelfRef.ID, false) {

		n.Predecessor = &candidate

		n.mu.Unlock()
		return nil
	}

	n.mu.Unlock()
	return nil
}

// Maintains the successor list and repairs it after node joins or failures.
func (n *Node) stabilize() {
	successors := n.getSuccessors()

	var successor NodeRef
	var reply GetPredecessorReply

	// Find the first available successor.
	for len(successors) > 0 {
		successor = successors[0]

		if successor.Address == n.SelfRef.Address {
			reply = n.getPredecessor()
			break
		}

		reply = GetPredecessorReply{}

		err := n.rpcCall(
			successor.Address,
			"Chord.GetPredecessor",
			Empty{},
			&reply,
		)

		if err == nil {
			break
		}

		successors = successors[1:]
	}

	// Retry during the next stabilization if no successor is reachable.
	if len(successors) == 0 {
		return
	}

	// Check if there is a closer successor.
	if reply.HasPredecessor &&
		between(reply.Node.ID, n.SelfRef.ID, successor.ID, false) {

		var ack Ack

		err := n.rpcCall(
			reply.Node.Address,
			"Chord.Ping",
			Empty{},
			&ack,
		)

		if err == nil && ack.OK {
			successor = reply.Node
		}
	}

	// Refresh the backup successors using the selected successor's list.
	if successor.Address != n.SelfRef.Address {
		var listReply GetSuccessorsReply

		err := n.rpcCall(
			successor.Address,
			"Chord.GetSuccessors",
			Empty{},
			&listReply,
		)

		if err == nil && len(listReply.Successors) > 0 {
			successors = listReply.Successors
		}
	}

	// Update the local successor list.
	n.mu.Lock()
	n.Successors = n.buildSuccessorList(successor, successors)
	n.mu.Unlock()

	if successor.Address == n.SelfRef.Address {
		return
	}

	n.rememberContact(successor)

	// Notify the successor that we may be its predecessor.
	var ack Ack

	n.rpcCall(
		successor.Address,
		"Chord.Notify",
		NotifyArgs{Node: n.SelfRef},
		&ack,
	)
}

// Builds a successor list without duplicates, limited to the configured size.
func (n *Node) buildSuccessorList(successor NodeRef, others []NodeRef) []NodeRef {
	result := []NodeRef{successor}

	if successor.Address == n.SelfRef.Address {
		return result
	}

	seen := map[string]bool{successor.Address: true}

	for _, ref := range others {
		if len(result) >= n.Config.SuccessorCount {
			break
		}

		if seen[ref.Address] {
			continue
		}

		seen[ref.Address] = true
		result = append(result, ref)

		// Stop once we have completed a full circle.
		if ref.Address == n.SelfRef.Address {
			break
		}
	}

	return result
}

// Checks whether the current predecessor is still reachable.
func (n *Node) checkPredecessor() {
	n.mu.Lock()
	predecessor := n.Predecessor
	n.mu.Unlock()

	if predecessor == nil || n.rpcCall == nil {
		return
	}

	var ack Ack
	err := n.rpcCall(predecessor.Address, "Chord.Ping", Empty{}, &ack)
	if err != nil || !ack.OK {
		n.mu.Lock()
		if n.Predecessor == predecessor {
			n.Predecessor = nil
		}
		n.mu.Unlock()
	}
}

// Refreshes one non-empty k-bucket per call.
func (n *Node) refreshBuckets() {
	n.mu.Lock()

	// -1 means that no non-empty bucket has been found yet.
	index := -1

	// Search for the next non-empty bucket in round-robin order.
	for i := 0; i < m; i++ {
		current := (n.nextBucket + i) % m

		if len(n.KBuckets[current]) > 0 {
			index = current

			n.nextBucket = (current + 1) % m
			break
		}
	}

	n.mu.Unlock()

	if index == -1 {
		return
	}

	// Calculate the minimum XOR distance of the selected bucket: 2^index.
	lower := new(big.Int).Exp(big.NewInt(2), big.NewInt(int64(index)), nil)

	// Generate a random offset between 0 and lower - 1.
	offset, err := rand.Int(rand.Reader, lower)
	if err != nil {
		return
	}

	// Select a random distance within the bucket's range.
	distance := new(big.Int).Add(lower, offset)

	// XOR(selfID, target) equals the selected distance.
	target := xorDistance(n.SelfRef.ID, distance)

	// We do not need the returned node, only the routing table updates.
	n.kademliaLookup(target)
}

// Executes a task periodically without overlapping its invocations.
func runPeriodic(interval time.Duration, task func()) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for range ticker.C {
		task()
	}
}

// Starts the five independent maintenance goroutines.
func (n *Node) startMaintenance() {
	go runPeriodic(n.Config.StabilizeInterval, n.stabilize)
	go runPeriodic(n.Config.FixFingersInterval, n.refreshBuckets)
	go runPeriodic(n.Config.CheckPredInterval, n.checkPredecessor)
	go runPeriodic(n.Config.StabilizeInterval, n.migrateFiles)
	go runPeriodic(n.Config.StabilizeInterval, n.repairStorage)
}
