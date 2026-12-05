package main

import (
	"fmt"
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

// Refreshes one finger table entry per call.
func (n *Node) fixFingers() {
	// Only the fixFingers maintenance goroutine accesses nextFinger.
	n.nextFinger++

	if n.nextFinger > m {
		n.nextFinger = 1
	}

	id := jump(n.SelfRef.ID, n.nextFinger)

	successor, err := n.Find(id)

	if err != nil {
		return
	}

	n.mu.Lock()
	n.FingerTable[n.nextFinger] = successor
	n.mu.Unlock()
}

// Checks whether the current predecessor is still reachable.
func (n *Node) checkPredecessor() {
	n.mu.Lock()
	if n.Predecessor == nil {
		n.mu.Unlock()
		return
	}
	predecessor := *n.Predecessor
	n.mu.Unlock()

	if n.rpcCall == nil {
		return
	}
	var ack Ack
	err := n.rpcCall(predecessor.Address, "Chord.Ping", Empty{}, &ack)
	if err == nil && ack.OK {
		return
	}

	n.mu.Lock()
	failed := n.Predecessor != nil && sameNode(*n.Predecessor, predecessor)
	if failed {
		n.Predecessor = nil
	}
	n.mu.Unlock()

	// Replicas of the failed predecessor are now candidates for promotion.
	if failed {
		n.promoteReplicas(predecessor)
	}
}

// Executes a task periodically without overlapping its invocations.
func runPeriodic(interval time.Duration, task func()) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for range ticker.C {
		task()
	}
}

// Starts the four independent Chord maintenance goroutines.
func (n *Node) startMaintenance() {
	go runPeriodic(n.Config.StabilizeInterval, n.stabilize)
	go runPeriodic(n.Config.FixFingersInterval, n.fixFingers)
	go runPeriodic(n.Config.CheckPredInterval, n.checkPredecessor)
	go runPeriodic(n.Config.StabilizeInterval, n.migrateFiles)
	go runPeriodic(n.Config.StabilizeInterval, n.repairStorage)
}
