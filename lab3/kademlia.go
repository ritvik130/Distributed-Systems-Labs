package main

import (
	"fmt"
	"math/big"
	"sort"
	"sync"
)

const alpha = 3

// Finds the closest reachable node using XOR-based routing.
func (n *Node) kademliaLookup(target *big.Int) (NodeRef, error) {
	if target == nil || target.Sign() < 0 || target.BitLen() > m {
		return NodeRef{}, fmt.Errorf("invalid target ID")
	}

	candidates := make(map[string]NodeRef)
	queried := make(map[string]bool)

	best := n.SelfRef

	// Add a previously unknown contact.
	addCandidate := func(ref NodeRef) {
		if ref.ID == nil || ref.Address == "" ||
			ref.ID.Sign() < 0 || ref.ID.BitLen() > m {
			return
		}

		if ref.Address == n.SelfRef.Address ||
			ref.ID.Cmp(n.SelfRef.ID) == 0 {
			return
		}

		if _, exists := candidates[ref.Address]; exists || queried[ref.Address] {
			return
		}

		candidates[ref.Address] = ref
	}

	// Start with contacts from the local routing table.
	for _, ref := range n.closestContacts(target) {
		addCandidate(ref)
	}

	if len(candidates) > 0 && n.rpcCall == nil {
		return NodeRef{}, fmt.Errorf("RPC transport unavailable")
	}

	for {
		// Sort candidates by their distance to the target.
		var shortlist []NodeRef

		for _, ref := range candidates {
			shortlist = append(shortlist, ref)
		}

		compare := func(i, j int) bool {
			a := xorDistance(shortlist[i].ID, target)
			b := xorDistance(shortlist[j].ID, target)

			return a.Cmp(b) < 0
		}

		sort.Slice(shortlist, compare)

		if len(shortlist) > k {
			shortlist = shortlist[:k]
		}

		// Select up to alpha unqueried contacts.
		var batch []NodeRef

		for _, ref := range shortlist {
			if queried[ref.Address] {
				continue
			}

			queried[ref.Address] = true
			batch = append(batch, ref)

			if len(batch) == alpha {
				break
			}
		}

		if len(batch) == 0 {
			return best, nil
		}

		results := n.queryContacts(target, batch)

		// Process the results of the current lookup round.
		for _, result := range results {
			if result.err != nil ||
				!sameNode(result.reply.Node, result.contact) {
				delete(candidates, result.contact.Address)
				continue
			}

			n.rememberContact(result.reply.Node)

			distance := xorDistance(result.reply.Node.ID, target)
			bestDistance := xorDistance(best.ID, target)

			if distance.Cmp(bestDistance) < 0 {
				best = result.reply.Node
			}

			for _, ref := range result.reply.Contacts {
				addCandidate(ref)
			}
		}
	}
}

// Queries the selected contacts concurrently.
func (n *Node) queryContacts(target *big.Int, batch []NodeRef) []lookupResult {
	results := make([]lookupResult, len(batch))

	args := FindNodeArgs{
		Target: target,
		Sender: n.SelfRef,
	}

	var wg sync.WaitGroup

	query := func(i int, contact NodeRef) {
		defer wg.Done()

		var reply FindNodeReply

		err := n.rpcCall(
			contact.Address,
			"Kademlia.FindNode",
			args,
			&reply,
		)

		results[i] = lookupResult{
			contact: contact,
			reply:   reply,
			err:     err,
		}
	}

	for i, contact := range batch {
		wg.Add(1)
		go query(i, contact)
	}

	wg.Wait()

	return results
}

// Finds the Chord owner starting from a nearby node.
func (n *Node) ringOwner(target *big.Int, start NodeRef) (NodeRef, error) {
	if target.Cmp(start.ID) == 0 {
		return start, nil
	}

	current := start
	visited := make(map[string]bool)

	// Search backwards if the target is before the starting node.
	if target.Cmp(start.ID) < 0 {
		for !visited[current.Address] {
			visited[current.Address] = true

			var reply GetPredecessorReply
			var err error

			if current.Address == n.SelfRef.Address {
				reply = n.getPredecessor()
			} else {
				err = n.rpcCall(
					current.Address,
					"Chord.GetPredecessor",
					Empty{},
					&reply,
				)
			}

			if err != nil || !reply.HasPredecessor ||
				reply.Node.ID == nil {
				break
			}

			predecessor := reply.Node

			if between(target, predecessor.ID, current.ID, true) {
				return current, nil
			}

			current = predecessor
		}
	}

	// Search clockwise if the backward search did not succeed.
	current = start
	visited = make(map[string]bool)

	for !visited[current.Address] {
		visited[current.Address] = true

		var successors []NodeRef

		if current.Address == n.SelfRef.Address {
			successors = n.getSuccessors()
		} else {
			var reply GetSuccessorsReply

			err := n.rpcCall(
				current.Address,
				"Chord.GetSuccessors",
				Empty{},
				&reply,
			)

			if err != nil {
				return NodeRef{}, err
			}

			successors = reply.Successors
		}

		if len(successors) == 0 || successors[0].ID == nil {
			return NodeRef{}, fmt.Errorf("no successors available")
		}

		successor := successors[0]

		if between(target, current.ID, successor.ID, true) {
			return successor, nil
		}

		current = successor
	}

	return NodeRef{}, fmt.Errorf("ring lookup failed")
}
