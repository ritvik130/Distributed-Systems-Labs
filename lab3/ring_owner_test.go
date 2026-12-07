package main

import (
	"fmt"
	"math/big"
	"testing"
)

func TestRingOwner(t *testing.T) {
	ids := []int64{4, 12, 21, 32, 45, 56}

	nodes := make(map[int64]*Node)
	byAddress := make(map[string]*Node)

	for _, id := range ids {
		n := &Node{
			SelfRef: NodeRef{
				Address: fmt.Sprintf("node%d", id),
				ID:      big.NewInt(id),
			},
		}

		nodes[id] = n
		byAddress[n.SelfRef.Address] = n
	}

	// Connect the nodes into a Chord ring.
	for i, id := range ids {
		n := nodes[id]

		predecessor := ids[(i+len(ids)-1)%len(ids)]
		successor := ids[(i+1)%len(ids)]

		n.Predecessor = &nodes[predecessor].SelfRef
		n.Successors = []NodeRef{nodes[successor].SelfRef}
	}

	rpc := func(address, method string, request, reply any) error {
		node, exists := byAddress[address]

		if !exists {
			return fmt.Errorf("node unavailable")
		}

		switch method {
		case "Chord.GetPredecessor":
			*reply.(*GetPredecessorReply) = node.getPredecessor()

		case "Chord.GetSuccessors":
			reply.(*GetSuccessorsReply).Successors = node.getSuccessors()

		default:
			return fmt.Errorf("unexpected RPC method: %s", method)
		}

		return nil
	}

	for _, n := range nodes {
		n.rpcCall = rpc
	}

	tests := []struct {
		name   string
		start  int64
		target int64
		want   int64
	}{
		{"forward", 21, 26, 32},
		{"forward_multiple", 32, 50, 56},
		{"backward", 32, 26, 32},
		{"backward_multiple", 45, 19, 21},
		{"exact_match", 21, 21, 21},
		{"forward_wrap", 56, 60, 4},
		{"backward_wrap", 4, 0, 4},
		{"local_owner", 56, 3, 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := nodes[4].ringOwner(
				big.NewInt(tt.target),
				nodes[tt.start].SelfRef,
			)

			if err != nil {
				t.Fatal(err)
			}

			if !sameNode(got, nodes[tt.want].SelfRef) {
				t.Fatalf("expected node%d, got %v", tt.want, got)
			}
		})
	}

	t.Run("missing_predecessor", func(t *testing.T) {
		nodes[32].Predecessor = nil

		got, err := nodes[4].ringOwner(
			big.NewInt(26),
			nodes[32].SelfRef,
		)

		if err != nil {
			t.Fatal(err)
		}

		if !sameNode(got, nodes[32].SelfRef) {
			t.Fatal("incorrect owner after clockwise fallback")
		}
	})
}

func TestRingOwnerSingleNode(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node6",
			ID:      big.NewInt(6),
		},
	}

	n.Successors = []NodeRef{n.SelfRef}

	for _, id := range []int64{0, 4, 6, 10, 50} {
		got, err := n.ringOwner(big.NewInt(id), n.SelfRef)

		if err != nil {
			t.Fatal(err)
		}

		if !sameNode(got, n.SelfRef) {
			t.Fatal("expected the local node")
		}
	}
}

func TestRingOwnerLoop(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node4",
			ID:      big.NewInt(4),
		},
	}

	remote := NodeRef{
		Address: "node12",
		ID:      big.NewInt(12),
	}

	n.Successors = []NodeRef{remote}

	n.rpcCall = func(address, method string, request, reply any) error {
		return fmt.Errorf("node unavailable")
	}

	_, err := n.ringOwner(big.NewInt(30), n.SelfRef)

	if err == nil {
		t.Fatal("expected ring lookup to fail")
	}
}
