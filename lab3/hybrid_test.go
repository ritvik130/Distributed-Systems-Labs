package main

import (
	"math/big"
	"testing"
)

func TestHybridIntegration(t *testing.T) {
	var nodes []*Node

	for _, id := range []int64{4, 32, 12, 21, 56, 45} {
		var bootstrap *Node

		if len(nodes) > 0 {
			bootstrap = nodes[0]
		}

		n, _ := tcpTestNode(
			t,
			big.NewInt(id),
			bootstrap,
			"",
		)

		nodes = append(nodes, n)

		tcpTestRounds(nodes, 10)
	}

	// Verify that the Chord ring has converged.
	tcpTestAssertRing(t, nodes)

	// Refresh the Kademlia routing tables.
	for _, n := range nodes {
		for i := 0; i < 10; i++ {
			n.refreshBuckets()
		}

		if len(n.closestContacts(n.SelfRef.ID)) == 0 {
			t.Fatal("empty Kademlia routing table")
		}
	}

	// Verify ownership independently of the routing algorithm.
	for _, n := range nodes {
		for key := int64(0); key <= 65; key++ {
			target := big.NewInt(key)

			got, err := n.Find(target)
			if err != nil {
				t.Fatalf("Find(%d): %v", key, err)
			}

			want := tcpTestOwner(nodes, target)

			if !sameNode(got, want) {
				t.Fatalf(
					"node %s, key %d: got %v, want %v",
					n.SelfRef.ID,
					key,
					got,
					want,
				)
			}
		}
	}

	tcpTestAssertLookups(t, nodes)
}

func TestHybridLocalOwner(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node21",
			ID:      big.NewInt(21),
		},
	}

	n.Predecessor = &NodeRef{
		Address: "node12",
		ID:      big.NewInt(12),
	}

	n.rpcCall = func(address, method string, request, reply any) error {
		t.Fatal("local lookup should not perform RPC calls")
		return nil
	}

	for _, key := range []int64{13, 19, 21} {
		owner, err := n.Find(big.NewInt(key))

		if err != nil {
			t.Fatal(err)
		}

		if !sameNode(owner, n.SelfRef) {
			t.Fatal("expected local owner")
		}
	}
}
