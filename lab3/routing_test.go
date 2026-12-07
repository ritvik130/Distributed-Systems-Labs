package main

import (
	"fmt"
	"math/big"
	"testing"
)

func assertRoutingRef(t *testing.T, got, want NodeRef) {
	t.Helper()
	if !sameNode(got, want) {
		t.Fatalf("got node %+v, want %+v", got, want)
	}
}

func TestFindInvalidState(t *testing.T) {
	n := &Node{SelfRef: NodeRef{Address: "local", ID: big.NewInt(4)}}
	if _, err := n.Find(big.NewInt(9)); err == nil {
		t.Fatal("expected error before create or join")
	}
	n.Config.SuccessorCount = 4
	n.create()
	for _, id := range []*big.Int{nil, big.NewInt(-1), new(big.Int).Lsh(big.NewInt(1), m)} {
		if _, err := n.Find(id); err == nil {
			t.Fatalf("accepted invalid target %v", id)
		}
	}
}

func TestFindSingleNode(t *testing.T) {
	n, err := NewNode(Config{Address: "local", IDOverride: "4", SuccessorCount: 4}, nil)
	if err != nil {
		t.Fatal(err)
	}
	n.create()
	for _, key := range []int64{0, 4, 9, 50} {
		got, err := n.Find(big.NewInt(key))
		if err != nil {
			t.Fatal(err)
		}
		assertRoutingRef(t, got, n.SelfRef)
	}
}

func TestFindIterative(t *testing.T) {
	_, nodes := stabRing(t, 4, 4, 12, 21, 32, 45, 56)
	stabRefreshBuckets(nodes)
	stabAssertLookups(t, nodes)
}

func TestJoin(t *testing.T) {
	_, nodes := stabRing(t, 4, 4, 12, 21, 32, 45, 56)
	n, err := NewNode(Config{Address: "joining-node", IDOverride: "1a", SuccessorCount: 4, StorageRoot: t.TempDir()}, nodes[0].rpcCall)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorageNode(t, n)
	if err := n.join(nodes[0].SelfRef.Address); err != nil {
		t.Fatal(err)
	}
	if len(n.Successors) != 1 {
		t.Fatal("expected one initial successor")
	}
	assertRoutingRef(t, n.Successors[0], nodes[3].SelfRef)
	if n.Predecessor != nil || n.nextBucket != 0 {
		t.Fatal("unexpected initial join state")
	}
	contacts := n.closestContacts(nodes[0].SelfRef.ID)
	if len(contacts) == 0 || !sameNode(contacts[0], nodes[0].SelfRef) {
		t.Fatal("bootstrap contact not remembered")
	}
}

func TestJoinUnavailableBootstrap(t *testing.T) {
	n := &Node{SelfRef: NodeRef{Address: "local", ID: big.NewInt(4)}}
	n.rpcCall = func(address, method string, request, reply any) error {
		return fmt.Errorf("bootstrap unavailable")
	}
	if err := n.join("unavailable"); err == nil {
		t.Fatal("expected join error")
	}
	if len(n.Successors) != 0 || n.Predecessor != nil {
		t.Fatal("failed join modified topology")
	}
	for _, bucket := range n.KBuckets {
		if len(bucket) != 0 {
			t.Fatal("failed join modified routing table")
		}
	}
}

func TestJoinRejectsDuplicateID(t *testing.T) {
	existing, _ := tcpTestNode(t, big.NewInt(20), nil, "")

	n, err := NewNode(Config{
		Address:        "127.0.0.1:9999",
		IDOverride:     "14",
		SuccessorCount: 4,
		StorageRoot:    t.TempDir(),
	}, call)

	if err != nil {
		t.Fatal(err)
	}
	defer closeStorageNode(t, n)

	err = n.join(existing.SelfRef.Address)
	if err == nil {
		t.Fatal("join accepted a duplicate node ID")
	}

	if err.Error() != "node ID already exists in the ring" {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(n.Successors) != 0 {
		t.Fatal("failed join modified successor list")
	}
}
