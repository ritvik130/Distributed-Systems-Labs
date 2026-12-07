package main

import (
	"fmt"
	"math/big"
	"testing"
)

func TestClosestContacts(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node6",
			ID:      big.NewInt(6),
		},
	}

	for _, id := range []int64{8, 10, 14, 4} {
		n.rememberContact(NodeRef{
			Address: fmt.Sprintf("node%d", id),
			ID:      big.NewInt(id),
		})
	}

	contacts := n.closestContacts(big.NewInt(13))
	expected := []int64{14, 8, 10, 4}

	if len(contacts) != len(expected) {
		t.Fatal("incorrect number of contacts")
	}

	for i, id := range expected {
		if contacts[i].ID.Int64() != id {
			t.Fatalf("incorrect contact at index %d", i)
		}
	}
}

func TestClosestContactsLimit(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node0",
			ID:      big.NewInt(0),
		},
	}

	for i := 1; i <= 40; i++ {
		n.rememberContact(NodeRef{
			Address: fmt.Sprintf("node%d", i),
			ID:      big.NewInt(int64(i)),
		})
	}

	contacts := n.closestContacts(big.NewInt(0))

	if len(contacts) != k {
		t.Fatalf("expected %d contacts", k)
	}

	for i, ref := range contacts {
		if ref.ID.Int64() != int64(i+1) {
			t.Fatal("incorrect contact order")
		}
	}
}

func TestKademliaFindNodeRPC(t *testing.T) {
	n, _ := tcpTestNode(t, big.NewInt(6), nil, "")

	for _, id := range []int64{8, 10, 14} {
		n.rememberContact(NodeRef{
			Address: fmt.Sprintf("node%d", id),
			ID:      big.NewInt(id),
		})
	}

	sender := NodeRef{
		Address: "node4",
		ID:      big.NewInt(4),
	}

	args := FindNodeArgs{
		Target: big.NewInt(13),
		Sender: sender,
	}

	var reply FindNodeReply

	err := call(
		n.SelfRef.Address,
		"Kademlia.FindNode",
		args,
		&reply,
	)

	if err != nil {
		t.Fatal(err)
	}

	if !sameNode(reply.Node, n.SelfRef) {
		t.Fatal("incorrect responding node")
	}

	expected := []int64{14, 8, 10, 4}

	if len(reply.Contacts) != len(expected) {
		t.Fatal("incorrect number of contacts")
	}

	for i, id := range expected {
		if reply.Contacts[i].ID.Int64() != id {
			t.Fatal("incorrect contact order")
		}
	}

	// Verify that the receiver remembered the sender.
	contacts := n.closestContacts(sender.ID)

	if len(contacts) == 0 || !sameNode(contacts[0], sender) {
		t.Fatal("sender was not remembered")
	}
}

func TestKademliaFindNodeInvalid(t *testing.T) {
	n, _ := tcpTestNode(t, big.NewInt(6), nil, "")

	var reply FindNodeReply

	err := call(
		n.SelfRef.Address,
		"Kademlia.FindNode",
		FindNodeArgs{},
		&reply,
	)

	if err == nil {
		t.Fatal("invalid request was accepted")
	}
}
