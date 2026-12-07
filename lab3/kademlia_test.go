package main

import (
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"
)

func TestKademliaLookup(t *testing.T) {
	ref := func(id int64) NodeRef {
		return NodeRef{
			Address: fmt.Sprintf("node%d", id),
			ID:      big.NewInt(id),
		}
	}

	n := &Node{
		SelfRef: ref(6),
	}

	n.rememberContact(ref(2))
	n.rememberContact(ref(4))
	n.rememberContact(ref(8))

	var mu sync.Mutex
	calls := make(map[string]int)

	n.rpcCall = func(address, method string, request, reply any) error {
		mu.Lock()
		calls[address]++
		mu.Unlock()

		if method != "Kademlia.FindNode" {
			return fmt.Errorf("unexpected RPC method")
		}

		response := reply.(*FindNodeReply)

		switch address {
		case "node2":
			response.Node = ref(2)
		case "node4":
			response.Node = ref(4)
			response.Contacts = []NodeRef{ref(12), ref(14)}
		case "node8":
			response.Node = ref(8)
			response.Contacts = []NodeRef{ref(14), ref(13)}
		case "node12":
			response.Node = ref(12)
		case "node14":
			response.Node = ref(14)
			response.Contacts = []NodeRef{ref(12)}
		case "node13":
			return fmt.Errorf("node unavailable")
		default:
			return fmt.Errorf("unknown node")
		}

		return nil
	}

	closest, err := n.kademliaLookup(big.NewInt(13))
	if err != nil {
		t.Fatal(err)
	}

	// Node 13 is unavailable. Node 12 is the closest reachable node.
	if !sameNode(closest, ref(12)) {
		t.Fatalf("expected node12, got %v", closest)
	}

	for _, id := range []int64{2, 4, 8, 12, 13, 14} {
		address := ref(id).Address

		if calls[address] != 1 {
			t.Fatalf("expected one query to %s, got %d",
				address, calls[address])
		}
	}
}

func TestKademliaLookupSingleNode(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node6",
			ID:      big.NewInt(6),
		},
	}

	closest, err := n.kademliaLookup(big.NewInt(13))
	if err != nil {
		t.Fatal(err)
	}

	if !sameNode(closest, n.SelfRef) {
		t.Fatal("expected the local node")
	}
}

func TestKademliaLookupParallel(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node0",
			ID:      big.NewInt(0),
		},
	}

	for i := 1; i <= alpha; i++ {
		n.rememberContact(NodeRef{
			Address: fmt.Sprintf("node%d", i),
			ID:      big.NewInt(int64(i)),
		})
	}

	started := make(chan string, alpha)
	release := make(chan struct{}, alpha)
	defer close(release)

	n.rpcCall = func(address, method string, request, reply any) error {
		started <- address

		// Block until the test confirms that all RPCs have started.
		<-release

		return fmt.Errorf("simulated failure")
	}

	done := make(chan error, 1)

	go func() {
		_, err := n.kademliaLookup(big.NewInt(10))
		done <- err
	}()

	timeout := time.After(2 * time.Second)

	for i := 0; i < alpha; i++ {
		select {
		case <-started:
		case <-timeout:
			t.Fatal("RPC calls were not started concurrently")
		}
	}

	for i := 0; i < alpha; i++ {
		release <- struct{}{}
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lookup did not terminate")
	}
}
