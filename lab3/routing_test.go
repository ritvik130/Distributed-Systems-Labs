package main

import (
	"fmt"
	"math/big"
	"reflect"
	"testing"
)

// Simulate RPC calls without TCP or the real RPC server.
func newRoutingTestRing(t *testing.T) (map[int]*Node, *[]string, RPCFunc) {
	t.Helper()

	nodes := make(map[int]*Node)
	byAddress := make(map[string]*Node)
	var calls []string

	rpc := func(address, method string, request, reply any) error {
		calls = append(calls, address)
		if method != "Chord.FindSuccessor" {
			return fmt.Errorf("unexpected RPC method: %s", method)
		}
		target, ok := byAddress[address]
		if !ok {
			return fmt.Errorf("node unavailable: %s", address)
		}
		var id *big.Int
		switch args := request.(type) {
		case FindSuccessorArgs:
			id = args.ID
		case *FindSuccessorArgs:
			id = args.ID
		default:
			return fmt.Errorf("unexpected RPC arguments: %T", request)
		}
		result, err := target.findSuccessor(id)
		if err != nil {
			return err
		}
		*reply.(*FindSuccessorReply) = result
		return nil
	}

	ids := []int{4, 12, 21, 32, 45, 56}
	for _, id := range ids {
		n, err := NewNode(Config{
			Address:        fmt.Sprintf("127.0.0.1:%d", 4000+id),
			IDOverride:     fmt.Sprintf("%x", id),
			SuccessorCount: 4,
		}, rpc)
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
		byAddress[n.SelfRef.Address] = n
	}

	for i, id := range ids {
		n := nodes[id]
		n.Successors = append(n.Successors, nodes[ids[(i+1)%len(ids)]].SelfRef)
		n.FingerTable[1] = n.Successors[0]
	}

	// Give N4 a few useful fingers; the other nodes can use their successors.
	for i, id := range []int{12, 12, 12, 12, 21, 45} {
		nodes[4].FingerTable[i+1] = nodes[id].SelfRef
	}

	return nodes, &calls, rpc
}

func assertRoutingRef(t *testing.T, got, want NodeRef) {
	t.Helper()
	if got.ID == nil || got.ID.Cmp(want.ID) != 0 || got.Address != want.Address {
		t.Fatalf("got node %+v, want %+v", got, want)
	}
}

func TestRoutingCandidates(t *testing.T) {
	nodes, _, _ := newRoutingTestRing(t)
	tests := []struct{ from, key, want int }{
		{4, 50, 45},
		{4, 30, 21},
		{4, 21, 12},
		{4, 10, -1}, // No preceding candidate; findSuccessor handles the direct successor.
		{56, 9, 4},  // Wraparound.
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("N%d_key_%d", tt.from, tt.key), func(t *testing.T) {
			n := nodes[tt.from]
			n.mu.Lock()
			got := n.routingCandidates(big.NewInt(int64(tt.key)))
			n.mu.Unlock()
			if tt.want == -1 {
				if len(got) != 0 {
					t.Fatalf("expected no preceding candidates, got %v", got)
				}
				return
			}
			if len(got) == 0 {
				t.Fatal("no routing candidates")
			}
			assertRoutingRef(t, got[0], nodes[tt.want].SelfRef)
			seen := make(map[string]bool)
			for _, candidate := range got {
				if seen[candidate.Address] {
					t.Fatalf("duplicate candidate: %v", candidate)
				}
				seen[candidate.Address] = true
			}
		})
	}
}

func TestFindSuccessor(t *testing.T) {
	nodes, calls, _ := newRoutingTestRing(t)
	tests := []struct {
		from, key, want int
		found           bool
	}{
		{4, 9, 12, true},
		{4, 12, 12, true},
		{4, 30, 21, false},
		{4, 50, 45, false},
		{21, 30, 32, true},
		{56, 0, 4, true},
		{56, 4, 4, true},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("N%d_key_%d", tt.from, tt.key), func(t *testing.T) {
			got, err := nodes[tt.from].findSuccessor(big.NewInt(int64(tt.key)))
			if err != nil {
				t.Fatal(err)
			}
			if got.Found != tt.found {
				t.Fatalf("Found = %t, want %t", got.Found, tt.found)
			}
			assertRoutingRef(t, got.Node, nodes[tt.want].SelfRef)
		})
	}
	if len(*calls) != 0 {
		t.Fatal("local findSuccessor must not make RPC calls")
	}
}

func TestFindSuccessorInvalidState(t *testing.T) {
	n, err := NewNode(Config{Address: "local", SuccessorCount: 4}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.findSuccessor(big.NewInt(9)); err == nil {
		t.Error("expected error before create or join")
	}
	n.create()
	if _, err := n.findSuccessor(nil); err == nil {
		t.Error("expected error for nil target ID")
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
	nodes, calls, _ := newRoutingTestRing(t)
	tests := []struct {
		key, want int
		visited   []int
	}{
		{9, 12, nil},
		{30, 32, []int{21}},
		{50, 56, []int{45}},
		{55, 56, []int{45}},
		{60, 4, []int{45, 56}},
		{4, 4, []int{45, 56}},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("key_%d", tt.key), func(t *testing.T) {
			*calls = nil
			got, err := nodes[4].Find(big.NewInt(int64(tt.key)))
			if err != nil {
				t.Fatal(err)
			}
			assertRoutingRef(t, got, nodes[tt.want].SelfRef)
			var wantCalls []string
			for _, id := range tt.visited {
				wantCalls = append(wantCalls, nodes[id].SelfRef.Address)
			}
			if !reflect.DeepEqual(*calls, wantCalls) {
				t.Fatalf("RPC path = %v, want %v", *calls, wantCalls)
			}
		})
	}
}

func TestFindMaxSteps(t *testing.T) {
	calls := 0
	rpc := func(address, method string, request, reply any) error {
		calls++
		// Simulate a stale routing entry that keeps pointing to itself.
		*reply.(*FindSuccessorReply) = FindSuccessorReply{
			Found: false,
			Node:  NodeRef{Address: address, ID: big.NewInt(12)},
		}
		return nil
	}
	n, err := NewNode(Config{Address: "local", SuccessorCount: 4}, rpc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.find(big.NewInt(30), "remote"); err == nil {
		t.Fatal("expected lookup to fail instead of looping forever")
	}
	if calls == 0 || calls > m {
		t.Fatalf("unexpected number of RPC calls: %d", calls)
	}
}

func TestJoin(t *testing.T) {
	nodes, calls, rpc := newRoutingTestRing(t)
	n, err := NewNode(Config{
		Address:        "127.0.0.1:4026",
		IDOverride:     "1a", // 26 in hexadecimal.
		SuccessorCount: 4,
	}, rpc)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.join(nodes[4].SelfRef.Address); err != nil {
		t.Fatal(err)
	}
	if len(n.Successors) != 1 {
		t.Fatalf("successor count = %d, want 1", len(n.Successors))
	}
	assertRoutingRef(t, n.Successors[0], nodes[32].SelfRef)
	for i := 1; i <= m; i++ {
		assertRoutingRef(t, n.FingerTable[i], nodes[32].SelfRef)
	}
	if n.FingerTable[0].ID != nil || n.FingerTable[0].Address != "" {
		t.Error("finger index 0 must remain unused")
	}
	if n.Predecessor != nil || n.nextFinger != 0 {
		t.Error("unexpected predecessor or nextFinger after join")
	}
	wantCalls := []string{nodes[4].SelfRef.Address, nodes[21].SelfRef.Address}
	if !reflect.DeepEqual(*calls, wantCalls) {
		t.Fatalf("join RPC path = %v, want %v", *calls, wantCalls)
	}
}

func TestJoinUnavailableBootstrap(t *testing.T) {
	_, _, rpc := newRoutingTestRing(t)
	n, err := NewNode(Config{Address: "local", SuccessorCount: 4}, rpc)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.join("unavailable"); err == nil {
		t.Fatal("expected join error")
	}
	if len(n.Successors) != 0 || n.Predecessor != nil {
		t.Fatal("failed join must not initialize topology")
	}
	for i, finger := range n.FingerTable {
		if finger.ID != nil || finger.Address != "" {
			t.Fatalf("failed join changed finger %d", i)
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
