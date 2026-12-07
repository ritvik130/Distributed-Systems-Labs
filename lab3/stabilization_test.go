package main

import (
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"
)

// In-memory implementation of the topology and routing RPC methods.
// The network mutex protects only the registry and injected faults, never handlers.
type stabTestNetwork struct {
	mu     sync.Mutex
	nodes  map[string]*Node
	down   map[string]bool
	faults map[string]bool
	calls  map[string]int
}

func newStabTestNetwork() *stabTestNetwork {
	return &stabTestNetwork{nodes: map[string]*Node{}, down: map[string]bool{}, faults: map[string]bool{}, calls: map[string]int{}}
}

func (net *stabTestNetwork) rpc(address, method string, request, reply any) error {
	net.mu.Lock()
	net.calls[method]++
	target := net.nodes[address]
	unavailable := net.down[address] || net.faults[address+"/"+method]
	net.mu.Unlock()
	if target == nil || unavailable {
		return fmt.Errorf("RPC unavailable: %s %s", address, method)
	}
	switch method {
	case "Kademlia.FindNode":
		args, ok := request.(FindNodeArgs)
		if !ok {
			return fmt.Errorf("bad FindNode request: %T", request)
		}
		result, err := handleFindNode(target, args)
		if err != nil {
			return err
		}
		*reply.(*FindNodeReply) = result
	case "Chord.GetPredecessor":
		*reply.(*GetPredecessorReply) = target.getPredecessor()
	case "Chord.GetSuccessors":
		reply.(*GetSuccessorsReply).Successors = target.getSuccessors()
	case "Chord.Notify":
		if err := target.notify(request.(NotifyArgs).Node); err != nil {
			return err
		}
		reply.(*Ack).OK = true
	case "Chord.Ping":
		reply.(*Ack).OK = true
	default:
		return fmt.Errorf("unknown RPC: %s", method)
	}
	return nil
}

func (net *stabTestNetwork) add(t *testing.T, id int, r int, bootstrap *Node) *Node {
	t.Helper()
	n, err := NewNode(Config{Address: fmt.Sprintf("127.0.0.1:%d", 5000+id), IDOverride: fmt.Sprintf("%x", id), SuccessorCount: r,
		StabilizeInterval: 5 * time.Millisecond, FixFingersInterval: 3 * time.Millisecond, CheckPredInterval: 7 * time.Millisecond}, net.rpc)
	if err != nil {
		t.Fatal(err)
	}
	net.mu.Lock()
	net.nodes[n.SelfRef.Address] = n
	delete(net.down, n.SelfRef.Address)
	net.mu.Unlock()
	if bootstrap == nil {
		n.create()
	} else if err := n.join(bootstrap.SelfRef.Address); err != nil {
		t.Fatal(err)
	}
	return n
}

func (net *stabTestNetwork) kill(n *Node) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.down[n.SelfRef.Address] = true
}

func (net *stabTestNetwork) fault(n *Node, method string, enabled bool) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.faults[n.SelfRef.Address+"/"+method] = enabled
}

func stabSorted(nodes []*Node) []*Node {
	result := append([]*Node(nil), nodes...)
	sort.Slice(result, func(i, j int) bool { return result[i].SelfRef.ID.Cmp(result[j].SelfRef.ID) < 0 })
	return result
}

// Each round is deterministic. No sleeps are necessary to test convergence.
func stabRounds(nodes []*Node, rounds int) {
	for i := 0; i < rounds; i++ {
		for _, n := range nodes {
			n.checkPredecessor()
		}
		for _, n := range nodes {
			n.stabilize()
		}
	}
}

func stabIDs(refs []NodeRef) []int {
	ids := make([]int, 0, len(refs))
	for _, r := range refs {
		ids = append(ids, int(r.ID.Int64()))
	}
	return ids
}

func stabWantList(t *testing.T, n *Node, want ...int) {
	t.Helper()
	if got := stabIDs(n.getSuccessors()); !reflect.DeepEqual(got, want) {
		t.Fatalf("N%s successors = %v, want %v", n.SelfRef.ID, got, want)
	}
}

func stabWantPred(t *testing.T, n *Node, want *Node) {
	t.Helper()
	p := n.getPredecessor()
	if want == nil {
		if p.HasPredecessor {
			t.Fatalf("N%s predecessor should be nil", n.SelfRef.ID)
		}
		return
	}
	if !p.HasPredecessor || p.Node.Address != want.SelfRef.Address || p.Node.ID.Cmp(want.SelfRef.ID) != 0 {
		t.Fatalf("N%s predecessor = %+v, want N%s", n.SelfRef.ID, p, want.SelfRef.ID)
	}
}

func stabAssertRing(t *testing.T, nodes []*Node) {
	t.Helper()
	nodes = stabSorted(nodes)
	for i, n := range nodes {
		if len(nodes) == 1 {
			stabWantPred(t, n, nil)
		} else {
			stabWantPred(t, n, nodes[(i+len(nodes)-1)%len(nodes)])
		}
		count := n.Config.SuccessorCount
		if count > len(nodes) {
			count = len(nodes)
		}
		want := make([]int, 0, count)
		for j := 1; j <= count; j++ {
			want = append(want, int(nodes[(i+j)%len(nodes)].SelfRef.ID.Int64()))
		}
		stabWantList(t, n, want...)
	}
}

func stabRing(t *testing.T, r int, ids ...int) (*stabTestNetwork, []*Node) {
	t.Helper()
	net := newStabTestNetwork()
	var nodes []*Node
	for _, id := range ids {
		var bootstrap *Node
		if len(nodes) > 0 {
			bootstrap = nodes[0]
		}
		nodes = append(nodes, net.add(t, id, r, bootstrap))
		stabRounds(nodes, 12)
	}
	stabAssertRing(t, nodes)
	return net, nodes
}

func stabOwner(nodes []*Node, key *big.Int) NodeRef {
	nodes = stabSorted(nodes)
	for _, n := range nodes {
		if n.SelfRef.ID.Cmp(key) >= 0 {
			return n.SelfRef
		}
	}
	return nodes[0].SelfRef
}

func stabAssertLookups(t *testing.T, nodes []*Node) {
	t.Helper()
	for _, n := range nodes {
		for key := int64(0); key <= 64; key++ {
			id := big.NewInt(key)
			want := stabOwner(nodes, id)
			got, err := n.Find(id)
			if err != nil || got.ID == nil || got.ID.Cmp(want.ID) != 0 || got.Address != want.Address {
				t.Fatalf("N%s Find(%d) = %+v, %v; want N%s", n.SelfRef.ID, key, got, err, want.ID)
			}
		}
	}
}

func stabRefreshBuckets(nodes []*Node) {
	for _, n := range nodes {
		for i := 0; i < 10; i++ {
			n.refreshBuckets()
		}
	}
}

func TestStabSnapshots(t *testing.T) {
	_, nodes := stabRing(t, 4, 4, 12, 21, 32, 43, 56)
	n := nodes[2]
	copyList := n.getSuccessors()
	copyList[0] = nodes[0].SelfRef
	stabWantList(t, n, 32, 43, 56, 4)
	p := n.getPredecessor()
	p.Node = nodes[0].SelfRef
	stabWantPred(t, n, nodes[1])
}

func TestStabNotify(t *testing.T) {
	net := newStabTestNetwork()
	n := net.add(t, 32, 4, nil)
	n21 := net.add(t, 21, 4, nil)
	n26 := net.add(t, 26, 4, nil)
	n12 := net.add(t, 12, 4, nil)
	n43 := net.add(t, 43, 4, nil)
	if err := n.notify(NodeRef{}); err == nil {
		t.Fatal("nil ID should fail")
	}
	for _, tc := range []struct{ candidate, want *Node }{{n, nil}, {n21, n21}, {n12, n21}, {n21, n21}, {n43, n21}, {n26, n26}, {n, n26}} {
		if err := n.notify(tc.candidate.SelfRef); err != nil {
			t.Fatal(err)
		}
		stabWantPred(t, n, tc.want)
	}
	// Open interval (56,4) wraps around zero.
	n4 := net.add(t, 4, 4, nil)
	n56 := net.add(t, 56, 4, nil)
	n2 := net.add(t, 2, 4, nil)
	if err := n4.notify(n56.SelfRef); err != nil {
		t.Fatal(err)
	}
	if err := n4.notify(n2.SelfRef); err != nil {
		t.Fatal(err)
	}
	stabWantPred(t, n4, n2)
}

func TestStabBuildSuccessorList(t *testing.T) {
	net := newStabTestNetwork()
	n := net.add(t, 21, 4, nil)
	a := net.add(t, 26, 4, nil).SelfRef
	b := net.add(t, 32, 4, nil).SelfRef
	c := net.add(t, 43, 4, nil).SelfRef
	d := net.add(t, 56, 4, nil).SelfRef
	e := net.add(t, 4, 4, nil).SelfRef
	for _, tc := range []struct {
		name   string
		first  NodeRef
		others []NodeRef
		want   []int
	}{
		{"cap", a, []NodeRef{b, c, d, e}, []int{26, 32, 43, 56}},
		{"duplicates", a, []NodeRef{a, b, b, c, d}, []int{26, 32, 43, 56}},
		{"wrap to self", a, []NodeRef{b, n.SelfRef, c}, []int{26, 32, 21}},
		{"self", n.SelfRef, []NodeRef{a, b}, []int{21}},
		{"empty", a, nil, []int{26}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := stabIDs(n.buildSuccessorList(tc.first, tc.others)); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestStabSingleAndTwoNodes(t *testing.T) {
	net, nodes := stabRing(t, 4, 4)
	stabAssertLookups(t, nodes)
	nodes = append(nodes, net.add(t, 12, 4, nodes[0]))
	stabRounds(nodes, 12)
	stabAssertRing(t, nodes)
	stabAssertLookups(t, nodes)
}

func TestStabJoinN26(t *testing.T) {
	net, nodes := stabRing(t, 4, 4, 12, 21, 32, 43, 56)
	n21, n32 := nodes[2], nodes[3]
	n26 := net.add(t, 26, 4, nodes[0])
	stabWantList(t, n26, 32)
	stabWantPred(t, n26, nil)
	n26.stabilize()
	stabWantPred(t, n32, n26)
	stabWantList(t, n26, 32, 43, 56, 4)
	stabWantList(t, n21, 32, 43, 56, 4)
	n21.stabilize()
	stabWantList(t, n21, 26, 32, 43, 56)
	stabWantPred(t, n26, n21)
	nodes = append(nodes, n26)
	stabRounds(nodes, 12)
	stabAssertRing(t, nodes)
	stabRefreshBuckets(nodes)
	stabAssertLookups(t, nodes)
}

func TestStabEightNodesAndWraparound(t *testing.T) {
	_, nodes := stabRing(t, 4, 21, 56, 4, 43, 12, 32, 26, 60)
	stabRefreshBuckets(nodes)
	stabAssertLookups(t, nodes)
}

func TestStabFailureRecovery(t *testing.T) {
	for _, tc := range []struct {
		name string
		dead []int
	}{{"one", []int{3}}, {"two adjacent", []int{3, 4}}, {"three adjacent", []int{3, 4, 5}}} {
		t.Run(tc.name, func(t *testing.T) {
			net, nodes := stabRing(t, 4, 4, 12, 21, 32, 43, 56, 60, 62)
			dead := map[int]bool{}
			for _, i := range tc.dead {
				dead[i] = true
				net.kill(nodes[i])
			}
			live := []*Node{}
			for i, n := range nodes {
				if !dead[i] {
					live = append(live, n)
				}
			}
			stabRounds(live, 20)
			stabAssertRing(t, live)
		})
	}
}

func TestStabNoReachableSuccessors(t *testing.T) {
	net, nodes := stabRing(t, 2, 4, 12, 21, 32, 43, 56)
	n := nodes[2]
	before := stabIDs(n.getSuccessors())
	net.kill(nodes[3])
	net.kill(nodes[4])
	n.stabilize()
	stabWantList(t, n, before...)
	// The next cycle must recover if one known peer becomes reachable again.
	net.mu.Lock()
	delete(net.down, nodes[4].SelfRef.Address)
	net.mu.Unlock()
	n.stabilize()
	if got := n.getSuccessors()[0]; got.Address != nodes[4].SelfRef.Address {
		t.Fatalf("got N%s, want N43", got.ID)
	}
}

func TestStabRPCFailures(t *testing.T) {
	for _, method := range []string{"Chord.GetSuccessors", "Chord.Notify", "Chord.Ping"} {
		t.Run(method, func(t *testing.T) {
			net, nodes := stabRing(t, 4, 4, 12, 21, 32, 43, 56)
			n21, n32 := nodes[2], nodes[3]
			n26 := net.add(t, 26, 4, nodes[0])
			n26.stabilize()
			net.fault(n26, method, true)
			n21.stabilize()
			if method == "Chord.Ping" {
				stabWantList(t, n21, 32, 43, 56, 4)
			} else {
				stabWantList(t, n21, 26, 32, 43, 56)
			}
			net.fault(n26, method, false)
			n21.stabilize()
			stabWantList(t, n21, 26, 32, 43, 56)
			stabWantPred(t, n26, n21)
			stabWantPred(t, n32, n26)
		})
	}
}

func TestStabCheckPredecessor(t *testing.T) {
	net, nodes := stabRing(t, 4, 4, 12, 21, 32, 43, 56)
	n := nodes[3]
	n.checkPredecessor()
	stabWantPred(t, n, nodes[2])
	net.kill(nodes[2])
	n.checkPredecessor()
	stabWantPred(t, n, nil)
	n.checkPredecessor()
}

func TestStabPredecessorChangedDuringPing(t *testing.T) {
	net, nodes := stabRing(t, 4, 4, 12, 21, 32, 43, 56)
	n := nodes[3]
	n26 := net.add(t, 26, 4, nodes[0])
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	oldRPC := n.rpcCall
	n.rpcCall = func(address, method string, request, reply any) error {
		if method == "Chord.Ping" && address == nodes[2].SelfRef.Address {
			close(entered)
			<-release
			return fmt.Errorf("old predecessor failed")
		}
		return oldRPC(address, method, request, reply)
	}
	go func() { defer close(done); n.checkPredecessor() }()
	<-entered
	if err := n.notify(n26.SelfRef); err != nil {
		close(release)
		<-done
		t.Fatal(err)
	}
	close(release)
	<-done
	stabWantPred(t, n, n26)
}

func TestStabRefreshBuckets(t *testing.T) {
	n := &Node{SelfRef: NodeRef{Address: "local", ID: big.NewInt(0)}}
	n.rememberContact(NodeRef{Address: "node2", ID: big.NewInt(2)})
	n.rememberContact(NodeRef{Address: "node8", ID: big.NewInt(8)})
	var target *big.Int
	var mu sync.Mutex
	n.rpcCall = func(address, method string, request, reply any) error {
		if method != "Kademlia.FindNode" {
			return fmt.Errorf("unexpected method: %s", method)
		}
		mu.Lock()
		target = request.(FindNodeArgs).Target
		mu.Unlock()
		return fmt.Errorf("simulated unavailable contact")
	}
	for _, want := range []int{1, 3, 1} {
		n.refreshBuckets()
		if target == nil || bucketIndex(n.SelfRef.ID, target) != want {
			t.Fatalf("refresh target %v not in bucket %d", target, want)
		}
		if n.nextBucket != (want+1)%m {
			t.Fatal("incorrect next bucket")
		}
	}
}

func TestStabConcurrentMaintenanceAndLookup(t *testing.T) {
	_, nodes := stabRing(t, 4, 4, 12, 21, 26, 32, 43, 56, 60)
	stabRefreshBuckets(nodes)
	var wg sync.WaitGroup
	errs := make(chan error, len(nodes)*3)
	for _, n := range nodes {
		// Exactly one refreshBuckets goroutine per node, as in production.
		for _, task := range []func(){n.stabilize, n.refreshBuckets, n.checkPredecessor} {
			wg.Add(1)
			go func(task func()) {
				defer wg.Done()
				for i := 0; i < 100; i++ {
					task()
				}
			}(task)
		}
		for j := 0; j < 3; j++ {
			wg.Add(1)
			go func(n *Node) {
				defer wg.Done()
				for i := 0; i < 100; i++ {
					key := big.NewInt(int64(i % 65))
					want := stabOwner(nodes, key)
					got, err := n.Find(key)
					if err != nil || got.ID == nil || got.Address != want.Address || got.ID.Cmp(want.ID) != 0 {
						errs <- fmt.Errorf("N%s Find(%s) = %+v, %v; want N%s", n.SelfRef.ID, key, got, err, want.ID)
						return
					}
					// Simulate PrintState taking a snapshot under the same mutex.
					n.mu.Lock()
					var buckets [m][]NodeRef
					for i, bucket := range n.KBuckets {
						buckets[i] = append([]NodeRef(nil), bucket...)
					}
					n.mu.Unlock()
					for i, bucket := range buckets {
						if len(bucket) > k {
							errs <- fmt.Errorf("bucket %d exceeds capacity", i)
							return
						}
						for _, ref := range bucket {
							if bucketIndex(n.SelfRef.ID, ref.ID) != i {
								errs <- fmt.Errorf("incorrect bucket index %d", i)
								return
							}
						}
					}
					_ = n.getSuccessors()
					_ = n.getPredecessor()
				}
			}(n)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	stabAssertRing(t, nodes)
}

// Maintenance has no shutdown hook, so exercise actual ticker goroutines in a
// subprocess. It exits after observing all three operations, avoiding leaks.
func TestStabStartMaintenance(t *testing.T) {
	if os.Getenv("CHORD_STAB_TEST_CHILD") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestStabStartMaintenance$", "-test.timeout=5s")
		cmd.Env = append(os.Environ(), "CHORD_STAB_TEST_CHILD=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("maintenance subprocess: %v\n%s", err, output)
		}
		return
	}
	net, nodes := stabRing(t, 4, 4, 12, 21, 26, 32, 43, 56)
	n := nodes[2]
	net.mu.Lock()
	net.calls = map[string]int{}
	net.mu.Unlock()
	n.startMaintenance()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		net.mu.Lock()
		stabilized := net.calls["Chord.GetSuccessors"] > 0 && net.calls["Chord.Notify"] > 0
		checked := net.calls["Chord.Ping"] > 0
		refreshed := net.calls["Kademlia.FindNode"] > 0
		net.mu.Unlock()
		if stabilized && checked && refreshed {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("did not observe all three periodic operations")
}

// A stale bucket contact may still name a crashed peer after the ring heals.
// The routing implementation must handle it without manually clearing buckets.
func TestStabLookupAfterFailure(t *testing.T) {
	net, nodes := stabRing(t, 4, 4, 12, 21, 26, 32, 43, 56)
	stabRefreshBuckets(nodes)
	for _, n := range nodes {
		n.rememberContact(nodes[4].SelfRef)
	}
	net.kill(nodes[4]) // N32
	live := append(append([]*Node(nil), nodes[:4]...), nodes[5:]...)
	stabRounds(live, 20)
	stabAssertRing(t, live)
	stabAssertLookups(t, live)
}

func TestStabSuccessorCountLimits(t *testing.T) {
	for _, r := range []int{1, 2, 32} {
		t.Run(fmt.Sprintf("r=%d", r), func(t *testing.T) {
			_, nodes := stabRing(t, r, 4, 12, 21, 32, 43, 56, 60, 62)
			stabRefreshBuckets(nodes)
			stabAssertLookups(t, nodes)
		})
	}
}

func TestStabRestartAndRejoin(t *testing.T) {
	net, nodes := stabRing(t, 4, 4, 12, 21, 26, 32, 43, 56, 60)
	net.kill(nodes[4])
	live := append(append([]*Node(nil), nodes[:4]...), nodes[5:]...)
	stabRounds(live, 20)
	stabAssertRing(t, live)
	// Restart a process with the same address/ID and no old local state.
	restarted := net.add(t, 32, 4, live[0])
	live = append(live, restarted)
	stabRounds(live, 20)
	stabAssertRing(t, live)
	stabRefreshBuckets(live)
	stabAssertLookups(t, live)
}

func TestStabBucketLookupError(t *testing.T) {
	n := &Node{SelfRef: NodeRef{Address: "local", ID: big.NewInt(0)}}
	old := NodeRef{Address: "node8", ID: big.NewInt(8)}
	n.rememberContact(old)
	calls := 0
	n.rpcCall = func(address, method string, request, reply any) error {
		calls++ // Only one candidate in this test.
		return fmt.Errorf("injected lookup failure")
	}
	n.refreshBuckets()
	if calls != 1 || n.nextBucket != 4 {
		t.Fatal("refresh did not attempt the lookup and advance")
	}
	if len(n.KBuckets[3]) != 1 || !sameNode(n.KBuckets[3][0], old) {
		t.Fatal("failed lookup overwrote the old contact")
	}
}

func TestStabMultipleJoinsBeforeStabilization(t *testing.T) {
	net, nodes := stabRing(t, 4, 4, 12, 21, 32, 43, 56)
	// All three discover their initial successors before any new node stabilizes.
	for _, id := range []int{24, 26, 29} {
		nodes = append(nodes, net.add(t, id, 4, nodes[0]))
	}
	stabRounds(nodes, 30)
	stabAssertRing(t, nodes)
	stabRefreshBuckets(nodes)
	stabAssertLookups(t, nodes)
	// Explicitly test the largest key in the real 160-bit identifier space.
	key := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), uint(m)), big.NewInt(1))
	for _, n := range nodes {
		got, err := n.Find(key)
		if err != nil || got.Address != nodes[0].SelfRef.Address {
			t.Fatalf("N%s Find(max key) = %+v, %v; want N4", n.SelfRef.ID, got, err)
		}
	}
}
