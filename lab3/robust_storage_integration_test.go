package main

import (
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"testing"
)

// Uses the existing real-TCP test harness. No background maintenance is started:
// explicit rounds make failure ordering reproducible without arbitrary sleeps.
func robustTestRing(t *testing.T) ([]*Node, []func()) {
	t.Helper()
	var nodes []*Node
	var stops []func()
	for i := int64(0); i < 8; i++ {
		var bootstrap *Node
		if len(nodes) > 0 {
			bootstrap = nodes[0]
		}
		n, stop := tcpTestNode(t, new(big.Int).Lsh(big.NewInt(i), 157), bootstrap, "")
		n.Config.SuccessorCount = 3 // harness default is 4; no maintenance goroutines run here
		t.Cleanup(func() { stop(); closeStorageNode(t, n) })
		nodes = append(nodes, n)
		stops = append(stops, stop)
		tcpTestRounds(nodes, 8)
	}
	tcpTestRounds(nodes, 12)
	tcpTestAssertRing(t, nodes)
	return nodes, stops
}

func robustTestRepair(nodes []*Node) {
	for i := 0; i < 3; i++ {
		for _, n := range nodes {
			n.migrateFiles()
		}
		for _, n := range nodes {
			n.repairStorage()
		}
	}
}

func robustTestOwnerName(t *testing.T, nodes []*Node, index int, prefix string) string {
	t.Helper()
	return migrationTestName(t, prefix, func(key *big.Int) bool {
		return sameNode(tcpTestOwner(nodes, key), nodes[index].SelfRef)
	})
}

func robustTestLookupAll(t *testing.T, nodes []*Node, name, content string, version uint64) {
	t.Helper()
	expected := tcpTestOwner(nodes, hashString(name))
	for _, n := range nodes {
		owner, err := n.Find(hashString(name))
		if err != nil {
			t.Fatalf("lookup from %s: %v", n.SelfRef.Address, err)
		}
		if !sameNode(owner, expected) {
			t.Fatalf("lookup from %s: owner %s, expected %s", n.SelfRef.Address, owner.Address, expected.Address)
		}
		reply, err := getFile(owner.Address, name)
		if err != nil || !reply.Found || reply.Content != content || reply.Version != version {
			t.Fatalf("lookup from %s reached %s but got %+v, err=%v; want %q v%d", n.SelfRef.Address, owner.Address, reply, err, content, version)
		}
	}
}

// After convergence, exactly the owner and its three clockwise successors
// should hold this file. Also verify the corresponding disk records exist.
func robustTestPlacement(t *testing.T, nodes []*Node, name, content string, version uint64) {
	t.Helper()
	sorted := tcpTestSorted(nodes)
	owner := tcpTestOwner(sorted, hashString(name))
	ownerIndex := -1
	for i, n := range sorted {
		if sameNode(n.SelfRef, owner) {
			ownerIndex = i
			break
		}
	}
	if ownerIndex < 0 {
		t.Fatal("expected owner missing")
	}
	expected := map[string]bool{}
	for i := 1; i <= 3 && i < len(sorted); i++ {
		expected[sorted[(ownerIndex+i)%len(sorted)].SelfRef.Address] = true
	}
	for _, n := range sorted {
		c, v, primary := n.loadFileWithVersion(name)
		wantPrimary := sameNode(n.SelfRef, owner)
		if primary != wantPrimary || (primary && (c != content || v != version)) {
			t.Errorf("node %s: primary=%v %q v%d; want primary=%v %q v%d", n.SelfRef.Address, primary, c, v, wantPrimary, content, version)
		}
		r, found := n.loadReplica(name)
		wantReplica := expected[n.SelfRef.Address]
		if found != wantReplica || (found && (r.Content != content || r.Version != version || !sameNode(r.Owner, owner))) {
			t.Errorf("node %s: replica=%v %+v; want replica=%v of %s v%d", n.SelfRef.Address, found, r, wantReplica, owner.Address, version)
		}
		for _, disk := range []struct {
			dir  string
			want bool
		}{{n.PrimaryStorageDir, wantPrimary}, {n.ReplicaStorageDir, wantReplica}} {
			_, err := os.Stat(filepath.Join(disk.dir, name))
			if disk.want && err != nil {
				t.Errorf("missing disk record in %s: %v", disk.dir, err)
			}
			if !disk.want && !os.IsNotExist(err) {
				t.Errorf("unexpected disk record or stat error in %s: %v", disk.dir, err)
			}
		}
	}
}

func robustTestStore(t *testing.T, n *Node, name, content string) uint64 {
	t.Helper()
	if err := putFile(n.SelfRef.Address, name, content); err != nil {
		t.Fatal(err)
	}
	c, v, found := n.loadFileWithVersion(name)
	if !found || c != content || v == 0 {
		t.Fatalf("primary not stored: %q v%d found=%v", c, v, found)
	}
	return v
}

func TestRobustIntegrationFourCopies(t *testing.T) {
	nodes, _ := robustTestRing(t)
	for _, i := range []int{0, 3, 7} { // includes wraparound placement
		name := robustTestOwnerName(t, nodes, i, fmt.Sprintf("placement-%d", i))
		v := robustTestStore(t, nodes[i], name, "four copies")
		robustTestRepair(nodes)
		robustTestPlacement(t, nodes, name, "four copies", v)
		robustTestLookupAll(t, nodes, name, "four copies", v)
	}
}

func TestRobustIntegrationOwnerFailure(t *testing.T) {
	nodes, stops := robustTestRing(t)
	name := robustTestOwnerName(t, nodes, 0, "owner-failure")
	v := robustTestStore(t, nodes[0], name, "survives owner failure")
	robustTestPlacement(t, nodes, name, "survives owner failure", v)
	stops[0]()
	live := nodes[1:]
	tcpTestRounds(live, 12)
	tcpTestAssertRing(t, live)
	robustTestRepair(live)
	robustTestLookupAll(t, live, name, "survives owner failure", v)
	robustTestPlacement(t, live, name, "survives owner failure", v)
}

func TestRobustIntegrationBackupFailure(t *testing.T) {
	nodes, stops := robustTestRing(t)
	name := robustTestOwnerName(t, nodes, 0, "backup-failure")
	v := robustTestStore(t, nodes[0], name, "repair missing backup")
	stops[1]()
	live := append([]*Node{nodes[0]}, nodes[2:]...)
	tcpTestRounds(live, 12)
	tcpTestAssertRing(t, live)
	robustTestRepair(live)
	robustTestLookupAll(t, live, name, "repair missing backup", v)
	robustTestPlacement(t, live, name, "repair missing backup", v)
}

func TestRobustIntegrationAdjacentFailures(t *testing.T) {
	nodes, stops := robustTestRing(t)
	name := robustTestOwnerName(t, nodes, 0, "adjacent-failures")
	v := robustTestStore(t, nodes[0], name, "survives two adjacent failures")
	robustTestPlacement(t, nodes, name, "survives two adjacent failures", v)
	// Fail primary and first replica before any maintenance can promote it.
	stops[0]()
	stops[1]()
	live := nodes[2:]
	tcpTestRounds(live, 12)
	tcpTestAssertRing(t, live) // the ring must still be connected
	robustTestRepair(live)
	robustTestLookupAll(t, live, name, "survives two adjacent failures", v)
	robustTestPlacement(t, live, name, "survives two adjacent failures", v)
}

func TestRobustIntegrationJoinHandoff(t *testing.T) {
	nodes, _ := robustTestRing(t)
	id := new(big.Int).Lsh(big.NewInt(1), 156) // between nodes 0 and 1
	name := migrationTestName(t, "join-handoff", func(key *big.Int) bool { return key.Sign() > 0 && key.Cmp(id) <= 0 })
	v := robustTestStore(t, nodes[1], name, "migrated with version")
	robustTestPlacement(t, nodes, name, "migrated with version", v)
	joined, stop := tcpTestNode(t, id, nodes[0], "")
	joined.Config.SuccessorCount = 3
	t.Cleanup(func() { stop(); closeStorageNode(t, joined) })
	nodes = append(nodes, joined)
	tcpTestRounds(nodes, 12)
	tcpTestAssertRing(t, nodes)
	robustTestRepair(nodes)
	robustTestLookupAll(t, nodes, name, "migrated with version", v)
	robustTestPlacement(t, nodes, name, "migrated with version", v)
}

func TestRobustIntegrationMissingFirstReplica(t *testing.T) {
	nodes, stops := robustTestRing(t)
	name := robustTestOwnerName(t, nodes, 0, "missing-first-replica")
	v := robustTestStore(t, nodes[0], name, "recover from another replica")
	// Model a missing local backup while the other two still hold the data.
	if err := nodes[1].deleteReplicaIfOwned(name, nodes[0].SelfRef, v); err != nil {
		t.Fatal(err)
	}
	if _, found := nodes[1].loadReplica(name); found {
		t.Fatal("test setup: first replica still present")
	}
	stops[0]()
	live := nodes[1:]
	tcpTestRounds(live, 12)
	tcpTestAssertRing(t, live)
	robustTestRepair(live)
	robustTestLookupAll(t, live, name, "recover from another replica", v)
	robustTestPlacement(t, live, name, "recover from another replica", v)
}

func TestRobustIntegrationVersionedTransferTCP(t *testing.T) {
	nodes, _ := robustTestRing(t)
	name := robustTestOwnerName(t, nodes, 0, "stale-transfer")
	v := robustTestStore(t, nodes[0], name, "new content")
	var ack Ack
	args := TransferFilesArgs{Files: map[string]string{name: "old content"}, Versions: map[string]uint64{name: v - 1}}
	if err := call(nodes[0].SelfRef.Address, "Chord.TransferFiles", args, &ack); err != nil || !ack.OK {
		t.Fatalf("stale transfer should acknowledge without replacing newer data: %+v %v", ack, err)
	}
	robustTestRepair(nodes)
	robustTestLookupAll(t, nodes, name, "new content", v)
	robustTestPlacement(t, nodes, name, "new content", v)
}

func TestRobustIntegrationThreeAdjacentFailures(t *testing.T) {
	nodes, stops := robustTestRing(t)
	// Four routing successors are needed to bypass three adjacent failures.
	// The replication factor remains three backups.
	for _, n := range nodes {
		n.Config.SuccessorCount = 4
	}
	tcpTestRounds(nodes, 12)
	name := robustTestOwnerName(t, nodes, 0, "three-failures")
	version := robustTestStore(t, nodes[0], name, "last surviving copy")
	robustTestPlacement(t, nodes, name, "last surviving copy", version)
	for i := 0; i < 3; i++ {
		stops[i]()
	}
	live := nodes[3:]
	tcpTestRounds(live, 12)
	tcpTestAssertRing(t, live)
	robustTestRepair(live)
	robustTestLookupAll(t, live, name, "last surviving copy", version)
	robustTestPlacement(t, live, name, "last surviving copy", version)
}

func TestRobustIntegrationDefaultStorageIsolation(t *testing.T) {
	// Default paths must differ by identity even when all processes share a cwd.
	a, err := NewNode(Config{Address: "default-test-" + filepath.Base(t.TempDir()), IDOverride: "1", SuccessorCount: 3}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeStorageNode(t, a); os.RemoveAll(a.StorageDir) })
	b, err := NewNode(Config{Address: a.SelfRef.Address, IDOverride: "2", SuccessorCount: 3}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeStorageNode(t, b); os.RemoveAll(b.StorageDir) })
	if a.StorageDir == b.StorageDir {
		t.Fatal("shared default storage")
	}
	if err := a.storeFile("private.txt", "first node only"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(b.PrimaryStorageDir, "private.txt")); !os.IsNotExist(err) {
		t.Fatalf("unexpected shared file: %v", err)
	}
}

func TestRobustIntegrationReplicaLimit(t *testing.T) {
	nodes, _ := robustTestRing(t)
	for _, n := range nodes {
		n.Config.SuccessorCount = 4
	}
	tcpTestRounds(nodes, 12)
	name := robustTestOwnerName(t, nodes, 0, "replica-limit")
	version := robustTestStore(t, nodes[0], name, "three backups even with r=4")
	robustTestRepair(nodes)
	robustTestPlacement(t, nodes, name, "three backups even with r=4", version)
}
