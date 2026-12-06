package main

import (
	"fmt"
	"math/big"
	"path/filepath"
	"testing"
)

func storageTestNode(t *testing.T, address, root string, id int64) *Node {
	t.Helper()
	n, err := NewNode(Config{Address: address, IDOverride: big.NewInt(id).Text(16), SuccessorCount: 3, StorageRoot: root}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func closeStorageNode(t *testing.T, n *Node) {
	t.Helper()
	if n.PrimaryRoot != nil {
		if err := n.PrimaryRoot.Close(); err != nil {
			t.Error(err)
		}
	}
	if n.ReplicaRoot != nil {
		if err := n.ReplicaRoot.Close(); err != nil {
			t.Error(err)
		}
	}
}

func TestVersionedPrimaryRejectsStaleMigration(t *testing.T) {
	n := storageTestNode(t, "primary", filepath.Join(t.TempDir(), "node"), 1)
	if err := n.storeFileWithVersion("notes.txt", "new", 200); err != nil {
		t.Fatal(err)
	}
	if err := n.storeFileWithVersion("notes.txt", "old", 100); err != nil {
		t.Fatal(err)
	}
	content, version, found := n.loadFileWithVersion("notes.txt")
	if !found || content != "new" || version != 200 {
		t.Fatalf("got %q v%d found=%v", content, version, found)
	}
}

func TestReplicaPersistenceAndStaleUpdate(t *testing.T) {
	root := filepath.Join(t.TempDir(), "node")
	n := storageTestNode(t, "replica", root, 2)
	owner := NodeRef{Address: "owner", ID: big.NewInt(1)}
	if err := n.storeReplica("report.txt", ReplicaFile{Content: "v2", Owner: owner, Version: 200}); err != nil {
		t.Fatal(err)
	}
	if err := n.storeReplica("report.txt", ReplicaFile{Content: "v1", Owner: owner, Version: 100}); err == nil {
		t.Fatal("accepted stale replica")
	}
	closeStorageNode(t, n)

	recovered := storageTestNode(t, "replica", root, 2)
	defer closeStorageNode(t, recovered)
	replica, found := recovered.loadReplica("report.txt")
	if !found || replica.Content != "v2" || replica.Version != 200 || !sameNode(replica.Owner, owner) {
		t.Fatalf("recovered replica: %+v found=%v", replica, found)
	}
}

func TestPrimaryVersionSurvivesRestart(t *testing.T) {
	root := filepath.Join(t.TempDir(), "node")
	n := storageTestNode(t, "primary", root, 3)
	if err := n.storeFileWithVersion("persist.txt", "payload", 9876543210123); err != nil {
		t.Fatal(err)
	}
	closeStorageNode(t, n)

	recovered := storageTestNode(t, "primary", root, 3)
	defer closeStorageNode(t, recovered)
	content, version, found := recovered.loadFileWithVersion("persist.txt")
	if !found || content != "payload" || version != 9876543210123 {
		t.Fatalf("recovered primary: %q v%d found=%v", content, version, found)
	}
}

func TestReplicationSendsOwnerAndVersion(t *testing.T) {
	n := storageTestNode(t, "source", filepath.Join(t.TempDir(), "source"), 4)
	target := NodeRef{Address: "target", ID: big.NewInt(5)}
	n.mu.Lock()
	n.Successors = []NodeRef{target}
	n.mu.Unlock()
	calls := 0
	n.rpcCall = func(address, method string, request, reply any) error {
		calls++
		if address != target.Address || method != "Chord.PutReplicaFile" {
			t.Fatalf("unexpected RPC %s %s", address, method)
		}
		args := request.(PutReplicaFileArgs)
		if args.Filename != "data.txt" || args.Replica.Content != "hello" || args.Replica.Version != 77 || !sameNode(args.Replica.Owner, n.SelfRef) {
			t.Fatalf("incorrect replica payload: %+v", args)
		}
		*reply.(*Ack) = Ack{OK: true}
		return nil
	}
	if err := n.replicateFile("data.txt", "hello", 77); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("made %d replication calls", calls)
	}
	closeStorageNode(t, n)
}

func TestPromoteReplicaAfterOwnerFailure(t *testing.T) {
	nodes, stops := robustTestRing(t)
	name := robustTestOwnerName(t, nodes, 0, "promotion")
	version := robustTestStore(t, nodes[0], name, "recover me")
	stops[0]()
	live := nodes[1:]
	tcpTestRounds(live, 12)
	robustTestRepair(live)
	robustTestLookupAll(t, live, name, "recover me", version)
	robustTestPlacement(t, live, name, "recover me", version)
}

func TestDeleteSnapshotDoesNotDeleteConcurrentWrite(t *testing.T) {
	n := storageTestNode(t, "source", filepath.Join(t.TempDir(), "source"), 11)
	if err := n.storeFile("race.txt", "old"); err != nil {
		t.Fatal(err)
	}
	snapshot := n.snapshotFiles()
	if err := n.storeFile("race.txt", "new"); err != nil {
		t.Fatal(err)
	}
	if err := n.deleteFilesIfUnchanged(snapshot); err != nil {
		t.Fatal(err)
	}
	content, _, found := n.loadFileWithVersion("race.txt")
	if !found || content != "new" {
		t.Fatalf("concurrent write lost: %q found=%v", content, found)
	}
	closeStorageNode(t, n)
}

func TestReplicationOverTCP(t *testing.T) {
	owner, _ := tcpTestNode(t, big.NewInt(20), nil, "")
	backup, _ := tcpTestNode(t, big.NewInt(40), nil, "")
	owner.mu.Lock()
	owner.Successors = []NodeRef{backup.SelfRef}
	owner.mu.Unlock()

	if err := owner.storeFileAndReplicate("tcp-replica.txt", "replicated over RPC"); err != nil {
		t.Fatal(err)
	}
	replica, found := backup.loadReplica("tcp-replica.txt")
	if !found || replica.Content != "replicated over RPC" || !sameNode(replica.Owner, owner.SelfRef) {
		t.Fatalf("backup replica: %+v found=%v", replica, found)
	}
	_, version, found := owner.loadFileWithVersion("tcp-replica.txt")
	if !found || version != replica.Version {
		t.Fatalf("primary/replica versions differ: primary=%d replica=%d", version, replica.Version)
	}
}

func TestPromotionChoosesNewestSurvivingReplica(t *testing.T) {
	nodes, stops := robustTestRing(t)
	name := robustTestOwnerName(t, nodes, 0, "newest-replica")
	version := robustTestStore(t, nodes[0], name, "version one")
	// Only one backup received a newer version before the owner failed.
	if err := nodes[2].storeReplica(name, ReplicaFile{Owner: nodes[0].SelfRef, Content: "version two", Version: version + 1}); err != nil {
		t.Fatal(err)
	}
	stops[0]()
	live := nodes[1:]
	tcpTestRounds(live, 12)
	robustTestRepair(live)
	robustTestLookupAll(t, live, name, "version two", version+1)
	robustTestPlacement(t, live, name, "version two", version+1)
}

func TestReplicaIsPrunedWhenNodeLeavesOwnersSuccessorList(t *testing.T) {
	nodes, _ := robustTestRing(t)
	name := robustTestOwnerName(t, nodes, 0, "old-placement")
	version := robustTestStore(t, nodes[0], name, "still available at owner")
	obsolete := nodes[4]
	if err := obsolete.storeReplica(name, ReplicaFile{Owner: nodes[0].SelfRef, Content: "still available at owner", Version: version}); err != nil {
		t.Fatal(err)
	}
	// Do not prune an old placement until its replacement is confirmed.
	if err := nodes[1].deleteReplicaIfOwned(name, nodes[0].SelfRef, version); err != nil {
		t.Fatal(err)
	}
	obsolete.repairStorage()
	if _, found := obsolete.loadReplica(name); !found {
		t.Fatal("obsolete replica removed before replacement existed")
	}
	robustTestRepair(nodes)
	robustTestPlacement(t, nodes, name, "still available at owner", version)
}

func TestReplicaIsKeptWhileOwnerIsUnavailable(t *testing.T) {
	backup := storageTestNode(t, "backup", filepath.Join(t.TempDir(), "backup"), 71)
	owner := NodeRef{Address: "unreachable-owner", ID: big.NewInt(61)}
	if err := backup.storeReplica("keep-me.txt", ReplicaFile{
		Content: "only surviving copy", Owner: owner, Version: 501,
	}); err != nil {
		t.Fatal(err)
	}
	backup.rpcCall = func(address, method string, request, reply any) error {
		return fmt.Errorf("owner unavailable")
	}
	backup.repairStorage()
	if replica, found := backup.loadReplica("keep-me.txt"); !found || replica.Content != "only surviving copy" {
		t.Fatal("replica was deleted while owner was unreachable")
	}
	closeStorageNode(t, backup)
}

func TestFailedReplicationDoesNotLoseDurablePrimary(t *testing.T) {
	owner := storageTestNode(t, "owner", filepath.Join(t.TempDir(), "owner"), 72)
	backup := NodeRef{Address: "unavailable-backup", ID: big.NewInt(90)}
	owner.mu.Lock()
	owner.Successors = []NodeRef{backup}
	owner.mu.Unlock()
	owner.rpcCall = func(address, method string, request, reply any) error {
		return fmt.Errorf("backup unavailable")
	}
	if err := owner.storeFileAndReplicate("durable.txt", "committed locally"); err == nil {
		t.Fatal("expected incomplete replication to be reported")
	}
	content, _, found := owner.loadFileWithVersion("durable.txt")
	if !found || content != "committed locally" {
		t.Fatal("primary was lost after replica failure")
	}
	closeStorageNode(t, owner)
}
