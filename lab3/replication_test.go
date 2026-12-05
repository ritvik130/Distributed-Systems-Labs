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
	n := storageTestNode(t, "successor", filepath.Join(t.TempDir(), "successor"), 10)
	failed := NodeRef{Address: "failed-owner", ID: big.NewInt(9)}
	if err := n.storeReplica("owned.txt", ReplicaFile{Content: "recover me", Owner: failed, Version: 123456789}); err != nil {
		t.Fatal(err)
	}
	n.create()
	n.promoteReplicas(failed)
	content, version, found := n.loadFileWithVersion("owned.txt")
	if !found || content != "recover me" || version != 123456789 {
		t.Fatalf("promotion result: %q v%d found=%v", content, version, found)
	}
	if _, found := n.loadReplica("owned.txt"); found {
		t.Fatal("promoted replica was not removed")
	}
	closeStorageNode(t, n)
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
	content, found := n.loadFile("race.txt")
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
	n := storageTestNode(t, "successor", filepath.Join(t.TempDir(), "successor"), 50)
	failed := NodeRef{Address: "failed-owner", ID: big.NewInt(49)}
	other := NodeRef{Address: "other-successor", ID: big.NewInt(60)}
	n.mu.Lock()
	n.Successors = []NodeRef{other}
	n.mu.Unlock()
	if err := n.storeReplica("latest.txt", ReplicaFile{Content: "version one", Owner: failed, Version: 100}); err != nil {
		t.Fatal(err)
	}
	n.rpcCall = func(address, method string, request, reply any) error {
		if address != other.Address {
			t.Fatalf("unexpected target %s", address)
		}
		switch method {
		case "Chord.GetReplicaFile":
			*reply.(*GetReplicaFileReply) = GetReplicaFileReply{Found: true, Replica: ReplicaFile{Content: "version two", Owner: failed, Version: 200}}
		case "Chord.PutReplicaFile":
			args := request.(PutReplicaFileArgs)
			if args.Replica.Content != "version two" || args.Replica.Version != 200 {
				t.Fatalf("re-replicated stale value: %+v", args.Replica)
			}
			*reply.(*Ack) = Ack{OK: true}
		default:
			t.Fatalf("unexpected RPC method %s", method)
		}
		return nil
	}
	n.promoteReplicas(failed)
	content, version, found := n.loadFileWithVersion("latest.txt")
	if !found || content != "version two" || version != 200 {
		t.Fatalf("promoted %q v%d found=%v", content, version, found)
	}
	closeStorageNode(t, n)
}

func TestReplicaIsPrunedWhenNodeLeavesOwnersSuccessorList(t *testing.T) {
	backup := storageTestNode(t, "backup", filepath.Join(t.TempDir(), "backup"), 70)
	owner := NodeRef{Address: "owner", ID: big.NewInt(60)}
	if err := backup.storeReplica("old-placement.txt", ReplicaFile{
		Content: "still available at owner", Owner: owner, Version: 500,
	}); err != nil {
		t.Fatal(err)
	}
	backup.rpcCall = func(address, method string, request, reply any) error {
		if address != owner.Address || method != "Chord.GetSuccessors" {
			t.Fatalf("unexpected RPC %s %s", method, address)
		}
		*reply.(*GetSuccessorsReply) = GetSuccessorsReply{Successors: []NodeRef{{Address: "new-backup", ID: big.NewInt(80)}}}
		return nil
	}
	backup.repairStorage()
	if _, found := backup.loadReplica("old-placement.txt"); found {
		t.Fatal("replica was retained after this node left the owner's successor list")
	}
	closeStorageNode(t, backup)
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
