package main

import (
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// Generates a filename with a hash in the requested interval.
func migrationTestName(t *testing.T, prefix string, match func(*big.Int) bool) string {
	t.Helper()
	for i := 0; i < 10000; i++ {
		name := fmt.Sprintf("%s-%d.txt", prefix, i)
		if match(hashString(name)) {
			return name
		}
	}
	t.Fatal("could not find a filename in the requested interval")
	return ""
}

// Creates a stable two-node topology without starting maintenance goroutines.
// Local ID is 0; the other node owns keys in (0, 2^159].
func migrationTestPair(t *testing.T) (*Node, *Node, string, string) {
	t.Helper()
	half := new(big.Int).Lsh(big.NewInt(1), 159)
	n, err := NewNode(Config{Address: "migration-source", IDOverride: "0", SuccessorCount: 4, StorageRoot: t.TempDir()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	other, err := NewNode(Config{Address: "migration-target", IDOverride: half.Text(16), SuccessorCount: 4, StorageRoot: t.TempDir()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	n.create()
	other.create()
	n.Predecessor = &other.SelfRef
	n.Successors = []NodeRef{other.SelfRef, n.SelfRef}
	other.Predecessor = &n.SelfRef
	other.Successors = []NodeRef{n.SelfRef, other.SelfRef}
	moving := migrationTestName(t, "moving", func(id *big.Int) bool { return id.Sign() > 0 && id.Cmp(half) <= 0 })
	staying := migrationTestName(t, "staying", func(id *big.Int) bool { return id.Cmp(half) > 0 })
	return n, other, moving, staying
}

// Checks local storage using the same mutex-protected accessor as production.
func migrationTestFile(t *testing.T, n *Node, name, want string, exists bool) {
	t.Helper()
	got, _, found := n.loadFileWithVersion(name)
	if found != exists || (exists && got != want) {
		t.Fatalf("node %s file %q: got (%q, %v), want (%q, %v)", n.SelfRef.Address, name, got, found, want, exists)
	}
}

// Verifies the actual transfer payload and calls the existing receiving handler.
func migrationTestDeliver(t *testing.T, target *Node, address, method string, request, reply any) {
	t.Helper()
	if address != target.SelfRef.Address || method != "Chord.TransferFiles" {
		t.Fatalf("unexpected RPC: %s %s", address, method)
	}
	args, ok := request.(TransferFilesArgs)
	if !ok {
		t.Fatalf("unexpected transfer arguments: %T", request)
	}
	ack, err := handleTransferFiles(target, args)
	if err != nil {
		t.Fatal(err)
	}
	*reply.(*Ack) = ack
}

func TestMigrationNoWork(t *testing.T) {
	for _, scenario := range []string{"nil_predecessor", "empty_storage", "all_files_owned", "routing_returns_self"} {
		t.Run(scenario, func(t *testing.T) {
			n, _, moving, staying := migrationTestPair(t)
			n.rpcCall = func(address, method string, request, reply any) error {
				t.Fatalf("unexpected RPC: %s %s", address, method)
				return nil
			}
			switch scenario {
			case "nil_predecessor":
				n.Predecessor = nil
				n.storeFile(moving, "keep")
			case "empty_storage":
			case "all_files_owned":
				n.storeFile(staying, "keep")
			case "routing_returns_self":
				n.Successors = []NodeRef{n.SelfRef}
				n.storeFile(moving, "keep")
			}
			n.migrateFiles()
			// These accesses also catch a mutex left locked on an early return.
			if scenario == "nil_predecessor" || scenario == "routing_returns_self" {
				migrationTestFile(t, n, moving, "keep", true)
			} else if scenario == "all_files_owned" {
				migrationTestFile(t, n, staying, "keep", true)
			} else if len(n.fileNames()) != 0 {
				t.Fatal("empty node acquired files")
			}
			_ = n.getPredecessor()
		})
	}
}

func TestMigrationTransferAndDelete(t *testing.T) {
	n, target, moving, staying := migrationTestPair(t)
	second := migrationTestName(t, "second", func(id *big.Int) bool { return id.Sign() > 0 && id.Cmp(target.SelfRef.ID) <= 0 })
	n.storeFile(moving, "hello\n世界")
	n.storeFile(second, "")
	n.storeFile(staying, "local")
	_, movingVersion, _ := n.loadFileWithVersion(moving)
	_, secondVersion, _ := n.loadFileWithVersion(second)
	calls := 0
	n.rpcCall = func(address, method string, request, reply any) error {
		calls++
		want := map[string]string{moving: "hello\n世界", second: ""}
		if !reflect.DeepEqual(request.(TransferFilesArgs).Files, want) {
			t.Fatalf("wrong batch: %+v", request)
		}
		// The source must retain both files until the ACK arrives.
		migrationTestFile(t, n, moving, "hello\n世界", true)
		migrationTestFile(t, n, second, "", true)
		_ = n.getPredecessor()
		migrationTestDeliver(t, target, address, method, request, reply)
		return nil
	}
	n.migrateFiles()
	migrationTestFile(t, n, moving, "", false)
	migrationTestFile(t, n, second, "", false)
	migrationTestFile(t, n, staying, "local", true)
	migrationTestFile(t, target, moving, "hello\n世界", true)
	migrationTestFile(t, target, second, "", true)
	if _, version, found := target.loadFileWithVersion(moving); !found || version != movingVersion {
		t.Fatalf("migration changed primary version: got %d found=%v, want %d", version, found, movingVersion)
	}
	if _, version, found := target.loadFileWithVersion(second); !found || version != secondVersion {
		t.Fatalf("migration changed empty-file version: got %d found=%v, want %d", version, found, secondVersion)
	}
	migrationTestFile(t, target, staying, "", false)
	n.migrateFiles()
	if calls != 1 {
		t.Fatalf("expected one batched transfer, got %d", calls)
	}
}

func TestMigrationRetry(t *testing.T) {
	for _, mode := range []string{"rpc_error", "negative_ack", "lost_ack"} {
		t.Run(mode, func(t *testing.T) {
			n, target, moving, _ := migrationTestPair(t)
			n.storeFile(moving, "payload")
			calls := 0
			n.rpcCall = func(address, method string, request, reply any) error {
				calls++
				if calls == 1 {
					switch mode {
					case "rpc_error":
						return errors.New("simulated unreachable target")
					case "negative_ack":
						*reply.(*Ack) = Ack{OK: false}
						return nil
					case "lost_ack":
						migrationTestDeliver(t, target, address, method, request, reply)
						return errors.New("simulated lost response")
					}
				}
				migrationTestDeliver(t, target, address, method, request, reply)
				return nil
			}
			n.migrateFiles()
			migrationTestFile(t, n, moving, "payload", true)
			migrationTestFile(t, target, moving, "payload", mode == "lost_ack")
			n.migrateFiles()
			migrationTestFile(t, n, moving, "", false)
			migrationTestFile(t, target, moving, "payload", true)
			if calls != 2 {
				t.Fatalf("expected two attempts, got %d", calls)
			}
		})
	}
}

func TestMigrationLookupFailure(t *testing.T) {
	n, target, _, _ := migrationTestPair(t)
	quarter := new(big.Int).Lsh(big.NewInt(1), 158)
	moving := migrationTestName(t, "lookup-failure", func(id *big.Int) bool { return id.Cmp(quarter) > 0 && id.Cmp(target.SelfRef.ID) <= 0 })
	n.Successors = []NodeRef{{Address: "unreachable-hop", ID: quarter}}
	n.storeFile(moving, "keep on lookup failure")
	calls := 0
	n.rpcCall = func(address, method string, request, reply any) error {
		calls++
		if method != "Chord.FindSuccessor" {
			t.Fatalf("unexpected RPC after lookup failure: %s", method)
		}
		return errors.New("simulated routing failure")
	}
	n.migrateFiles()
	if calls == 0 {
		t.Fatal("did not exercise remote lookup failure")
	}
	migrationTestFile(t, n, moving, "keep on lookup failure", true)
}

func TestMigrationPredecessorChanged(t *testing.T) {
	n, target, moving, _ := migrationTestPair(t)
	n.storeFile(moving, "payload")
	n.rpcCall = func(address, method string, request, reply any) error {
		migrationTestDeliver(t, target, address, method, request, reply)
		// A predecessor change while the transfer is in flight must prevent deletion.
		n.mu.Lock()
		n.Predecessor = nil
		n.mu.Unlock()
		return nil
	}
	n.migrateFiles()
	migrationTestFile(t, n, moving, "payload", true)
	migrationTestFile(t, target, moving, "payload", true)
	// The next pass uses the current topology rather than the old event.
	n.mu.Lock()
	n.Predecessor = &target.SelfRef
	n.mu.Unlock()
	n.rpcCall = func(address, method string, request, reply any) error {
		migrationTestDeliver(t, target, address, method, request, reply)
		return nil
	}
	n.migrateFiles()
	migrationTestFile(t, n, moving, "", false)
}

func TestMigrationSourceWriteDuringTransfer(t *testing.T) {
	n, target, moving, _ := migrationTestPair(t)
	n.storeFile(moving, "version 1")
	calls := 0
	n.rpcCall = func(address, method string, request, reply any) error {
		calls++
		migrationTestDeliver(t, target, address, method, request, reply)
		if calls == 1 {
			// Run a competing writer before the first transfer returns.
			done := make(chan struct{})
			go func() {
				n.storeFile(moving, "version 2")
				close(done)
			}()
			<-done
		}
		return nil
	}
	n.migrateFiles()
	migrationTestFile(t, n, moving, "version 2", true)
	migrationTestFile(t, target, moving, "version 1", true)
	n.migrateFiles()
	migrationTestFile(t, n, moving, "", false)
	migrationTestFile(t, target, moving, "version 2", true)
}

// Starts with one node containing files, then checks redistribution over TCP.
// Reuses the existing TCP helpers in rpc_test.go and integration_test.go.
func TestMigrationTCPMultipleJoins(t *testing.T) {
	for _, initial := range []int64{0, 4} {
		t.Run(fmt.Sprintf("initial-%d", initial), func(t *testing.T) {
			id := func(i int64) *big.Int { return new(big.Int).Lsh(big.NewInt(i), 157) }
			source, _ := tcpTestNode(t, id(initial), nil, "")
			allFiles := make(map[string]string)
			for i := int64(0); i < 4; i++ {
				// Choose at least one key in each quarter of the ring.
				lo, hi := id(2*i), id(2*i+2)
				name := migrationTestName(t, fmt.Sprintf("quarter-%d", i), func(key *big.Int) bool { return key.Cmp(lo) > 0 && key.Cmp(hi) <= 0 })
				content := fmt.Sprintf("content %d\n", i)
				allFiles[name] = content
				if err := putFile(source.SelfRef.Address, name, content); err != nil {
					t.Fatal(err)
				}
			}
			source.migrateFiles() // nil predecessor: nothing should move.
			for name, content := range allFiles {
				migrationTestFile(t, source, name, content, true)
			}
			nodes := []*Node{source}
			for _, i := range []int64{2, 6, 0, 4} {
				if i == initial {
					continue
				}
				n, _ := tcpTestNode(t, id(i), source, "")
				nodes = append(nodes, n)
				tcpTestRounds(nodes, 12)
			}
			tcpTestAssertRing(t, nodes)
			// Multiple joins happened before any file redistribution.
			source.migrateFiles()
			for name, content := range allFiles {
				want := tcpTestOwner(nodes, hashString(name))
				for _, n := range nodes {
					owner, err := n.Find(hashString(name))
					if err != nil {
						t.Fatal(err)
					}
					tcpTestRef(t, owner, want)
					reply, err := getFile(n.SelfRef.Address, name)
					if err != nil || reply.Found != (n.SelfRef.Address == want.Address) || (reply.Found && reply.Content != content) {
						t.Fatalf("file %s at %s: %+v, %v; owner %s", name, n.SelfRef.Address, reply, err, want.Address)
					}
				}
			}
		})
	}
}

// Exercises the real startMaintenance() and periodic migration in child processes.
func TestMigrationPeriodicTCP(t *testing.T) {
	p1port := tcpTestFreePort(t)
	p1 := tcpTestProcess(t, p1port, "0", "")
	a1 := "127.0.0.1:" + p1port
	half := new(big.Int).Lsh(big.NewInt(1), 159)
	name := migrationTestName(t, "periodic-migration", func(key *big.Int) bool { return key.Sign() > 0 && key.Cmp(half) <= 0 })
	path := filepath.Join(t.TempDir(), name)
	const content = "file stored before joining"
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	p1.send(t, "StoreFile "+path)
	p1.expect(t, "Stored "+name)
	before, err := getFile(a1, name)
	if err != nil || !before.Found || before.Content != content {
		t.Fatalf("file not stored on original node: %+v, %v", before, err)
	}
	p2port := tcpTestFreePort(t)
	p2 := tcpTestProcess(t, p2port, half.Text(16), p1port)
	a2 := "127.0.0.1:" + p2port
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		old, e1 := getFile(a1, name)
		new, e2 := getFile(a2, name)
		if e1 == nil && e2 == nil && !old.Found && new.Found && new.Content == content {
			for _, p := range []*chordTestProcess{p1, p2} {
				p.send(t, "Lookup "+name)
				p.expect(t, content)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("periodic maintenance did not migrate the file to the new owner")
}

// Diagnostic for the unresolved policy for concurrent writes at the destination.
// Run separately with CHORD_TEST_DESTINATION_WRITE=1; this exposes stale overwrites
// in the current unconditional TransferFiles handler rather than hiding them.
func TestMigrationDestinationWriteDuringTransfer(t *testing.T) {
	if os.Getenv("CHORD_TEST_DESTINATION_WRITE") != "1" {
		t.Skip("optional concurrent destination-write regression; requires an agreed overwrite/version policy")
	}
	n, target, moving, _ := migrationTestPair(t)
	n.storeFile(moving, "old value")
	n.rpcCall = func(address, method string, request, reply any) error {
		// A newer StoreFile arrives at the new owner before the old transfer.
		target.storeFile(moving, "new value")
		migrationTestDeliver(t, target, address, method, request, reply)
		return nil
	}
	n.migrateFiles()
	migrationTestFile(t, target, moving, "new value", true)
}

func TestMigrationEquivalentPredecessorReplacement(t *testing.T) {
	n, target, moving, _ := migrationTestPair(t)
	if err := n.storeFile(moving, "payload"); err != nil {
		t.Fatal(err)
	}
	n.rpcCall = func(address, method string, request, reply any) error {
		migrationTestDeliver(t, target, address, method, request, reply)
		n.mu.Lock()
		replacement := *n.Predecessor
		n.Predecessor = &replacement
		n.mu.Unlock()
		return nil
	}
	n.migrateFiles()
	migrationTestFile(t, n, moving, "payload", true)
	migrationTestFile(t, target, moving, "payload", true)
}
