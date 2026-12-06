package main

import (
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestStorageLocal(t *testing.T) {
	n, err := NewNode(Config{Address: "127.0.0.1:5001", SuccessorCount: 4, StorageRoot: t.TempDir()}, call)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, found := n.loadFileWithVersion("missing"); found {
		t.Fatal("missing file reported present")
	}
	n.storeFile("z.txt", "first")
	n.storeFile("a.txt", "")
	n.storeFile("z.txt", "updated")
	if content, _, found := n.loadFileWithVersion("z.txt"); !found || content != "updated" {
		t.Fatalf("got %q, %v", content, found)
	}
	if content, _, found := n.loadFileWithVersion("a.txt"); !found || content != "" {
		t.Fatalf("empty file: %q, %v", content, found)
	}
	names := n.fileNames()
	if !reflect.DeepEqual(names, []string{"a.txt", "z.txt"}) {
		t.Fatal(names)
	}
	names[0] = "changed"
	if !reflect.DeepEqual(n.fileNames(), []string{"a.txt", "z.txt"}) {
		t.Fatal("snapshot changed storage")
	}
}

func TestStorageTCP(t *testing.T) {
	n, _ := tcpTestNode(t, big.NewInt(4), nil, "")
	address := n.SelfRef.Address
	content := "hello\nUnicode: åäö čćž 世界\n\"quoted\"\n"
	if err := putFile(address, "text.txt", content); err != nil {
		t.Fatal(err)
	}
	r, err := getFile(address, "text.txt")
	if err != nil || !r.Found || r.Content != content {
		t.Fatalf("reply: %+v, %v", r, err)
	}
	if err := putFile(address, "text.txt", ""); err != nil {
		t.Fatal(err)
	}
	r, err = getFile(address, "text.txt")
	if err != nil || !r.Found || r.Content != "" {
		t.Fatalf("empty file: %+v, %v", r, err)
	}
	r, err = getFile(address, "missing")
	if err != nil || r.Found {
		t.Fatalf("missing file: %+v, %v", r, err)
	}
	// This checks the existing batch RPC only, not ownership migration.
	if err := transferFiles(address, map[string]string{"a.txt": "A", "b.txt": "B"}); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"a.txt": "A", "b.txt": "B"} {
		if got, _, ok := n.loadFileWithVersion(name); !ok || got != want {
			t.Fatalf("%s: %q, %v", name, got, ok)
		}
	}
}

// Concurrent RPC handlers must use the same storage mutex.
func TestStorageConcurrentTCP(t *testing.T) {
	n, _ := tcpTestNode(t, big.NewInt(4), nil, "")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 12; j++ {
				name := fmt.Sprintf("file-%d-%d", i, j)
				content := "content " + name
				if err := putFile(n.SelfRef.Address, name, content); err != nil {
					t.Error(err)
					return
				}
				r, err := getFile(n.SelfRef.Address, name)
				if err != nil || !r.Found || r.Content != content {
					t.Errorf("%s: %+v, %v", name, r, err)
					return
				}
				_ = n.fileNames()
			}
		}(i)
	}
	wg.Wait()
	if got := len(n.fileNames()); got != 96 {
		t.Fatalf("stored %d files, want 96", got)
	}
}

// Exercise command handlers in the parent process for statement coverage.
func TestStorageCommands(t *testing.T) {
	n, _ := tcpTestNode(t, big.NewInt(0), nil, "")
	path := filepath.Join(t.TempDir(), "local.txt")
	if err := os.WriteFile(path, []byte("local content"), 0600); err != nil {
		t.Fatal(err)
	}
	storeFileCommand(n, path)
	if content, _, found := n.loadFileWithVersion("local.txt"); !found || content != "local content" {
		t.Fatalf("%q, %v", content, found)
	}
	lookupCommand(n, "local.txt")
	lookupCommand(n, "missing.txt")
	storeFileCommand(n, path+".missing")
	printState(n)
	if !strings.Contains(nodeInfo(n.SelfRef), "IP 127.0.0.1") {
		t.Fatal(nodeInfo(n.SelfRef))
	}
	if !strings.Contains(nodeInfo(NodeRef{Address: "invalid", ID: big.NewInt(1)}), "address invalid") {
		t.Fatal("missing address fallback")
	}
	other, _ := tcpTestNode(t, new(big.Int).Lsh(big.NewInt(1), 159), n, "")
	tcpTestRounds([]*Node{n, other}, 6)
	for i := 0; i < 1000; i++ {
		filename := fmt.Sprintf("remote-%d.txt", i)
		key := hashString(filename)
		if key.Sign() == 0 || key.Cmp(other.SelfRef.ID) > 0 {
			continue
		}
		path = filepath.Join(t.TempDir(), filename)
		if err := os.WriteFile(path, []byte("remote content"), 0600); err != nil {
			t.Fatal(err)
		}
		storeFileCommand(n, path)
		if content, _, found := other.loadFileWithVersion(filename); !found || content != "remote content" {
			t.Fatalf("remote: %q, %v", content, found)
		}
		if _, _, found := n.loadFileWithVersion(filename); found {
			t.Fatal("non-owner stored remote file")
		}
		lookupCommand(n, filename)
		return
	}
	t.Fatal("no filename owned by second node")
}

func TestStorageRejectsUnsafeFilenames(t *testing.T) {
	n := storageTestNode(t, "safe-storage", filepath.Join(t.TempDir(), "node"), 73)
	defer closeStorageNode(t, n)
	for _, name := range []string{"", ".", "..", "../escape.txt", "/tmp/escape.txt", "nested/file.txt", `nested\\file.txt`, ".chord-tmp-user"} {
		if err := n.storeFile(name, "must not be written"); err == nil {
			t.Errorf("accepted unsafe filename %q", name)
		}
	}
}

func TestVersionedPrimaryRejectsZeroAndConflictingEqualVersion(t *testing.T) {
	n := storageTestNode(t, "version-check", filepath.Join(t.TempDir(), "node"), 74)
	defer closeStorageNode(t, n)
	if err := n.storeFileWithVersion("version.txt", "first", 0); err == nil {
		t.Fatal("accepted version zero")
	}
	if err := n.storeFileWithVersion("version.txt", "first", 900); err != nil {
		t.Fatal(err)
	}
	if err := n.storeFileWithVersion("version.txt", "different", 900); err == nil {
		t.Fatal("accepted conflicting content at the same version")
	}
}

func TestReplicaRejectsEqualVersionConflict(t *testing.T) {
	n := storageTestNode(t, "replica-conflict", filepath.Join(t.TempDir(), "node"), 75)
	defer closeStorageNode(t, n)
	owner := NodeRef{Address: "owner", ID: big.NewInt(76)}
	if err := n.storeReplica("conflict.txt", ReplicaFile{Content: "first", Owner: owner, Version: 901}); err != nil {
		t.Fatal(err)
	}
	if err := n.storeReplica("conflict.txt", ReplicaFile{Content: "different", Owner: owner, Version: 901}); err == nil {
		t.Fatal("accepted conflicting replica content at the same version")
	}
}

func TestStorageAllowsLegitimateTmpExtension(t *testing.T) {
	root := filepath.Join(t.TempDir(), "node")
	n := storageTestNode(t, "tmp-extension", root, 77)
	if err := n.storeFile("notes.tmp", "real user file"); err != nil {
		t.Fatal(err)
	}
	closeStorageNode(t, n)
	recovered := storageTestNode(t, "tmp-extension", root, 77)
	defer closeStorageNode(t, recovered)
	if content, _, found := recovered.loadFileWithVersion("notes.tmp"); !found || content != "real user file" {
		t.Fatalf(".tmp file was not recovered: %q, found=%v", content, found)
	}
}

func TestJSONPrimaryFileIsLoaded(t *testing.T) {
	root := filepath.Join(t.TempDir(), "node")
	primaryDir := filepath.Join(root, "primary")

	if err := os.MkdirAll(primaryDir, 0700); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(primaryDir, "hello.txt")
	data := []byte(`{"content":"Hello","version":100}`)

	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}

	n := storageTestNode(t, "json", root, 78)
	defer closeStorageNode(t, n)

	content, version, found := n.loadFileWithVersion("hello.txt")

	if !found || content != "Hello" || version != 100 {
		t.Fatalf("file not recovered: %q v%d found=%v", content, version, found)
	}
}
