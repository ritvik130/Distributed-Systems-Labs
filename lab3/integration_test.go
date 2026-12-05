package main

import (
	"bufio"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// Runs maintenance deterministically while all RPCs use actual TCP sockets.
func tcpTestRounds(nodes []*Node, count int) {
	for i := 0; i < count; i++ {
		for _, n := range nodes {
			n.checkPredecessor()
		}
		for _, n := range nodes {
			n.stabilize()
		}
	}
}

// Computes the expected owner independently of Find and the finger table.
func tcpTestSorted(nodes []*Node) []*Node {
	sorted := append([]*Node(nil), nodes...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].SelfRef.ID.Cmp(sorted[j].SelfRef.ID) < 0 })
	return sorted
}
func tcpTestOwner(nodes []*Node, key *big.Int) NodeRef {
	sorted := tcpTestSorted(nodes)
	for _, n := range sorted {
		if n.SelfRef.ID.Cmp(key) >= 0 {
			return n.SelfRef
		}
	}
	return sorted[0].SelfRef
}
func tcpTestAssertRing(t *testing.T, nodes []*Node) {
	t.Helper()
	sorted := tcpTestSorted(nodes)
	for i, n := range sorted {
		pred, err := getPredecessor(n.SelfRef.Address)
		if err != nil || !pred.HasPredecessor {
			t.Fatalf("N%s predecessor: %+v, %v", n.SelfRef.ID, pred, err)
		}
		tcpTestRef(t, pred.Node, sorted[(i+len(sorted)-1)%len(sorted)].SelfRef)
		succ, err := getSuccessors(n.SelfRef.Address)
		if err != nil {
			t.Fatal(err)
		}
		count := n.Config.SuccessorCount
		if count > len(sorted) {
			count = len(sorted)
		}
		if len(succ.Successors) != count {
			t.Fatalf("N%s: %d successors, want %d", n.SelfRef.ID, len(succ.Successors), count)
		}
		for j, ref := range succ.Successors {
			tcpTestRef(t, ref, sorted[(i+j+1)%len(sorted)].SelfRef)
		}
	}
}
func tcpTestAssertLookups(t *testing.T, nodes []*Node) {
	t.Helper()
	keys := []*big.Int{big.NewInt(0), new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 160), big.NewInt(1))}
	for _, n := range nodes {
		keys = append(keys, n.SelfRef.ID, new(big.Int).Add(n.SelfRef.ID, big.NewInt(1)))
	}
	for _, n := range nodes {
		for _, key := range keys {
			got, err := n.Find(key)
			if err != nil {
				t.Fatalf("N%s Find(%x): %v", n.SelfRef.ID, key, err)
			}
			tcpTestRef(t, got, tcpTestOwner(nodes, key))
		}
	}
}
func TestTCPEightNodeRing(t *testing.T) {
	// Use IDs spread across the actual 160-bit identifier space.
	var nodes []*Node
	var stops []func()
	for _, i := range []int64{0, 4, 2, 6, 1, 5, 3, 7} {
		id := new(big.Int).Lsh(big.NewInt(i), 157)
		var bootstrap *Node
		if len(nodes) > 0 {
			bootstrap = nodes[0]
		}
		n, stop := tcpTestNode(t, id, bootstrap, "")
		nodes = append(nodes, n)
		stops = append(stops, stop)
		tcpTestRounds(nodes, 10)
	}
	tcpTestAssertRing(t, nodes)
	// Verify every finger entry, not only the first one.
	for _, n := range nodes {
		for i := 1; i <= m; i++ {
			n.fixFingers()
		}
		n.mu.Lock()
		fingers := append([]NodeRef(nil), n.FingerTable...)
		n.mu.Unlock()
		for i := 1; i <= m; i++ {
			key := new(big.Int).Add(n.SelfRef.ID, new(big.Int).Lsh(big.NewInt(1), uint(i-1)))
			key.Mod(key, new(big.Int).Lsh(big.NewInt(1), 160))
			tcpTestRef(t, fingers[i], tcpTestOwner(nodes, key))
		}
	}
	tcpTestAssertLookups(t, nodes)
	// Confirm that RPC routing alternatives survive JSON serialization.
	foundAlternative := false
	for _, n := range nodes {
		for _, other := range nodes {
			if other == n {
				continue
			}
			reply, err := findSuccessor(n.SelfRef.Address, other.SelfRef.ID)
			if err != nil {
				t.Fatal(err)
			}
			if !reply.Found && len(reply.Candidates) > 0 {
				foundAlternative = true
				for _, ref := range reply.Candidates {
					tcpTestRef(t, ref, tcpTestOwner(nodes, ref.ID))
				}
				break
			}
		}
		if foundAlternative {
			break
		}
	}
	if !foundAlternative {
		t.Fatal("no routing alternatives returned")
	}
	// Store a file on a surviving owner before shutting down another node.
	filename := "survivor.txt"
	key := hashString(filename)
	owner := tcpTestOwner(nodes, key)
	if err := putFile(owner.Address, filename, "survives unrelated failure"); err != nil {
		t.Fatal(err)
	}
	victim := 1
	if nodes[victim].SelfRef.Address == owner.Address {
		victim = 2
	}
	dead := nodes[victim]
	stops[victim]()
	if err := ping(dead.SelfRef.Address); err == nil {
		t.Fatal("dead node still reachable")
	}
	survivors := append([]*Node(nil), nodes[:victim]...)
	survivors = append(survivors, nodes[victim+1:]...)
	tcpTestRounds(survivors, 10)
	tcpTestAssertRing(t, survivors)
	// Deliberately leave stale finger entries in place after failure.
	tcpTestAssertLookups(t, survivors)
	for _, n := range survivors {
		got, err := n.Find(key)
		if err != nil {
			t.Fatal(err)
		}
		tcpTestRef(t, got, owner)
		r, err := getFile(got.Address, filename)
		if err != nil || !r.Found || r.Content != "survives unrelated failure" {
			t.Fatalf("surviving file: %+v, %v", r, err)
		}
	}
	restarted, _ := tcpTestNode(t, dead.SelfRef.ID, survivors[0], dead.SelfRef.Address)
	survivors = append(survivors, restarted)
	tcpTestRounds(survivors, 10)
	tcpTestAssertRing(t, survivors)
	tcpTestAssertLookups(t, survivors)
}

// Runs main in a child test process, avoiding leaked maintenance goroutines.
func TestChordProcessChild(t *testing.T) {
	if os.Getenv("CHORD_APP_TEST_CHILD") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			os.Args = append([]string{"chord"}, os.Args[i+1:]...)
			main()
			return
		}
	}
	t.Fatal("missing child arguments")
}

type chordTestProcess struct {
	input io.WriteCloser
	lines chan string
}

func tcpTestFreePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return fmt.Sprint(l.Addr().(*net.TCPAddr).Port)
}
func tcpTestProcess(t *testing.T, port, id, bootstrap string) *chordTestProcess {
	t.Helper()
	args := []string{"-test.run=^TestChordProcessChild$", "--", "-a", "127.0.0.1", "-p", port, "--ts", "30", "--tff", "10", "--tcp", "30", "-r", "4", "-i", id, "-data", t.TempDir()}
	if bootstrap != "" {
		args = append(args, "--ja", "127.0.0.1", "--jp", bootstrap)
	}
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), "CHORD_APP_TEST_CHILD=1")
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &chordTestProcess{input: input, lines: make(chan string, 256)}
	go func() {
		defer close(p.lines)
		scanner := bufio.NewScanner(output)
		for scanner.Scan() {
			p.lines <- scanner.Text()
		}
		if err := scanner.Err(); err != nil {
			t.Errorf("reading child process output: %v", err)
		}
	}()
	t.Cleanup(func() {
		input.Close()
		cmd.Process.Kill()
		for range p.lines {
		}
		cmd.Wait()
	})
	p.expect(t, "RPC server listening on")
	return p
}
func (p *chordTestProcess) send(t *testing.T, command string) {
	t.Helper()
	if _, err := fmt.Fprintln(p.input, command); err != nil {
		t.Fatal(err)
	}
}
func (p *chordTestProcess) expect(t *testing.T, want string) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	var seen []string
	for {
		select {
		case line, ok := <-p.lines:
			if !ok {
				t.Fatalf("process ended, expected %q; output: %v", want, seen)
			}
			seen = append(seen, line)
			if strings.Contains(line, want) {
				return
			}
		case <-timer.C:
			t.Fatalf("expected %q; output: %v", want, seen)
		}
	}
}

// Tests independent processes with real periodic maintenance and CLI.
func TestChordCLIProcesses(t *testing.T) {
	port1 := tcpTestFreePort(t)
	p1 := tcpTestProcess(t, port1, "0", "")
	port2 := tcpTestFreePort(t)
	p2 := tcpTestProcess(t, port2, "8000000000000000000000000000000000000000", port1)
	a1, a2 := "127.0.0.1:"+port1, "127.0.0.1:"+port2
	deadline := time.Now().Add(5 * time.Second)
	converged := false
	for time.Now().Before(deadline) {
		s1, e1 := getSuccessors(a1)
		s2, e2 := getSuccessors(a2)
		pr1, e3 := getPredecessor(a1)
		pr2, e4 := getPredecessor(a2)
		if e1 == nil && e2 == nil && e3 == nil && e4 == nil && len(s1.Successors) > 0 && len(s2.Successors) > 0 && s1.Successors[0].Address == a2 && s2.Successors[0].Address == a1 && pr1.HasPredecessor && pr2.HasPredecessor && pr1.Node.Address == a2 && pr2.Node.Address == a1 {
			converged = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !converged {
		t.Fatal("two processes did not converge")
	}
	boundary := new(big.Int).Lsh(big.NewInt(1), 159)
	filename := ""
	for i := 0; i < 1000; i++ {
		name := fmt.Sprintf("test file %d.txt", i)
		key := hashString(name)
		if key.Sign() > 0 && key.Cmp(boundary) <= 0 {
			filename = name
			break
		}
	}
	if filename == "" {
		t.Fatal("could not find filename for node 2")
	}
	path := filepath.Join(t.TempDir(), filename)
	content := "hello from TCP Chord"
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	p1.send(t, "StoreFile "+path)
	p1.expect(t, "Stored "+filename)
	for _, p := range []*chordTestProcess{p1, p2} {
		p.send(t, "Lookup "+filename)
		p.expect(t, content)
	}
	p2.send(t, "PrintState")
	p2.expect(t, "Stored files:")
	p2.expect(t, filename+" (key")
	p2.expect(t, "Fingers:")
	p1.send(t, "Lookup missing-file.txt")
	p1.expect(t, "File not found:")
	p1.send(t, "StoreFile")
	p1.expect(t, "usage: StoreFile")
	p1.send(t, "Lookup")
	p1.expect(t, "usage: Lookup")
	p1.send(t, "UnknownCommand")
	p1.expect(t, "unknown command:")
	local, err := getFile(a1, filename)
	if err != nil || local.Found {
		t.Fatalf("unexpected copy on node 1: %+v, %v", local, err)
	}
	remote, err := getFile(a2, filename)
	if err != nil || !remote.Found || remote.Content != content {
		t.Fatalf("owner copy: %+v, %v", remote, err)
	}
}
