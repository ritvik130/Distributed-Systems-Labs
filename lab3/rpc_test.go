package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// Starts a real TCP server on an available loopback port.
func tcpTestNode(t *testing.T, id *big.Int, bootstrap *Node, address string) (*Node, func()) {
	t.Helper()
	if address == "" {
		address = "127.0.0.1:0"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var once sync.Once
	started := false
	stop := func() {
		once.Do(func() {
			listener.Close()
			if started {
				<-done
			}
		})
	}
	t.Cleanup(stop)
	n, err := NewNode(Config{Address: listener.Addr().String(), IDOverride: id.Text(16), SuccessorCount: 4, StabilizeInterval: 20 * time.Millisecond, FixFingersInterval: 5 * time.Millisecond, CheckPredInterval: 20 * time.Millisecond, StorageRoot: t.TempDir()}, call)
	if err != nil {
		t.Fatal(err)
	}
	if bootstrap == nil {
		n.create()
	} else if err := n.join(bootstrap.SelfRef.Address); err != nil {
		t.Fatal(err)
	}
	started = true
	go func() { defer close(done); rpcServer(listener, n) }()
	if err := ping(n.SelfRef.Address); err != nil {
		t.Fatal(err)
	}
	return n, stop
}

func tcpTestRef(t *testing.T, got, want NodeRef) {
	t.Helper()
	if got.ID == nil || want.ID == nil || got.ID.Cmp(want.ID) != 0 || got.Address != want.Address {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

// Checks all topology RPCs, including full 160-bit ID serialization.
func TestTCPRPCMethods(t *testing.T) {
	id := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 160), big.NewInt(1))
	n, _ := tcpTestNode(t, id, nil, "")
	address := n.SelfRef.Address
	if err := ping(address); err != nil {
		t.Fatal(err)
	}
	p, err := getPredecessor(address)
	if err != nil || p.HasPredecessor {
		t.Fatalf("initial predecessor: %+v, %v", p, err)
	}
	s, err := getSuccessors(address)
	if err != nil || len(s.Successors) == 0 {
		t.Fatalf("successors: %+v, %v", s, err)
	}
	for _, ref := range s.Successors {
		tcpTestRef(t, ref, n.SelfRef)
	}
	candidate := NodeRef{Address: "127.0.0.1:12345", ID: new(big.Int).Sub(id, big.NewInt(1))}
	if err := notify(address, candidate); err != nil {
		t.Fatal(err)
	}
	p, err = getPredecessor(address)
	if err != nil || !p.HasPredecessor {
		t.Fatalf("notify: %+v, %v", p, err)
	}
	tcpTestRef(t, p.Node, candidate)
	if err := notify(address, n.SelfRef); err != nil {
		t.Fatal(err)
	}
	p, err = getPredecessor(address)
	if err != nil || !p.HasPredecessor {
		t.Fatalf("self notify: %+v, %v", p, err)
	}
	tcpTestRef(t, p.Node, candidate)
	for _, key := range []*big.Int{big.NewInt(0), id, new(big.Int).Rsh(id, 1)} {
		var reply FindNodeReply
		err := call(address, "Kademlia.FindNode", FindNodeArgs{Target: key, Sender: candidate}, &reply)
		if err != nil {
			t.Fatal(err)
		}
		tcpTestRef(t, reply.Node, n.SelfRef)
		if len(reply.Contacts) != 1 {
			t.Fatalf("expected one contact, got %d", len(reply.Contacts))
		}
		tcpTestRef(t, reply.Contacts[0], candidate)
	}
}

// Checks errors sent by the server, not just connection failures.
func TestTCPRPCErrors(t *testing.T) {
	n, stop := tcpTestNode(t, big.NewInt(4), nil, "")
	address := n.SelfRef.Address
	cases := []struct {
		method string
		args   any
		want   string
	}{
		{"Chord.Unknown", Empty{}, "Unknown RPC method"},
		{"Chord.Notify", NotifyArgs{}, ""},
		{"Kademlia.FindNode", FindNodeArgs{}, ""},
		{"Chord.PutFile", PutFileArgs{}, "empty filename"},
		{"Chord.GetFile", GetFileArgs{}, "empty filename"},
	}
	for _, method := range []string{"Chord.Notify", "Kademlia.FindNode", "Chord.PutFile", "Chord.GetFile", "Chord.TransferFiles"} {
		cases = append(cases, struct {
			method string
			args   any
			want   string
		}{method, "wrong payload type", "invalid"})
	}
	for i, tc := range cases {
		t.Run(fmt.Sprintf("%d_%s", i, tc.method), func(t *testing.T) {
			var ack Ack
			err := call(address, tc.method, tc.args, &ack)
			var remote *RemoteError
			if !errors.As(err, &remote) || remote.Method != tc.method || remote.Message == "" || !strings.Contains(remote.Message, tc.want) {
				t.Fatalf("expected remote error for %s, got %v", tc.method, err)
			}
			if !strings.Contains(remote.Error(), tc.method) {
				t.Fatal(remote.Error())
			}
		})
	}
	// An invalid local argument must fail serialization.
	if err := call(address, "Chord.Ping", make(chan int), &Ack{}); err == nil {
		t.Fatal("unsupported JSON argument accepted")
	}
	// A malformed wire request must not bring down the listener.
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	conn.SetDeadline(time.Now().Add(time.Second))
	_, err = io.WriteString(conn, "not-json\n")
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	var buf [1]byte
	_, err = conn.Read(buf[:])
	conn.Close()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("malformed request should close connection, got %v", err)
	}
	if err := ping(address); err != nil {
		t.Fatal(err)
	}
	stop()
	if err := ping(address); err == nil {
		t.Fatal("ping succeeded after listener closed")
	}
}

// A scripted peer exercises client-side error handling.
func tcpTestReplyPeer(t *testing.T, reply string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(rpcTimeout))
		var request Request
		if json.NewDecoder(conn).Decode(&request) == nil {
			io.WriteString(conn, reply)
		}
	}()
	t.Cleanup(func() { listener.Close(); <-done })
	return listener.Addr().String()
}

func TestTCPRPCClientBadReplies(t *testing.T) {
	for _, tc := range []struct{ name, wire string }{
		{"bad_json", "not-json\n"},
		{"bad_payload", `{"success":true,"payload":"wrong"}` + "\n"},
		{"negative_ack", `{"success":true,"payload":{"OK":false}}` + "\n"},
		{"remote_error", `{"success":false,"error":"rejected"}` + "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := ping(tcpTestReplyPeer(t, tc.wire)); err == nil {
				t.Fatal("invalid reply accepted")
			}
		})
	}
	for _, tc := range []struct {
		name string
		fn   func(string) error
	}{
		{"notify", func(a string) error { return notify(a, NodeRef{ID: big.NewInt(1), Address: a}) }},
		{"put", func(a string) error { return putFile(a, "x", "y") }},
		{"transfer", func(a string) error { return transferFiles(a, map[string]string{"x": "y"}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, wire := range []string{`{"success":true,"payload":{"OK":false}}` + "\n", `{"success":false,"error":"rejected"}` + "\n"} {
				if err := tc.fn(tcpTestReplyPeer(t, wire)); err == nil {
					t.Fatal("negative reply accepted")
				}
			}
		})
	}
	if err := call(tcpTestReplyPeer(t, `{"success":true}`+"\n"), "Chord.Ping", Empty{}, nil); err != nil {
		t.Fatal(err)
	}
}

// A peer that never replies must not block a lookup indefinitely.
func TestTCPRPCTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(2 * rpcTimeout))
		io.Copy(io.Discard, conn)
	}()
	start := time.Now()
	err = ping(listener.Addr().String())
	elapsed := time.Since(start)
	listener.Close()
	<-done
	if err == nil || elapsed > rpcTimeout+2*time.Second {
		t.Fatalf("timeout: %v after %v", err, elapsed)
	}
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("expected timeout error, got %v", err)
	}
}
