package main

import (
	"math/big"
	"strings"
	"testing"
	"time"
)

func TestNewNode(t *testing.T) {
	cfg := Config{
		Address:            "127.0.0.1:4170",
		StabilizeInterval:  time.Second,
		FixFingersInterval: time.Second,
		CheckPredInterval:  time.Second,
		SuccessorCount:     4,
	}

	called := false

	mockRPC := func(address, method string, request, reply any) error {
		called = true
		return nil
	}

	n, err := NewNode(cfg, mockRPC)
	if err != nil {
		t.Fatal(err)
	}

	if n.SelfRef.Address != cfg.Address ||
		n.SelfRef.ID == nil ||
		n.SelfRef.ID.Cmp(hashString(cfg.Address)) != 0 {
		t.Fatal("incorrect node identity")
	}

	if n.Config != cfg {
		t.Error("incorrect config")
	}

	if len(n.Successors) != 0 || cap(n.Successors) != cfg.SuccessorCount {
		t.Error("incorrect initial successor slice")
	}

	if n.Predecessor != nil {
		t.Error("predecessor must be nil")
	}

	if len(n.FingerTable) != m+1 {
		t.Fatalf("finger table length = %d, want %d",
			len(n.FingerTable), m+1)
	}

	for i, finger := range n.FingerTable {
		if finger.ID != nil || finger.Address != "" {
			t.Errorf("finger %d must be empty", i)
		}
	}

	if n.Files == nil || len(n.Files) != 0 {
		t.Error("files must be an initialized empty map")
	}

	if n.nextFinger != 0 {
		t.Error("nextFinger must be zero")
	}

	if n.rpcCall == nil {
		t.Fatal("RPC function was not initialized")
	}

	if called {
		t.Fatal("NewNode should not make RPC calls")
	}

	if err := n.rpcCall(cfg.Address, "Chord.Ping", nil, nil); err != nil || !called {
		t.Error("injected RPC function was not used")
	}
}

func TestNewNodeIDOverride(t *testing.T) {
	tests := []struct {
		input string
		want  *big.Int
	}{
		{"0", big.NewInt(0)},
		{"1", big.NewInt(1)},
		{"15", big.NewInt(21)},
		{"ff", big.NewInt(255)},
		{strings.Repeat("f", 40), new(big.Int).Sub(hashMod, big.NewInt(1))},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			n, err := NewNode(Config{
				Address:        "127.0.0.1:4170",
				IDOverride:     tt.input,
				SuccessorCount: 4,
			}, nil)

			if err != nil {
				t.Fatal(err)
			}

			if n.SelfRef.ID == nil || n.SelfRef.ID.Cmp(tt.want) != 0 {
				t.Errorf("ID = %v, want %v",
					n.SelfRef.ID, tt.want)
			}
		})
	}
}

func TestNewNodeInvalidID(t *testing.T) {
	tests := []string{
		"xyz",
		"-1",
		"1" + strings.Repeat("0", 40),
	}

	for _, input := range tests {
		t.Run(input, func(t *testing.T) {
			n, err := NewNode(Config{
				Address:        "127.0.0.1:4170",
				IDOverride:     input,
				SuccessorCount: 4,
			}, nil)

			if err == nil || n != nil {
				t.Error("expected nil node and an error")
			}
		})
	}
}

func TestCreate(t *testing.T) {
	n, err := NewNode(Config{
		Address:        "127.0.0.1:4170",
		IDOverride:     "15",
		SuccessorCount: 4,
	}, nil)

	if err != nil {
		t.Fatal(err)
	}

	n.create()

	if n.Predecessor != nil {
		t.Error("predecessor must remain nil")
	}

	if len(n.Successors) != 4 {
		t.Fatalf("successor count = %d, want 4",
			len(n.Successors))
	}

	for i, successor := range n.Successors {
		if successor.ID == nil ||
			successor.ID.Cmp(n.SelfRef.ID) != 0 ||
			successor.Address != n.SelfRef.Address {
			t.Errorf("successor %d must point to self", i)
		}
	}

	if len(n.FingerTable) != m+1 {
		t.Fatal("incorrect finger table length")
	}

	if n.FingerTable[0].ID != nil ||
		n.FingerTable[0].Address != "" {
		t.Error("finger 0 must remain unused")
	}

	for i := 1; i <= m; i++ {
		finger := n.FingerTable[i]

		if finger.ID == nil ||
			finger.ID.Cmp(n.SelfRef.ID) != 0 ||
			finger.Address != n.SelfRef.Address {
			t.Errorf("finger %d must point to self", i)
		}
	}

	if n.nextFinger != 0 {
		t.Error("nextFinger must remain zero")
	}

	if n.Files == nil || len(n.Files) != 0 {
		t.Error("files must remain initialized and empty")
	}
}

func TestCreateSuccessorCounts(t *testing.T) {
	for _, count := range []int{1, 4, 32} {
		n, err := NewNode(Config{
			Address:        "127.0.0.1:4170",
			SuccessorCount: count,
		}, nil)

		if err != nil {
			t.Fatal(err)
		}

		n.create()

		if len(n.Successors) != count {
			t.Errorf("successor count = %d, want %d",
				len(n.Successors), count)
		}

		for i, successor := range n.Successors {
			if successor.ID == nil ||
				successor.ID.Cmp(n.SelfRef.ID) != 0 ||
				successor.Address != n.SelfRef.Address {
				t.Errorf("count %d: successor %d must point to self",
					count, i)
			}
		}
	}
}
