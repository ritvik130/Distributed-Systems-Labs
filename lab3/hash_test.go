package main

import (
	"math/big"
	"testing"
)

func TestHashString(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"", "da39a3ee5e6b4b0d3255bfef95601890afd80709"},
		{"abc", "a9993e364706816aba3e25717850c26c9cd0d89d"},
		{"hello", "aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d"},
	}

	for _, tt := range tests {
		want, _ := new(big.Int).SetString(tt.want, 16)
		got := hashString(tt.input)

		if got.Cmp(want) != 0 {
			t.Errorf("hashString(%q) = %x, want %x",
				tt.input, got, want)
		}
	}

	a := hashString("10.20.30.40:4080")
	b := hashString("10.20.30.40:4080")
	c := hashString("10.20.30.40:4081")

	if a.Cmp(b) != 0 {
		t.Error("Same address must produce the same ID")
	}

	if a.Cmp(c) == 0 {
		t.Error("These different addresses should produce different IDs")
	}

	if a.Sign() < 0 || a.BitLen() > m {
		t.Error("ID is outside the 160-bit space")
	}
}

func TestBetween(t *testing.T) {
	tests := []struct {
		name              string
		value, start, end int64
		inclusive, want   bool
	}{
		{"normal inside", 21, 12, 32, false, true},
		{"normal below", 4, 12, 32, false, false},
		{"normal above", 45, 12, 32, true, false},
		{"normal start excluded", 12, 12, 32, true, false},
		{"normal end excluded", 32, 12, 32, false, false},
		{"normal end included", 32, 12, 32, true, true},

		{"wrap low", 4, 56, 12, false, true},
		{"wrap high", 60, 56, 12, false, true},
		{"wrap zero", 0, 56, 12, false, true},
		{"wrap outside", 30, 56, 12, true, false},
		{"wrap start excluded", 56, 56, 12, true, false},
		{"wrap end excluded", 12, 56, 12, false, false},
		{"wrap end included", 12, 56, 12, true, true},

		{"equal boundaries included", 12, 12, 12, true, true},
		{"equal boundaries excluded", 12, 12, 12, false, false},
		{"equal boundaries above", 40, 12, 12, false, true},
		{"equal boundaries below", 4, 12, 12, false, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := between(
				big.NewInt(tt.value),
				big.NewInt(tt.start),
				big.NewInt(tt.end),
				tt.inclusive,
			)

			if got != tt.want {
				t.Errorf("got %t, want %t", got, tt.want)
			}
		})
	}
}

func TestBetweenLargeIDs(t *testing.T) {
	limit := new(big.Int).Lsh(big.NewInt(1), m)
	maxID := new(big.Int).Sub(limit, big.NewInt(1))

	if !between(big.NewInt(0), maxID, big.NewInt(4), false) {
		t.Error("Zero must be inside the wraparound interval")
	}

	if between(maxID, maxID, big.NewInt(4), true) {
		t.Error("Start must be excluded")
	}
}

func TestJump(t *testing.T) {
	id := big.NewInt(21)
	distance := big.NewInt(1)

	for i := 1; i <= m; i++ {
		want := new(big.Int).Add(big.NewInt(21), distance)
		got := jump(id, i)

		if got.Cmp(want) != 0 {
			t.Errorf("finger %d: got %s, want %s",
				i, got, want)
		}

		distance.Lsh(distance, 1)
	}

	if id.Cmp(big.NewInt(21)) != 0 {
		t.Error("Jump modified the original ID")
	}
}

func TestJumpWraparound(t *testing.T) {
	limit := new(big.Int).Lsh(big.NewInt(1), m)
	maxID := new(big.Int).Sub(limit, big.NewInt(1))

	tests := []struct {
		finger int
		want   *big.Int
	}{
		{1, big.NewInt(0)},
		{2, big.NewInt(1)},
		{3, big.NewInt(3)},
		{m, new(big.Int).Sub(
			new(big.Int).Lsh(big.NewInt(1), m-1),
			big.NewInt(1),
		)},
	}

	for _, tt := range tests {
		got := jump(maxID, tt.finger)

		if got.Cmp(tt.want) != 0 {
			t.Errorf("finger %d: got %s, want %s",
				tt.finger, got, tt.want)
		}
	}

	if maxID.Cmp(new(big.Int).Sub(limit, big.NewInt(1))) != 0 {
		t.Error("Jump modified the original ID")
	}
}
