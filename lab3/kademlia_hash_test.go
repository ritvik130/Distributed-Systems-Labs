package main

import (
	"math/big"
	"testing"
)

func TestXORDistance(t *testing.T) {
	tests := []struct {
		a, b, want int64
	}{
		{6, 4, 2},
		{6, 14, 8},
		{21, 26, 15},
		{26, 32, 58},
		{6, 6, 0},
		{0, 15, 15},
	}

	for _, tt := range tests {
		a := big.NewInt(tt.a)
		b := big.NewInt(tt.b)

		got := xorDistance(a, b)

		if got.Cmp(big.NewInt(tt.want)) != 0 {
			t.Errorf("xorDistance(%d, %d) = %s, want %d",
				tt.a, tt.b, got, tt.want)
		}

		if a.Int64() != tt.a || b.Int64() != tt.b {
			t.Error("xorDistance modified the original IDs")
		}
	}
}

func TestBucketIndex(t *testing.T) {
	tests := []struct {
		a, b int64
		want int
	}{
		{6, 6, -1},
		{6, 7, 0},
		{6, 4, 1},
		{6, 5, 1},
		{6, 0, 2},
		{6, 14, 3},
		{0, 15, 3},
	}

	for _, tt := range tests {
		got := bucketIndex(big.NewInt(tt.a), big.NewInt(tt.b))

		if got != tt.want {
			t.Errorf("bucketIndex(%d, %d) = %d, want %d",
				tt.a, tt.b, got, tt.want)
		}
	}
}

func TestBucketIndex160Bit(t *testing.T) {
	zero := big.NewInt(0)

	for i := 0; i < m; i++ {
		id := new(big.Int).Lsh(big.NewInt(1), uint(i))

		if got := bucketIndex(zero, id); got != i {
			t.Errorf("bucketIndex for bit %d = %d", i, got)
		}
	}
}
