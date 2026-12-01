package main

import (
	"crypto/sha1"
	"math/big"
)

const two = 2

func hashString(input string) *big.Int {
	hasher := sha1.New()
	hasher.Write([]byte(input))

	return new(big.Int).SetBytes(hasher.Sum(nil))

}

func between(value, start, end *big.Int, inclusive bool) bool {
	if end.Cmp(start) > 0 {
		return (start.Cmp(value) < 0 && value.Cmp(end) < 0) || (inclusive && value.Cmp(end) == 0)
	} else {
		return start.Cmp(value) < 0 || value.Cmp(end) < 0 || (inclusive && value.Cmp(end) == 0)
	}
}

var hashMod = new(big.Int).Exp(big.NewInt(two), big.NewInt(m), nil)

func jump(id *big.Int, fingerEntry int) *big.Int {
	fingerEntryMinus1 := big.NewInt(int64(fingerEntry) - 1)
	jump := new(big.Int).Exp(big.NewInt(two), fingerEntryMinus1, nil)
	sum := new(big.Int).Add(id, jump)

	return new(big.Int).Mod(sum, hashMod)
}
