package main

import (
	"fmt"
	"math/big"
	"testing"
)

func TestRememberContact(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node6",
			ID:      big.NewInt(6),
		},
	}

	ref := NodeRef{
		Address: "node14",
		ID:      big.NewInt(14),
	}

	n.rememberContact(ref)

	if len(n.KBuckets[3]) != 1 {
		t.Fatal("expected one contact in bucket 3")
	}

	if !sameNode(n.KBuckets[3][0], ref) {
		t.Fatal("incorrect contact")
	}
}

func TestRememberContactRefresh(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node6",
			ID:      big.NewInt(6),
		},
	}

	a := NodeRef{Address: "node8", ID: big.NewInt(8)}
	b := NodeRef{Address: "node10", ID: big.NewInt(10)}
	c := NodeRef{Address: "node14", ID: big.NewInt(14)}

	n.rememberContact(a)
	n.rememberContact(b)
	n.rememberContact(c)

	n.rememberContact(a)

	bucket := n.KBuckets[3]

	if len(bucket) != 3 {
		t.Fatal("duplicate contact")
	}

	expected := []NodeRef{b, c, a}

	for i, ref := range expected {
		if !sameNode(bucket[i], ref) {
			t.Fatalf("incorrect contact at index %d", i)
		}
	}
}

func TestRememberContactCapacity(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node0",
			ID:      big.NewInt(0),
		},
	}

	for i := 32; i < 64; i++ {
		n.rememberContact(NodeRef{
			Address: fmt.Sprintf("node%d", i),
			ID:      big.NewInt(int64(i)),
		})
	}

	if len(n.KBuckets[5]) != k {
		t.Fatalf("expected %d contacts", k)
	}
}

func TestRememberContactInvalid(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node6",
			ID:      big.NewInt(6),
		},
	}

	n.rememberContact(n.SelfRef)
	n.rememberContact(NodeRef{})
	n.rememberContact(NodeRef{
		Address: "duplicate",
		ID:      big.NewInt(6),
	})

	for _, bucket := range n.KBuckets {
		if len(bucket) != 0 {
			t.Fatal("invalid contact was inserted")
		}
	}
}
func TestRememberContactFullBucket(t *testing.T) {
	for _, alive := range []bool{true, false} {
		t.Run(fmt.Sprintf("oldest_alive_%t", alive), func(t *testing.T) {
			n := &Node{
				SelfRef: NodeRef{
					Address: "node0",
					ID:      big.NewInt(0),
				},
			}

			for i := 32; i < 32+k; i++ {
				n.rememberContact(NodeRef{
					Address: fmt.Sprintf("node%d", i),
					ID:      big.NewInt(int64(i)),
				})
			}

			n.rpcCall = func(address, method string, request, reply any) error {
				if address != "node32" || method != "Chord.Ping" {
					t.Fatalf("unexpected RPC: %s %s", address, method)
				}

				if !alive {
					return fmt.Errorf("node unavailable")
				}

				reply.(*Ack).OK = true
				return nil
			}

			n.rememberContact(NodeRef{
				Address: "node63",
				ID:      big.NewInt(63),
			})

			bucket := n.KBuckets[5]

			if len(bucket) != k {
				t.Fatal("incorrect bucket size")
			}

			if bucket[0].ID.Int64() != 33 {
				t.Fatal("incorrect oldest contact")
			}

			expected := int64(63)

			if alive {
				expected = 32
			}

			if bucket[len(bucket)-1].ID.Int64() != expected {
				t.Fatal("incorrect last contact")
			}
		})
	}
}
func TestRememberContactConcurrentUpdate(t *testing.T) {
	n := &Node{
		SelfRef: NodeRef{
			Address: "node0",
			ID:      big.NewInt(0),
		},
	}

	for i := 32; i < 32+k; i++ {
		n.rememberContact(NodeRef{
			Address: fmt.Sprintf("node%d", i),
			ID:      big.NewInt(int64(i)),
		})
	}

	n.rpcCall = func(address, method string, request, reply any) error {
		// Simulate a contact update while the ping is in progress.
		n.rememberContact(NodeRef{
			Address: "node32",
			ID:      big.NewInt(32),
		})

		return fmt.Errorf("ping failed")
	}

	n.rememberContact(NodeRef{
		Address: "node63",
		ID:      big.NewInt(63),
	})

	bucket := n.KBuckets[5]

	if len(bucket) != k {
		t.Fatal("incorrect bucket size")
	}

	if bucket[len(bucket)-1].ID.Int64() != 32 {
		t.Fatal("contact update was overwritten")
	}
}
