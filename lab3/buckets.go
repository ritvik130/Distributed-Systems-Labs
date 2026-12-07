package main

import (
	"math/big"
	"sort"
)

const k = 20

// Adds or refreshes a contact in the appropriate k-bucket.
func (n *Node) rememberContact(ref NodeRef) {
	if ref.ID == nil || ref.Address == "" {
		return
	}

	if ref.Address == n.SelfRef.Address {
		return
	}

	index := bucketIndex(n.SelfRef.ID, ref.ID)

	if index < 0 || index >= m {
		return
	}

	n.mu.Lock()

	bucket := n.KBuckets[index]

	// Move an existing contact to the end of the bucket.
	for i, contact := range bucket {
		if contact.ID.Cmp(ref.ID) == 0 {
			copy(bucket[i:], bucket[i+1:])
			bucket[len(bucket)-1] = ref
			n.bucketRevision[index]++

			n.mu.Unlock()
			return
		}
	}

	// Append a new contact if there is available space.
	if len(bucket) < k {
		n.KBuckets[index] = append(bucket, ref)
		n.bucketRevision[index]++

		n.mu.Unlock()
		return
	}

	// The bucket is full. Check its oldest contact.
	oldest := bucket[0]
	revision := n.bucketRevision[index]

	n.mu.Unlock()

	if n.rpcCall == nil {
		return
	}

	var ack Ack

	err := n.rpcCall(oldest.Address, "Chord.Ping", Empty{}, &ack)

	n.mu.Lock()
	defer n.mu.Unlock()

	// Abort if the bucket changed during the RPC.
	if n.bucketRevision[index] != revision {
		return
	}

	bucket = n.KBuckets[index]

	copy(bucket, bucket[1:])

	if err == nil && ack.OK {
		bucket[len(bucket)-1] = oldest
	} else {
		bucket[len(bucket)-1] = ref
	}

	n.bucketRevision[index]++
}

// Returns up to k known contacts closest to the target ID.
func (n *Node) closestContacts(target *big.Int) []NodeRef {
	n.mu.Lock()

	var contacts []NodeRef

	for _, bucket := range n.KBuckets {
		contacts = append(contacts, bucket...)
	}

	n.mu.Unlock()

	compare := func(i, j int) bool {
		a := xorDistance(contacts[i].ID, target)
		b := xorDistance(contacts[j].ID, target)

		return a.Cmp(b) < 0
	}

	sort.Slice(contacts, compare)

	if len(contacts) > k {
		contacts = contacts[:k]
	}

	return contacts
}
