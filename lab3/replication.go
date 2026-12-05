package main

import (
	"fmt"
	"strings"
)

// replicaTargets returns distinct live-placement candidates from the current
// successor list. The local node is never used as its own backup.
func (n *Node) replicaTargets() []NodeRef {
	successors := n.getSuccessors()
	seen := make(map[string]bool)
	var targets []NodeRef
	for _, ref := range successors {
		if ref.Address == "" || ref.ID == nil || ref.Address == n.SelfRef.Address || seen[ref.Address] {
			continue
		}
		seen[ref.Address] = true
		targets = append(targets, ref)
	}
	return targets
}

// replicateFile copies a versioned primary to every distinct successor in the
// current successor list. A failed replica write is reported; the durable
// primary remains available and replicateAll retries it periodically.
func (n *Node) replicateFile(filename, content string, version uint64) error {
	targets := n.replicaTargets()
	if len(targets) == 0 {
		return nil
	}
	if n.rpcCall == nil {
		// Unit tests and embedded single-process nodes may intentionally omit
		// transport. A real networked node is always constructed with call().
		return nil
	}

	replica := ReplicaFile{Content: content, Owner: n.SelfRef, Version: version}
	var failures []string
	for _, target := range targets {
		var ack Ack
		err := n.rpcCall(target.Address, "Chord.PutReplicaFile", PutReplicaFileArgs{Filename: filename, Replica: replica}, &ack)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", target.Address, err))
			continue
		}
		if !ack.OK {
			failures = append(failures, fmt.Sprintf("%s: negative acknowledgement", target.Address))
		}
	}
	if len(failures) != 0 {
		return fmt.Errorf("replication of %q incomplete: %s", filename, strings.Join(failures, "; "))
	}
	return nil
}

// replicateAll repairs missing or stale replicas for every local primary.
// It intentionally performs network calls without holding storage/topology locks.
func (n *Node) replicateAll() {
	if n.rpcCall == nil {
		return
	}
	files := n.snapshotFiles()
	for filename, file := range files {
		if err := n.replicateFile(filename, file.Content, file.Version); err != nil {
			fmt.Printf("replication repair for %s failed: %v\n", filename, err)
		}
	}
}

// promoteReplicas promotes replicas belonging to a predecessor that has just
// failed. The predecessor's keys become part of this node's responsibility.
func (n *Node) promoteReplicas(failedOwner NodeRef) {
	replicas := n.snapshotReplicas()
	for filename, localReplica := range replicas {
		if !sameNode(localReplica.Owner, failedOwner) {
			continue
		}

		// Another successor may have received a newer write when this node's
		// replica update failed. Read the other surviving copies before promotion.
		latest := localReplica
		conflict := false
		for _, successor := range n.replicaTargets() {
			if n.rpcCall == nil {
				break
			}
			var reply GetReplicaFileReply
			err := n.rpcCall(successor.Address, "Chord.GetReplicaFile", GetReplicaFileArgs{Filename: filename}, &reply)
			if err != nil || !reply.Found || !sameNode(reply.Replica.Owner, failedOwner) {
				continue
			}
			candidate := reply.Replica
			if candidate.Version > latest.Version {
				latest = candidate
			} else if candidate.Version == latest.Version && candidate.Content != latest.Content {
				conflict = true
			}
		}
		if conflict {
			fmt.Printf("cannot promote %s: conflicting replicas at version %d\n", filename, latest.Version)
			continue
		}

		if err := n.storeFileWithVersion(filename, latest.Content, latest.Version); err != nil {
			// A newer local primary, if present, must not be overwritten.
			fmt.Printf("could not promote replica %s: %v\n", filename, err)
			continue
		}
		if err := n.deleteReplicaIfOwned(filename, failedOwner, localReplica.Version); err != nil {
			fmt.Printf("could not remove promoted replica %s: %v\n", filename, err)
		}
		primaryContent, primaryVersion, found := n.loadFileWithVersion(filename)
		if found {
			if err := n.replicateFile(filename, primaryContent, primaryVersion); err != nil {
				fmt.Printf("could not restore redundancy for %s: %v\n", filename, err)
			}
		}
	}
}

// repairStorage is a periodic anti-entropy pass. It refreshes replicas after
// joins, successor changes, transient RPC failures, and node restarts.
func (n *Node) repairStorage() {
	n.replicateAll()
	if n.rpcCall == nil {
		return
	}

	// Reconcile each backup against its recorded primary. If that primary is
	// reachable but no longer has the file, the file was migrated or deleted
	// and this copy is obsolete. If the owner is unreachable, keep the replica:
	// it may be the only surviving copy and predecessor failure detection will
	// decide whether it should be promoted.
	for filename, replica := range n.snapshotReplicas() {
		// A backup is useful only while this node remains in the owner's
		// successor list. Once topology changes, the owner will create a copy
		// on its new successors and this old placement can be discarded.
		var ownerSuccessors GetSuccessorsReply
		if err := n.rpcCall(replica.Owner.Address, "Chord.GetSuccessors", Empty{}, &ownerSuccessors); err != nil {
			continue // Keep the replica while its owner is unreachable.
		}
		stillTarget := false
		for _, successor := range ownerSuccessors.Successors {
			if sameNode(successor, n.SelfRef) {
				stillTarget = true
				break
			}
		}
		if !stillTarget {
			if err := n.deleteReplicaIfOwned(filename, replica.Owner, replica.Version); err != nil {
				fmt.Printf("could not remove replica outside owner's successor list %s: %v\n", filename, err)
			}
			continue
		}

		var primary GetFileReply
		err := n.rpcCall(replica.Owner.Address, "Chord.GetFile", GetFileArgs{Filename: filename}, &primary)
		if err != nil {
			continue
		}
		if !primary.Found {
			if err := n.deleteReplicaIfOwned(filename, replica.Owner, replica.Version); err != nil {
				fmt.Printf("could not prune obsolete replica %s: %v\n", filename, err)
			}
			continue
		}
		if primary.Version > replica.Version {
			updated := ReplicaFile{Content: primary.Content, Owner: replica.Owner, Version: primary.Version}
			if err := n.storeReplica(filename, updated); err != nil {
				fmt.Printf("could not refresh replica %s: %v\n", filename, err)
			}
		} else if primary.Version == replica.Version && primary.Content != replica.Content {
			fmt.Printf("replica consistency conflict for %s at version %d\n", filename, replica.Version)
		}
	}
}
