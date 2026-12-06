package main

import (
	"fmt"
	"strings"
)

const replicaCount = 3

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
		if len(targets) == replicaCount {
			break
		}
	}
	return targets
}

// replicateFile copies a versioned primary to up to three distinct successors in the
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

// repairStorage reconciles backups with the current Chord owner, not the
// predecessor that happened to fail. Every surviving replica can initiate recovery.
func (n *Node) repairStorage() {
	if n.rpcCall == nil {
		return
	}
	for filename, replica := range n.snapshotReplicas() {
		n.repairReplica(filename, replica)
	}
	n.replicateAll()
}

// repairReplica restores a missing or stale primary and removes obsolete copies
// only after the current placement has been confirmed.
func (n *Node) repairReplica(filename string, replica ReplicaFile) {
	key := hashString(filename)
	owner, err := n.Find(key)
	if err != nil || owner.ID == nil || owner.Address == "" {
		return
	}

	if sameNode(owner, n.SelfRef) {
		// Check the local ownership interval again before promoting.
		n.mu.Lock()
		owns := n.Predecessor != nil && between(key, n.Predecessor.ID, n.SelfRef.ID, true)
		if n.Predecessor == nil && len(n.Successors) > 0 {
			owns = sameNode(n.Successors[0], n.SelfRef)
		}
		if !owns {
			n.mu.Unlock()
			return
		}
		err = n.storeFileWithVersion(filename, replica.Content, replica.Version)
		n.mu.Unlock()
		if err != nil {
			fmt.Printf("could not promote %s: %v\n", filename, err)
			return
		}
		content, version, found := n.loadFileWithVersion(filename)
		if found && n.replicateFile(filename, content, version) == nil {
			n.pruneReplica(filename, replica)
		}
		return
	}

	// The current owner may not have had a local backup when the old owner died.
	var primary GetFileReply
	if err := n.rpcCall(owner.Address, "Chord.GetFile", GetFileArgs{Filename: filename}, &primary); err != nil {
		return
	}
	if !primary.Found || primary.Version < replica.Version {
		args := TransferFilesArgs{
			Files:    map[string]string{filename: replica.Content},
			Versions: map[string]uint64{filename: replica.Version},
		}
		var ack Ack
		if err := n.rpcCall(owner.Address, "Chord.TransferFiles", args, &ack); err != nil || !ack.OK {
			return // Keep the backup and retry in the next pass.
		}
		if err := n.rpcCall(owner.Address, "Chord.GetFile", GetFileArgs{Filename: filename}, &primary); err != nil {
			return
		}
	}
	if !primary.Found || primary.Version < replica.Version ||
		(primary.Version == replica.Version && primary.Content != replica.Content) {
		return
	}

	// Determine whether this node still belongs to the current replica set.
	var successors GetSuccessorsReply
	if err := n.rpcCall(owner.Address, "Chord.GetSuccessors", Empty{}, &successors); err != nil {
		return
	}
	seen := map[string]bool{owner.Address: true}
	var targets []NodeRef
	for _, target := range successors.Successors {
		if target.ID == nil || target.Address == "" || seen[target.Address] {
			continue
		}
		seen[target.Address] = true
		targets = append(targets, target)
		if len(targets) == replicaCount {
			break
		}
	}
	for _, target := range targets {
		if sameNode(target, n.SelfRef) {
			updated := ReplicaFile{Owner: owner, Content: primary.Content, Version: primary.Version}
			if err := n.storeReplica(filename, updated); err != nil {
				fmt.Printf("could not refresh replica %s: %v\n", filename, err)
			}
			return
		}
	}

	// Do not discard an old backup until all advertised replacement copies exist.
	// An incomplete successor list may mean the ring is still stabilizing.
	if len(targets) == 0 {
		return
	}
	for _, target := range targets {
		var reply GetReplicaFileReply
		err := n.rpcCall(target.Address, "Chord.GetReplicaFile", GetReplicaFileArgs{Filename: filename}, &reply)
		if err != nil || !reply.Found || !sameNode(reply.Replica.Owner, owner) ||
			reply.Replica.Version != primary.Version || reply.Replica.Content != primary.Content {
			return
		}
	}
	n.pruneReplica(filename, replica)
}

func (n *Node) pruneReplica(filename string, replica ReplicaFile) {
	if err := n.deleteReplicaIfOwned(filename, replica.Owner, replica.Version); err != nil {
		fmt.Printf("could not remove replica %s: %v\n", filename, err)
	}
}
