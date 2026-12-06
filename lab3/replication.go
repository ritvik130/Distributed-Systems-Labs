package main

import (
	"fmt"
)

const replicaCount = 3

// Selects up to three distinct successors, excluding the owner.
func selectReplicaTargets(successors []NodeRef, ownerAddress string) []NodeRef {
	seen := make(map[string]bool)
	var targets []NodeRef

	for _, ref := range successors {
		if ref.Address == "" || ref.ID == nil {
			continue
		}

		if ref.Address == ownerAddress || seen[ref.Address] {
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

// Returns the replica targets for the local node.
func (n *Node) replicaTargets() []NodeRef {
	return selectReplicaTargets(n.getSuccessors(), n.SelfRef.Address)
}

// Copies a primary file to its replica targets.
func (n *Node) replicateFile(filename, content string, version uint64) error {
	targets := n.replicaTargets()

	if len(targets) == 0 || n.rpcCall == nil {
		return nil
	}

	replica := ReplicaFile{
		Content: content,
		Owner:   n.SelfRef,
		Version: version,
	}

	var replicationErr error

	for _, target := range targets {
		var ack Ack

		err := n.rpcCall(
			target.Address,
			"Chord.PutReplicaFile",
			PutReplicaFileArgs{
				Filename: filename,
				Replica:  replica,
			},
			&ack,
		)

		if err != nil || !ack.OK {
			replicationErr = fmt.Errorf("error replicating file %q", filename)
		}
	}

	return replicationErr
}

// Refreshes replicas for every local primary file.
func (n *Node) replicateAll() {
	files := n.snapshotFiles()

	for filename, file := range files {
		err := n.replicateFile(filename, file.Content, file.Version)

		if err != nil {
			fmt.Printf("replication repair for %s failed: %v\n", filename, err)
		}
	}
}

// Repairs local replicas and refreshes backups of primary files.
func (n *Node) repairStorage() {
	replicas := n.snapshotReplicas()

	for filename, replica := range replicas {
		n.repairReplica(filename, replica)
	}

	n.replicateAll()
}

// Restores missing or stale primary files and removes obsolete replicas.
func (n *Node) repairReplica(filename string, replica ReplicaFile) {
	key := hashString(filename)

	owner, err := n.Find(key)
	if err != nil || owner.ID == nil || owner.Address == "" {
		return
	}

	// Promote the replica if the local node is now the owner.
	if sameNode(owner, n.SelfRef) {
		n.mu.Lock()

		owns := n.Predecessor != nil &&
			between(key, n.Predecessor.ID, n.SelfRef.ID, true)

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

	// Check whether the current owner has the primary file.
	var primary GetFileReply

	err = n.rpcCall(
		owner.Address,
		"Chord.GetFile",
		GetFileArgs{Filename: filename},
		&primary,
	)

	if err != nil {
		return
	}

	// Restore the primary if it is missing or outdated.
	if !primary.Found || primary.Version < replica.Version {
		args := TransferFilesArgs{
			Files:    map[string]string{filename: replica.Content},
			Versions: map[string]uint64{filename: replica.Version},
		}

		var ack Ack

		err = n.rpcCall(owner.Address, "Chord.TransferFiles", args, &ack)
		if err != nil || !ack.OK {
			return
		}

		// Read the primary again after the transfer.
		err = n.rpcCall(
			owner.Address,
			"Chord.GetFile",
			GetFileArgs{Filename: filename},
			&primary,
		)

		if err != nil {
			return
		}
	}

	if !primary.Found || primary.Version < replica.Version {
		return
	}

	if primary.Version == replica.Version && primary.Content != replica.Content {
		return
	}

	// Find the replica targets of the current owner.
	var successors GetSuccessorsReply

	err = n.rpcCall(
		owner.Address,
		"Chord.GetSuccessors",
		Empty{},
		&successors,
	)

	if err != nil {
		return
	}

	targets := selectReplicaTargets(successors.Successors, owner.Address)

	// Keep and update the replica if this node is still a target.
	for _, target := range targets {
		if sameNode(target, n.SelfRef) {
			updated := ReplicaFile{
				Owner:   owner,
				Content: primary.Content,
				Version: primary.Version,
			}

			if err := n.storeReplica(filename, updated); err != nil {
				fmt.Printf("could not refresh replica %s: %v\n", filename, err)
			}

			return
		}
	}

	// Keep the old replica until replacement copies are confirmed.
	if len(targets) == 0 {
		return
	}

	for _, target := range targets {
		var reply GetReplicaFileReply

		err = n.rpcCall(
			target.Address,
			"Chord.GetReplicaFile",
			GetReplicaFileArgs{Filename: filename},
			&reply,
		)

		if err != nil || !reply.Found {
			return
		}

		if !sameNode(reply.Replica.Owner, owner) {
			return
		}

		if reply.Replica.Version != primary.Version ||
			reply.Replica.Content != primary.Content {
			return
		}
	}

	n.pruneReplica(filename, replica)
}

// Removes a replica if its owner and version have not changed.
func (n *Node) pruneReplica(filename string, replica ReplicaFile) {
	err := n.deleteReplicaIfOwned(filename, replica.Owner, replica.Version)

	if err != nil {
		fmt.Printf("could not remove replica %s: %v\n", filename, err)
	}
}
