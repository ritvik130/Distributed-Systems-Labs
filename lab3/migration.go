package main

import "fmt"

// migrateFiles transfers primary files that no longer belong to this node.
// A transfer carries the original version; the source deletes only the exact
// content/version snapshot acknowledged by the new owner.
func (n *Node) migrateFiles() {
	n.mu.Lock()
	if n.Predecessor == nil {
		n.mu.Unlock()
		return
	}
	predecessor := *n.Predecessor
	n.mu.Unlock()

	snapshot := n.snapshotFiles()
	transfers := make(map[string]map[string]StoredFile)
	for filename, file := range snapshot {
		if between(hashString(filename), predecessor.ID, n.SelfRef.ID, true) {
			continue
		}
		owner, err := n.Find(hashString(filename))
		if err != nil {
			continue
		}
		if owner.Address == n.SelfRef.Address {
			continue
		}
		if transfers[owner.Address] == nil {
			transfers[owner.Address] = make(map[string]StoredFile)
		}
		transfers[owner.Address][filename] = file
	}

	for address, files := range transfers {
		// Abort if the ownership interval changed while routing the batch.
		n.mu.Lock()
		stillSameOwnerInterval := n.Predecessor != nil && sameNode(*n.Predecessor, predecessor)
		n.mu.Unlock()
		if !stillSameOwnerInterval {
			return
		}

		args := TransferFilesArgs{Files: make(map[string]string, len(files)), Versions: make(map[string]uint64, len(files))}
		for filename, file := range files {
			args.Files[filename] = file.Content
			args.Versions[filename] = file.Version
		}
		var ack Ack
		if n.rpcCall == nil {
			continue
		}
		err := n.rpcCall(address, "Chord.TransferFiles", args, &ack)
		if err != nil || !ack.OK {
			fmt.Printf("file transfer to %s failed: err=%v, ack=%v\n", address, err, ack.OK)
			continue
		}

		n.mu.Lock()
		stillSameOwnerInterval = n.Predecessor != nil && sameNode(*n.Predecessor, predecessor)
		n.mu.Unlock()
		if !stillSameOwnerInterval {
			return
		}

		if err := n.deleteFilesIfUnchanged(files); err != nil {
			fmt.Printf("failed to delete migrated files: %v\n", err)
			continue
		}
	}
}
