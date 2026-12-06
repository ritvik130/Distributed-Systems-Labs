package main

import "fmt"

// Transfers primary files that no longer belong to this node.
// Deletes only the unchanged files acknowledged by the new owner.
func (n *Node) migrateFiles() {
	n.mu.Lock()

	predecessor := n.Predecessor
	if predecessor == nil {
		n.mu.Unlock()
		return
	}

	snapshot := n.snapshotFiles()

	n.mu.Unlock()

	transfers := make(map[string]map[string]StoredFile)

	// Group files by their new owner's address.
	for filename, file := range snapshot {
		key := hashString(filename)

		if between(key, predecessor.ID, n.SelfRef.ID, true) {
			continue
		}

		owner, err := n.Find(key)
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

	// Transfer each batch to its new owner.
	for address, files := range transfers {
		n.mu.Lock()
		stillSameOwnerInterval := n.Predecessor == predecessor
		n.mu.Unlock()

		if !stillSameOwnerInterval {
			return
		}

		args := TransferFilesArgs{
			Files:    make(map[string]string, len(files)),
			Versions: make(map[string]uint64, len(files)),
		}

		for filename, file := range files {
			args.Files[filename] = file.Content
			args.Versions[filename] = file.Version
		}

		var ack Ack

		err := n.rpcCall(address, "Chord.TransferFiles", args, &ack)
		if err != nil || !ack.OK {
			fmt.Printf("file transfer to %s failed: err=%v, ack=%v\n",
				address, err, ack.OK)
			continue
		}

		// Check ownership again before deleting the transferred files.
		n.mu.Lock()

		if n.Predecessor != predecessor {
			n.mu.Unlock()
			return
		}

		err = n.deleteFilesIfUnchanged(files)

		n.mu.Unlock()

		if err != nil {
			fmt.Printf("failed to delete migrated files: %v\n", err)
			continue
		}
	}
}
