package main

import "fmt"

// Transfers files that are no longer owned by the local node.
func (n *Node) migrateFiles() {
	filesToTransfer := make(map[string]string)

	n.mu.Lock()
	predecessor := n.Predecessor

	// Ownership cannot be determined without a predecessor.
	if predecessor == nil {
		n.mu.Unlock()
		return
	}

	n.filesMu.Lock()

	// Collect files outside our current ownership interval.
	for filename, content := range n.Files {
		hashID := hashString(filename)

		if !between(hashID, predecessor.ID, n.SelfRef.ID, true) {
			filesToTransfer[filename] = content
		}
	}

	n.filesMu.Unlock()
	n.mu.Unlock()

	if len(filesToTransfer) == 0 {
		return
	}

	// Group files by their current owner.
	transfers := make(map[string]map[string]string)

	for filename, content := range filesToTransfer {
		hashID := hashString(filename)

		owner, err := n.Find(hashID)

		if err != nil {
			continue
		}

		// Routing may not have converged yet.
		if owner.Address == n.SelfRef.Address {
			continue
		}

		if transfers[owner.Address] == nil {
			transfers[owner.Address] = make(map[string]string)
		}

		transfers[owner.Address][filename] = content
	}

	// Transfer each batch to its responsible node.
	for address, files := range transfers {
		n.mu.Lock()
		unchanged := n.Predecessor == predecessor
		n.mu.Unlock()

		if !unchanged {
			return
		}

		args := TransferFilesArgs{Files: files}

		var reply Ack

		err := n.rpcCall(
			address,
			"Chord.TransferFiles",
			args,
			&reply,
		)

		if err != nil || !reply.OK {
			fmt.Printf(
				"file transfer to %s failed: err=%v, ack=%v\n",
				address, err, reply.OK,
			)

			continue
		}

		n.mu.Lock()

		// Keep local files if ownership changed during the transfer.
		if n.Predecessor != predecessor {
			n.mu.Unlock()
			return
		}

		n.filesMu.Lock()

		// Remove transferred files only if their content has not changed.
		for filename, content := range files {
			value, ok := n.Files[filename]

			if ok && value == content {
				delete(n.Files, filename)
			}
		}

		n.filesMu.Unlock()
		n.mu.Unlock()
	}
}
