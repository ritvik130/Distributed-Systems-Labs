package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"sort"
	"time"
)

// Request and reply types for file storage RPCs.
type PutFileArgs struct {
	Filename string
	Content  string
}

type GetFileArgs struct{ Filename string }

type GetFileReply struct {
	Found   bool
	Content string
	Version uint64
}

// Files is retained for compatibility with the original transfer RPC.
// Versions carries the version associated with each entry in Files.
type TransferFilesArgs struct {
	Files    map[string]string
	Versions map[string]uint64
}

type PutReplicaFileArgs struct {
	Filename string
	Replica  ReplicaFile
}

type GetReplicaFileArgs struct{ Filename string }

type GetReplicaFileReply struct {
	Found   bool
	Replica ReplicaFile
}

type StoredFile struct {
	Content string `json:"content"`
	Version uint64 `json:"version"`
}

type ReplicaFile struct {
	Content string
	Owner   NodeRef
	Version uint64
}

// Store a client write with a version greater than the previous local version.
func (n *Node) storeFile(name, content string) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	oldVersion := n.Files[name].Version

	if oldVersion == math.MaxUint64 {
		return fmt.Errorf("version counter exhausted")
	}

	version := max(uint64(time.Now().UnixNano()), oldVersion+1)

	return n.writePrimaryLocked(name, StoredFile{
		Content: content,
		Version: version,
	})
}

// Replication is performed outside the storage lock.
func (n *Node) storeFileAndReplicate(name, content string) error {
	if err := n.storeFile(name, content); err != nil {
		return err
	}

	content, version, found := n.loadFileWithVersion(name)

	if !found {
		return fmt.Errorf("file disappeared after write")
	}

	return n.replicateFile(name, content, version)
}

// Migration and recovery preserve the original version.
func (n *Node) storeFileWithVersion(name, content string, version uint64) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	if !validStorageFilename(name) || version == 0 {
		return fmt.Errorf("invalid primary record: %q", name)
	}

	if old, ok := n.Files[name]; ok {
		if version < old.Version {
			return nil // Already have a newer primary.
		}

		if version == old.Version {
			if content != old.Content {
				return fmt.Errorf("conflicting primary file at version %d", version)
			}
			return nil
		}
	}

	return n.writePrimaryLocked(name, StoredFile{Content: content, Version: version})
}

// Caller holds filesMu. Update memory only after the disk write succeeds.
func (n *Node) writePrimaryLocked(name string, file StoredFile) error {
	if file.Version == 0 {
		return fmt.Errorf("invalid zero version for %q", name)
	}

	data, err := json.Marshal(file)
	if err != nil {
		return err
	}

	err = atomicStorageWrite(n.PrimaryRoot, name, data)
	if err != nil {
		return err
	}

	n.Files[name] = file

	return nil
}

// Returns the content and version of a local primary file.
func (n *Node) loadFileWithVersion(name string) (string, uint64, bool) {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	file, found := n.Files[name]

	return file.Content, file.Version, found
}

// Returns the sorted names of all local primary files.
func (n *Node) fileNames() []string {
	n.filesMu.Lock()

	names := make([]string, 0, len(n.Files))

	for name := range n.Files {
		names = append(names, name)
	}

	n.filesMu.Unlock()
	sort.Strings(names)

	return names
}

// Copies the primary files for migration and replication.
func (n *Node) snapshotFiles() map[string]StoredFile {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	return maps.Clone(n.Files)
}

// Copies the local replica map for storage repair.
func (n *Node) snapshotReplicas() map[string]ReplicaFile {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	return maps.Clone(n.Replicas)
}

// Delete only the content/version snapshot acknowledged by the new owner.
func (n *Node) deleteFilesIfUnchanged(files map[string]StoredFile) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	for name, sent := range files {
		current, ok := n.Files[name]

		if !ok {
			continue
		}

		if current != sent {
			continue
		}

		if err := n.PrimaryRoot.Remove(name); err != nil {
			return err
		}

		delete(n.Files, name)
		syncStorageDirectory(n.PrimaryRoot)
	}

	return nil
}

// Reject stale replicas and equal-version conflicts, allowing ownership handoff.
func (n *Node) storeReplica(name string, replica ReplicaFile) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	if !validStorageFilename(name) ||
		replica.Owner.ID == nil ||
		replica.Owner.Address == "" ||
		replica.Version == 0 {
		return fmt.Errorf("invalid replica: %q", name)
	}

	if old, ok := n.Replicas[name]; ok {
		if replica.Version < old.Version {
			return fmt.Errorf("stale replica: %q", name)
		}

		if replica.Version == old.Version {
			if replica.Content != old.Content {
				return fmt.Errorf("conflicting replica at version %d", replica.Version)
			}

			if sameNode(replica.Owner, old.Owner) {
				return nil
			}
		}
	}

	data, err := json.Marshal(replica)
	if err != nil {
		return err
	}

	if err := atomicStorageWrite(n.ReplicaRoot, name, data); err != nil {
		return err
	}

	n.Replicas[name] = replica

	return nil
}

// Returns a replica stored on the local node.
func (n *Node) loadReplica(name string) (ReplicaFile, bool) {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	replica, found := n.Replicas[name]

	return replica, found
}

// Deletes a replica only if its owner and version have not changed.
func (n *Node) deleteReplicaIfOwned(name string, owner NodeRef, version uint64) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	replica, found := n.Replicas[name]
	if !found || !sameNode(replica.Owner, owner) || replica.Version != version {
		return nil
	}

	if err := n.ReplicaRoot.Remove(name); err != nil {
		return err
	}

	delete(n.Replicas, name)
	syncStorageDirectory(n.ReplicaRoot)

	return nil
}

// Checks whether two node references have the same ID and address.
func sameNode(a, b NodeRef) bool {
	if a.ID == nil || b.ID == nil {
		return false
	}

	return a.Address == b.Address && a.ID.Cmp(b.ID) == 0
}
