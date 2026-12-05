package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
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
type TransferReplicaFilesArgs struct{ Files map[string]ReplicaFile }
type StoredFile struct {
	Content string
	Version uint64
}

const primaryDiskMagic = "CHORD-PRIMARY-V1\n"

type primaryDiskRecord struct {
	Content string `json:"content"`
	Version uint64 `json:"version"`
}

var storageTempCounter atomic.Uint64

func validStorageFilename(filename string) bool {
	return filename != "" && filename != "." && filename != ".." &&
		filepath.Base(filename) == filename && !strings.ContainsAny(filename, `/\\`) &&
		!strings.HasPrefix(filename, ".chord-tmp-")
}

func storageTempName() string {
	return fmt.Sprintf(".chord-tmp-%d-%d", time.Now().UnixNano(), storageTempCounter.Add(1))
}

func syncStorageDirectory(root *os.Root) error {
	if root == nil {
		return fmt.Errorf("storage root is not initialized")
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// atomicStorageWrite commits a complete file by renaming a synced temporary file.
func atomicStorageWrite(root *os.Root, filename string, data []byte) error {
	if root == nil {
		return fmt.Errorf("storage root is not initialized")
	}
	if !validStorageFilename(filename) {
		return fmt.Errorf("invalid filename: %q", filename)
	}
	temp := storageTempName()
	f, err := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("create temporary file: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = root.Remove(temp)
		}
	}()
	written, err := f.Write(data)
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("write temporary file: %w", err)
	}
	if written != len(data) {
		_ = f.Close()
		return io.ErrShortWrite
	}
	if err = f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync temporary file: %w", err)
	}
	if err = f.Close(); err != nil {
		return fmt.Errorf("close temporary file: %w", err)
	}
	if err = root.Rename(temp, filename); err != nil {
		return fmt.Errorf("commit file: %w", err)
	}
	committed = true
	// Persist the directory entry update where the filesystem supports it.
	_ = syncStorageDirectory(root) // Best effort; the atomic rename has committed.
	return nil
}

func (n *Node) storeFile(filename, content string) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	version, err := n.nextVersionLocked(filename)
	if err != nil {
		return err
	}
	return n.writePrimaryLocked(filename, content, version)
}

// storeFileAndReplicate is the write path used by client-facing operations.
// The primary remains durable if a backup is temporarily unreachable; the
// periodic repair loop retries replication.
func (n *Node) storeFileAndReplicate(filename, content string) error {
	if err := n.storeFile(filename, content); err != nil {
		return err
	}
	c, v, ok := n.loadFileWithVersion(filename)
	if !ok {
		return fmt.Errorf("file disappeared after write")
	}
	return n.replicateFile(filename, c, v)
}

func (n *Node) nextVersionLocked(filename string) (uint64, error) {
	v := uint64(time.Now().UnixNano())
	if old, ok := n.Versions[filename]; ok && v <= old {
		if old == ^uint64(0) {
			return 0, fmt.Errorf("version counter exhausted for %q", filename)
		}
		v = old + 1
	}
	if v == 0 {
		v = 1
	}
	return v, nil
}

// storeFileWithVersion installs an incoming migration/recovery snapshot without
// changing its version. A newer local value always wins.
func (n *Node) storeFileWithVersion(filename, content string, version uint64) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	if !validStorageFilename(filename) {
		return fmt.Errorf("invalid filename: %q", filename)
	}
	if version == 0 {
		return fmt.Errorf("invalid zero version for %q", filename)
	}
	if old, ok := n.Files[filename]; ok {
		oldVersion := n.Versions[filename]
		if version < oldVersion {
			return nil
		}
		if version == oldVersion {
			if old != content {
				return fmt.Errorf("conflicting primary file at version %d", version)
			}
			return nil
		}
	}
	return n.writePrimaryLocked(filename, content, version)
}

func (n *Node) writePrimaryLocked(filename, content string, version uint64) error {
	if !validStorageFilename(filename) {
		return fmt.Errorf("invalid filename: %q", filename)
	}
	if version == 0 {
		return fmt.Errorf("invalid zero version for %q", filename)
	}
	record, err := json.Marshal(primaryDiskRecord{Content: content, Version: version})
	if err != nil {
		return fmt.Errorf("encode primary file %q: %w", filename, err)
	}
	data := append([]byte(primaryDiskMagic), record...)
	if err := atomicStorageWrite(n.PrimaryRoot, filename, data); err != nil {
		return err
	}
	n.Files[filename] = content
	n.Versions[filename] = version
	return nil
}

func (n *Node) loadFile(filename string) (string, bool) {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	c, ok := n.Files[filename]
	return c, ok
}

func (n *Node) loadFileWithVersion(filename string) (string, uint64, bool) {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	c, ok := n.Files[filename]
	if !ok {
		return "", 0, false
	}
	return c, n.Versions[filename], true
}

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

func (n *Node) snapshotFiles() map[string]StoredFile {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	out := make(map[string]StoredFile, len(n.Files))
	for name, content := range n.Files {
		out[name] = StoredFile{Content: content, Version: n.Versions[name]}
	}
	return out
}

func (n *Node) loadStorageFromDisk() error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	entries, err := os.ReadDir(n.PrimaryStorageDir)
	if err != nil {
		return fmt.Errorf("read primary storage: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".chord-tmp-") {
			_ = n.PrimaryRoot.Remove(name)
			continue
		}
		if !validStorageFilename(name) {
			return fmt.Errorf("invalid filename in primary storage: %q", name)
		}
		f, err := n.PrimaryRoot.Open(name)
		if err != nil {
			return fmt.Errorf("open %s: %w", name, err)
		}
		info, statErr := f.Stat()
		data, readErr := io.ReadAll(f)
		closeErr := f.Close()
		if statErr != nil {
			return fmt.Errorf("stat %s: %w", name, statErr)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		if readErr != nil {
			return fmt.Errorf("read %s: %w", name, readErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close %s: %w", name, closeErr)
		}
		// New records persist the version in the same atomically-renamed file
		// as the content. Fall back to the legacy plain-text format so existing
		// data directories can be upgraded without losing their files.
		if strings.HasPrefix(string(data), primaryDiskMagic) {
			var record primaryDiskRecord
			if err := json.Unmarshal(data[len(primaryDiskMagic):], &record); err != nil {
				return fmt.Errorf("decode primary record %s: %w", name, err)
			}
			if record.Version == 0 {
				return fmt.Errorf("primary record %s has zero version", name)
			}
			n.Files[name] = record.Content
			n.Versions[name] = record.Version
		} else {
			mod := info.ModTime().UnixNano()
			if mod < 1 {
				mod = 1
			}
			n.Files[name] = string(data)
			n.Versions[name] = uint64(mod)
		}
	}
	return nil
}

// Legacy deletion helper retained for existing callers/tests.
func (n *Node) deleteFiles(files map[string]string) error {
	snapshot := make(map[string]StoredFile, len(files))
	n.filesMu.Lock()
	for name, content := range files {
		snapshot[name] = StoredFile{Content: content, Version: n.Versions[name]}
	}
	n.filesMu.Unlock()
	return n.deleteFilesIfUnchanged(snapshot)
}

// Deletes only the exact snapshot that was acknowledged by the new owner.
func (n *Node) deleteFilesIfUnchanged(files map[string]StoredFile) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	removed := false
	for name, sent := range files {
		content, ok := n.Files[name]
		if !ok || content != sent.Content || n.Versions[name] != sent.Version {
			continue
		}
		if err := n.PrimaryRoot.Remove(name); err != nil {
			return fmt.Errorf("remove %s: %w", name, err)
		}
		delete(n.Files, name)
		delete(n.Versions, name)
		removed = true
	}
	if removed {
		_ = syncStorageDirectory(n.PrimaryRoot)
	}
	return nil
}

func (n *Node) storeReplica(filename string, replica ReplicaFile) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	if !validStorageFilename(filename) {
		return fmt.Errorf("invalid filename: %q", filename)
	}
	if replica.Owner.ID == nil || replica.Owner.Address == "" {
		return fmt.Errorf("replica has invalid owner")
	}
	if old, ok := n.Replicas[filename]; ok {
		if sameNode(old.Owner, replica.Owner) {
			if replica.Version < old.Version {
				return fmt.Errorf("stale replica: incoming version %d, existing version %d", replica.Version, old.Version)
			}
			if replica.Version == old.Version {
				if replica.Content != old.Content {
					return fmt.Errorf("conflicting replica at version %d", replica.Version)
				}
				return nil
			}
		} else {
			// Ownership can change during migration. A new owner may replace the
			// old owner's replica only with a newer version, or with the exact
			// same value/version being handed off. Equal-version divergent data
			// is a conflict, not a last-writer-wins update.
			if replica.Version < old.Version {
				return fmt.Errorf("replica owner conflict with older version")
			}
			if replica.Version == old.Version && replica.Content != old.Content {
				return fmt.Errorf("conflicting owners at replica version %d", replica.Version)
			}
		}
	}
	data, err := json.Marshal(replica)
	if err != nil {
		return fmt.Errorf("encode replica: %w", err)
	}
	if err := atomicStorageWrite(n.ReplicaRoot, filename, data); err != nil {
		return err
	}
	n.Replicas[filename] = replica
	return nil
}

func (n *Node) loadReplica(filename string) (ReplicaFile, bool) {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	r, ok := n.Replicas[filename]
	return r, ok
}

func (n *Node) snapshotReplicas() map[string]ReplicaFile {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	out := make(map[string]ReplicaFile, len(n.Replicas))
	for name, r := range n.Replicas {
		out[name] = r
	}
	return out
}

func (n *Node) deleteReplicaIfOwned(filename string, owner NodeRef, version uint64) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	r, ok := n.Replicas[filename]
	if !ok || !sameNode(r.Owner, owner) || r.Version != version {
		return nil
	}
	if err := n.ReplicaRoot.Remove(filename); err != nil {
		return err
	}
	delete(n.Replicas, filename)
	_ = syncStorageDirectory(n.ReplicaRoot)
	return nil
}

func (n *Node) loadReplicasFromDisk() error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()
	entries, err := os.ReadDir(n.ReplicaStorageDir)
	if err != nil {
		return fmt.Errorf("read replica storage: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".chord-tmp-") {
			_ = n.ReplicaRoot.Remove(name)
			continue
		}
		if !validStorageFilename(name) {
			return fmt.Errorf("invalid replica filename: %q", name)
		}
		f, err := n.ReplicaRoot.Open(name)
		if err != nil {
			return fmt.Errorf("open replica %s: %w", name, err)
		}
		info, statErr := f.Stat()
		data, readErr := io.ReadAll(f)
		closeErr := f.Close()
		if statErr != nil {
			return fmt.Errorf("stat replica %s: %w", name, statErr)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		if readErr != nil {
			return fmt.Errorf("read replica %s: %w", name, readErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close replica %s: %w", name, closeErr)
		}
		var replica ReplicaFile
		if err := json.Unmarshal(data, &replica); err != nil {
			return fmt.Errorf("decode replica %s: %w", name, err)
		}
		if replica.Owner.ID == nil || replica.Owner.Address == "" {
			return fmt.Errorf("replica %s has invalid owner metadata", name)
		}
		n.Replicas[name] = replica
	}
	return nil
}

func sameNode(a, b NodeRef) bool {
	if a.Address != b.Address {
		return false
	}
	if a.ID == nil || b.ID == nil {
		return a.ID == b.ID
	}
	return a.ID.Cmp(b.ID) == 0
}
