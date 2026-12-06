package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

// Keep the existing on-disk format so old data can still be recovered.
const tempPrefix = ".chord-tmp-"

var storageTempCounter atomic.Uint64

func validStorageFilename(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}

	if strings.ContainsAny(name, `/\`) {
		return false
	}

	if strings.HasPrefix(name, tempPrefix) {
		return false
	}

	return true
}

// Best-effort persistence of directory updates after rename or deletion.
func syncStorageDirectory(root *os.Root) {
	if root == nil {
		return
	}

	dir, err := root.Open(".")
	if err != nil {
		return
	}
	defer dir.Close()

	dir.Sync()
}

// Write a complete record before replacing the old file.
func atomicStorageWrite(root *os.Root, name string, data []byte) error {
	if !validStorageFilename(name) {
		return fmt.Errorf("invalid filename: %q", name)
	}

	temp := fmt.Sprintf("%s%d-%d",
		tempPrefix,
		time.Now().UnixNano(),
		storageTempCounter.Add(1),
	)

	f, err := root.OpenFile(
		temp,
		os.O_CREATE|os.O_EXCL|os.O_WRONLY,
		0o600,
	)
	if err != nil {
		return err
	}

	defer root.Remove(temp)

	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}

	syncErr := f.Sync()
	closeErr := f.Close()

	if syncErr != nil {
		return syncErr
	}

	if closeErr != nil {
		return closeErr
	}

	if err := root.Rename(temp, name); err != nil {
		return err
	}

	syncStorageDirectory(root)

	return nil
}

// Reads stored files and removes abandoned temporary files.
func readStorage(root *os.Root) (map[string][]byte, error) {
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer dir.Close()

	entries, err := dir.ReadDir(-1)
	if err != nil {
		return nil, err
	}

	files := make(map[string][]byte)

	for _, entry := range entries {
		name := entry.Name()

		if entry.IsDir() {
			continue
		}

		if strings.HasPrefix(name, tempPrefix) {
			_ = root.Remove(name)
			continue
		}

		if !validStorageFilename(name) {
			return nil, fmt.Errorf("invalid stored filename: %q", name)
		}

		if !entry.Type().IsRegular() {
			continue
		}

		data, err := root.ReadFile(name)
		if err != nil {
			return nil, err
		}

		files[name] = data
	}

	return files, nil
}

// Restores primary files from disk into memory.
func (n *Node) loadStorageFromDisk() error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	files, err := readStorage(n.PrimaryRoot)
	if err != nil {
		return err
	}

	for name, data := range files {
		var file StoredFile

		if err := json.Unmarshal(data, &file); err != nil {
			return err
		}

		if file.Version == 0 {
			return fmt.Errorf("invalid zero version")
		}

		n.Files[name] = file
	}

	return nil
}

// Restores replica files from disk into memory.
func (n *Node) loadReplicasFromDisk() error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	files, err := readStorage(n.ReplicaRoot)
	if err != nil {
		return err
	}

	for name, data := range files {
		var replica ReplicaFile

		if err := json.Unmarshal(data, &replica); err != nil {
			return err
		}

		if replica.Owner.ID == nil || replica.Owner.Address == "" {
			return fmt.Errorf("invalid replica owner")
		}

		n.Replicas[name] = replica
	}

	return nil
}
