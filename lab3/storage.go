package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Request and reply types for file storage RPCs.
type PutFileArgs struct {
	Filename string
	Content  string
}

type GetFileArgs struct {
	Filename string
}

type GetFileReply struct {
	Found   bool
	Content string
}

type TransferFilesArgs struct {
	Files map[string]string
}

// Stores or replaces a file in local primary storage.
func (n *Node) storeFile(filename string, content string) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	if filename == "" || filename == "." || filename == ".." ||
		filepath.Base(filename) != filename ||
		strings.ContainsAny(filename, `/\`) {
		return fmt.Errorf("invalid filename: %q", filename)
	}

	tempName := fmt.Sprintf("%s-%d.tmp", filename, time.Now().UnixNano())

	f, err := n.PrimaryRoot.OpenFile(
		tempName,
		os.O_CREATE|os.O_EXCL|os.O_WRONLY,
		0600,
	)
	if err != nil {
		return fmt.Errorf("failed to create temporary file: %w", err)
	}

	committed := false

	defer func() {
		if !committed {
			n.PrimaryRoot.Remove(tempName)
		}
	}()

	_, err = f.Write([]byte(content))
	if err != nil {
		f.Close()
		return fmt.Errorf("failed to write file: %w", err)
	}

	err = f.Sync()
	if err != nil {
		f.Close()
		return fmt.Errorf("failed to sync file: %w", err)
	}

	err = f.Close()
	if err != nil {
		return fmt.Errorf("failed to close temporary file: %w", err)
	}

	err = n.PrimaryRoot.Rename(tempName, filename)
	if err != nil {
		return fmt.Errorf("failed to rename file: %w", err)
	}

	committed = true
	n.Files[filename] = content
	return nil
}

// Returns the file contents and whether the file exists.
func (n *Node) loadFile(filename string) (string, bool) {
	n.filesMu.Lock()
	content, found := n.Files[filename]
	n.filesMu.Unlock()

	return content, found
}

// Returns a sorted snapshot of the locally stored filenames.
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

// Loads all primary files from disk into the node's in-memory file map.
// This restores previously stored files when a node restarts.
func (n *Node) loadStorageFromDisk() error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	entries, err := os.ReadDir(n.PrimaryStorageDir)
	if err != nil {
		return fmt.Errorf("failed to read primary storage directory: %w", err)
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		filename := entry.Name()

		f, err := n.PrimaryRoot.Open(filename)
		if err != nil {
			return fmt.Errorf("failed to open %s: %w", filename, err)
		}

		content, err := io.ReadAll(f)
		closeErr := f.Close()

		if err != nil {
			return fmt.Errorf("failed to read %s: %w", filename, err)
		}

		if closeErr != nil {
			return fmt.Errorf("failed to close %s: %w", filename, closeErr)
		}

		n.Files[filename] = string(content)
	}

	return nil
}

// Deletes files from local disk and memory after successful migration.
// Only deletes files whose content has not changed since they were transferred.
func (n *Node) deleteFiles(files map[string]string) error {
	n.filesMu.Lock()
	defer n.filesMu.Unlock()

	for filename, content := range files {
		current, exists := n.Files[filename]

		if !exists || current != content {
			continue
		}

		err := n.PrimaryRoot.Remove(filename)
		if err != nil {
			return fmt.Errorf("failed to remove %s: %w", filename, err)
		}

		delete(n.Files, filename)
	}

	return nil
}
