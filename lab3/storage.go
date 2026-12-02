package main

import "sort"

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

func (n *Node) storeFile(filename string, content string) {
	n.filesMu.Lock()
	n.Files[filename] = content
	n.filesMu.Unlock() 
}

func (n *Node) loadFile(filename string) (string, bool) {
	n.filesMu.Lock()
	content, found := n.Files[filename]
	n.filesMu.Unlock()

	return content, found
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