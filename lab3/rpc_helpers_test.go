package main

import (
	"errors"
	"math/big"
)

// Checks whether a remote node responds to Ping.
func ping(address string) error {
	var reply Ack
	if err := call(address, "Chord.Ping", Empty{}, &reply); err != nil {
		return err
	}
	if !reply.OK {
		return errors.New("ping: negative ack")
	}
	return nil
}

// Requests the predecessor of a remote node.
func getPredecessor(address string) (GetPredecessorReply, error) {
	var reply GetPredecessorReply
	err := call(address, "Chord.GetPredecessor", Empty{}, &reply)
	return reply, err
}

// Requests the successor list of a remote node.
func getSuccessors(address string) (GetSuccessorsReply, error) {
	var reply GetSuccessorsReply
	err := call(address, "Chord.GetSuccessors", Empty{}, &reply)
	return reply, err
}

// Sends a predecessor candidate to a remote node.
func notify(address string, node NodeRef) error {
	var reply Ack
	if err := call(address, "Chord.Notify", NotifyArgs{Node: node}, &reply); err != nil {
		return err
	}
	if !reply.OK {
		return errors.New("notify: negative ack")
	}
	return nil
}

// Requests a routing step from a remote node.
func findSuccessor(address string, id *big.Int) (FindSuccessorReply, error) {
	var reply FindSuccessorReply
	err := call(address, "Chord.FindSuccessor", FindSuccessorArgs{ID: id}, &reply)
	return reply, err
}

// Stores a file on a remote node.
func putFile(address string, filename string, content string) error {
	args := PutFileArgs{Filename: filename, Content: content}

	var reply Ack
	err := call(address, "Chord.PutFile", args, &reply)
	if err != nil {
		return err
	}
	if !reply.OK {
		return errors.New("PutFile: negative ack")
	}
	return nil
}

// Retrieves a file from a remote node.
func getFile(address string, filename string) (GetFileReply, error) {
	var reply GetFileReply
	err := call(address, "Chord.GetFile", GetFileArgs{Filename: filename}, &reply)
	return reply, err
}

// Sends a batch of files to a remote node.
func transferFiles(address string, files map[string]string) error {
	var reply Ack
	err := call(address, "Chord.TransferFiles", TransferFilesArgs{Files: files}, &reply)
	if err != nil {
		return err
	}
	if !reply.OK {
		return errors.New("TransferFiles: negative ack")
	}
	return nil
}
