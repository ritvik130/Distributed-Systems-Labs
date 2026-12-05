package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"time"
)

// Represents an error returned by a remote node.
type RemoteError struct {
	Method  string
	Message string
}

func (e *RemoteError) Error() string {
	return fmt.Sprintf("remote error in %s: %s", e.Method, e.Message)
}

// Sends an RPC request over TCP and decodes the reply.
func call(address string, method string, args any, reply any) error {
	conn, err := net.DialTimeout("tcp", address, rpcTimeout)
	if err != nil {
		return fmt.Errorf("dial %s: %w", address, err)
	}
	defer conn.Close()

	// Bound the time spent reading and writing on this connection.
	if err := conn.SetDeadline(time.Now().Add(rpcTimeout)); err != nil {
		return fmt.Errorf("set deadline: %w", err)
	}

	// Encode the operation arguments in the request envelope.
	payload, err := json.Marshal(args)
	if err != nil {
		return fmt.Errorf("encode %s request: %w", method, err)
	}

	request := Request{Method: method, Payload: payload}
	if err := json.NewEncoder(conn).Encode(request); err != nil {
		return fmt.Errorf("send %s to %s: %w", method, address, err)
	}

	// Read the response and propagate remote errors.
	var response Response
	if err := json.NewDecoder(conn).Decode(&response); err != nil {
		return fmt.Errorf("receive %s from %s: %w", method, address, err)
	}

	if !response.Success {
		return &RemoteError{Method: method, Message: response.Error}
	}

	// Decode the payload into the caller-provided reply.
	if reply != nil && len(response.Payload) > 0 {
		if err := json.Unmarshal(response.Payload, reply); err != nil {
			return fmt.Errorf("decode %s reply: %w", method, err)
		}
	}
	return nil
}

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

// Stores a replica file on a remote node.
func putReplicaFile(address string, filename string, replica ReplicaFile) error {
	args := PutReplicaFileArgs{Filename: filename, Replica: replica}

	var reply Ack
	err := call(address, "Chord.PutReplicaFile", args, &reply)
	if err != nil {
		return err
	}
	if !reply.OK {
		return errors.New("PutReplicaFile: negative ack")
	}
	return nil
}

// Retrieves a replica file from a remote node.
func getReplicaFile(address string, filename string) (GetReplicaFileReply, error) {
	var reply GetReplicaFileReply
	err := call(address, "Chord.GetReplicaFile", GetReplicaFileArgs{Filename: filename}, &reply)
	return reply, err
}

// Sends a batch of replica files to a remote node.
func transferReplicaFiles(address string, files map[string]ReplicaFile) error {
	var reply Ack
	err := call(address, "Chord.TransferReplicaFiles", TransferReplicaFilesArgs{Files: files}, &reply)
	if err != nil {
		return err
	}
	if !reply.OK {
		return errors.New("TransferReplicaFiles: negative ack")
	}
	return nil
}
