package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"time"
)

type RemoteError struct {
	Method  string
	Message string
}

func (e *RemoteError) Error() string {
	return fmt.Sprintf("remote error in %s: %s", e.Method, e.Message)
}

func call(address string, method string, args any, reply any) error {
	conn, err := net.DialTimeout("tcp", address, rpcTimeout)
	if err != nil {
		return fmt.Errorf("dial %s: %w", address, err)
	}
	defer conn.Close()

	if err := conn.SetDeadline(time.Now().Add(rpcTimeout)); err != nil {
		return fmt.Errorf("set deadline: %w", err)
	}

	payload, err := json.Marshal(args)
	if err != nil {
		return fmt.Errorf("encode %s request: %w", method, err)
	}

	request := Request{Method: method, Payload: payload}
	if err := json.NewEncoder(conn).Encode(request); err != nil {
		return fmt.Errorf("send %s to %s: %w", method, address, err)
	}

	var response Response
	if err := json.NewDecoder(conn).Decode(&response); err != nil {
		return fmt.Errorf("receive %s from %s: %w", method, address, err)
	}

	if !response.Success {
		return &RemoteError{Method: method, Message: response.Error}
	}

	if reply != nil && len(response.Payload) > 0 {
		if err := json.Unmarshal(response.Payload, reply); err != nil {
			return fmt.Errorf("decode %s reply: %w", method, err)
		}
	}
	return nil
}

func ping(address string) error {
	var reply Ack
	if err := call(address, "Ping", Empty{}, &reply); err != nil {
		return err
	}
	if !reply.OK {
		return errors.New("ping: negative ack")
	}
	return nil
}

func getPredecessor(address string) (GetPredecessorReply, error) {
	var reply GetPredecessorReply
	err := call(address, "GetPredecessor", Empty{}, &reply)
	return reply, err
}

func getSuccessors(address string) (GetSuccessorsReply, error) {
	var reply GetSuccessorsReply
	err := call(address, "GetSuccessors", Empty{}, &reply)
	return reply, err
}

func notify(address string, node NodeRef) error {
	var reply Ack
	if err := call(address, "Notify", NotifyArgs{Node: node}, &reply); err != nil {
		return err
	}
	if !reply.OK {
		return errors.New("notify: negative ack")
	}
	return nil
}

func findSuccessor(address string, id *big.Int) (FindSuccessorReply, error) {
	var reply FindSuccessorReply
	err := call(address, "FindSuccessor", FindSuccessorArgs{ID: id}, &reply)
	return reply, err
}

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

func getFile(address string, filename string) (GetFileReply, error) {
	var reply GetFileReply
	err := call(address, "Chord.GetFile", GetFileArgs{Filename: filename}, &reply)
	return reply, err
}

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