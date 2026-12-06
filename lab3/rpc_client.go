package main

import (
	"encoding/json"
	"fmt"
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
