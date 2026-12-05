package main

import (
	"encoding/json"
	"math/big"
	"time"
)

const m = 160

// Identifies a node by its network address and immutable ID.
type NodeRef struct {
	Address string
	ID      *big.Int
}

// Generic JSON RPC request envelope.
type Request struct {
	Method  string          `json:"method"`
	Payload json.RawMessage `json:"payload"`
}

// Generic JSON RPC response envelope.
type Response struct {
	Success bool            `json:"success"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Error   string          `json:"error,omitempty"`
}

// Holds the node configuration and maintenance intervals.
type Config struct {
	Address            string
	JoinAddress        string
	IDOverride         string
	StabilizeInterval  time.Duration
	FixFingersInterval time.Duration
	CheckPredInterval  time.Duration
	SuccessorCount     int
	StorageRoot        string
}

// Defines the RPC function used for communication between nodes.
type RPCFunc func(address string, method string, request any, reply any) error

type Empty struct{}

type Ack struct {
	OK bool
}

type FindSuccessorArgs struct {
	ID *big.Int
}

// Contains the owner when Found is true, or routing candidates otherwise.
type FindSuccessorReply struct {
	Found      bool
	Node       NodeRef
	Candidates []NodeRef
}

// HasPredecessor is false when the predecessor is unknown.
type GetPredecessorReply struct {
	HasPredecessor bool
	Node           NodeRef
}

type GetSuccessorsReply struct {
	Successors []NodeRef
}

type NotifyArgs struct {
	Node NodeRef
}

type ReplicaFile struct {
	Content string
	Owner   NodeRef
	Version uint64
}
