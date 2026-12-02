package main

import (
    "math/big"
    "time"
    "encoding/json"
)

const m = 160

type NodeRef struct {
    Address string
    ID      *big.Int
}

// Generic transport structures
type Request struct {
    Method  string          `json:"method"`
    Payload json.RawMessage `json:"payload"`
}

type Response struct {
    Success bool            `json:"success"`
    Payload json.RawMessage `json:"payload,omitempty"`
    Error   string          `json:"error,omitempty"`
}

type Config struct {
    Address            string
    JoinAddress        string
    IDOverride         string
    StabilizeInterval  time.Duration
    FixFingersInterval time.Duration
    CheckPredInterval  time.Duration
    SuccessorCount     int
}

type Empty struct{}

type Ack struct {
    OK bool
}

type FindSuccessorArgs struct {
    ID *big.Int
}

type FindSuccessorReply struct {
    Found      bool
    Node       NodeRef
    Candidates []NodeRef
}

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
