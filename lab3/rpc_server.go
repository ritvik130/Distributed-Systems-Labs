package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"
)

// Used for dialing, reading and writing, on both client and server.
const rpcTimeout = 2 * time.Second

func rpcServer(address string, node *Node) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("TCP listen error: %w", err)
	}
	defer listener.Close()

	fmt.Println("RPC server listening on", address)

	for {
		conn, err := listener.Accept()
		if err != nil {
			return fmt.Errorf("accept error: %w", err)
		}
		go handleConnection(conn, node)
	}
}

func handleConnection(conn net.Conn, node *Node) {
	defer conn.Close()

	// A silent or slow peer must not hold this goroutine forever.
	if err := conn.SetDeadline(time.Now().Add(rpcTimeout)); err != nil {
		return
	}

	var request Request
	if err := json.NewDecoder(conn).Decode(&request); err != nil {
		return
	}

	response := dispatch(request, node)

	if err := json.NewEncoder(conn).Encode(response); err != nil {
		fmt.Println("Error sending response:", err)
	}
}

func dispatch(request Request, node *Node) (resp Response) {
	defer func() {
		if r := recover(); r != nil {
			fmt.Println("panic while handling", request.Method, ":", r)
			resp = fail("internal error")
		}
	}()

	switch request.Method {
	case "Ping":
		return respond(handlePing(), nil)

	case "GetPredecessor":
		return respond(handleGetPredecessor(node), nil)

	case "GetSuccessors":
		return respond(handleGetSuccessors(node), nil)

	case "Notify":
		var args NotifyArgs
		if err := json.Unmarshal(request.Payload, &args); err != nil {
			return fail("invalid Notify request")
		}
		return respond(handleNotify(node, args))

	case "FindSuccessor":
		var args FindSuccessorArgs
		if err := json.Unmarshal(request.Payload, &args); err != nil {
			return fail("invalid FindSuccessor request")
		}
		return respond(handleFindSuccessor(node, args))
	
	case "Chord.PutFile":
		var args PutFileArgs
		err := json.Unmarshal(request.Payload, &args)
		if err != nil {
			return fail("invalid PutFile request")
		}
		return respond(handlePutFile(node, args))

	case "Chord.GetFile":
		var args GetFileArgs
		err := json.Unmarshal(request.Payload, &args)
		if err != nil {
			return fail("invalid GetFile request")
		}
		return respond(handleGetFile(node, args))

	case "Chord.TransferFiles":
		var args TransferFilesArgs
		err := json.Unmarshal(request.Payload, &args)
		if err != nil {
			return fail("invalid TransferFiles request")
		}
		return respond(handleTransferFiles(node, args))
	default:
		return fail("Unknown RPC method: " + request.Method)
	}
}

// respond turns a handler's result into a Response.
func respond(value any, err error) Response {
	if err != nil {
		return fail(err.Error())
	}
	payload, encodeErr := json.Marshal(value)
	if encodeErr != nil {
		return fail("could not encode reply")
	}
	return Response{Success: true, Payload: payload}
}

func fail(message string) Response {
	return Response{Success: false, Error: message}
}

func handlePing() Ack {
	return Ack{OK: true}
}

func handleGetPredecessor(node *Node) GetPredecessorReply {
	node.mu.Lock()
	defer node.mu.Unlock()

	reply := GetPredecessorReply{}
	if node.Predecessor != nil {
		reply.HasPredecessor = true
		reply.Node = *node.Predecessor
	}
	return reply
}

func handleGetSuccessors(node *Node) GetSuccessorsReply {
	node.mu.Lock()
	defer node.mu.Unlock()

	successors := make([]NodeRef, len(node.Successors))
	copy(successors, node.Successors)
	return GetSuccessorsReply{Successors: successors}
}

func handleNotify(node *Node, args NotifyArgs) (Ack, error) {
	if args.Node.ID == nil {
		return Ack{}, errors.New("notify: candidate has no ID")
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	// Ignore a node notifying us with our own ID.
	if args.Node.ID.Cmp(node.SelfRef.ID) == 0 {
		return Ack{OK: true}, nil
	}

	if node.Predecessor == nil ||
		between(args.Node.ID, node.Predecessor.ID, node.SelfRef.ID, false) {
		candidate := args.Node
		node.Predecessor = &candidate
	}
	return Ack{OK: true}, nil
}

func handleFindSuccessor(node *Node, args FindSuccessorArgs) (FindSuccessorReply, error) {
	if args.ID == nil {
		return FindSuccessorReply{}, errors.New("FindSuccessor: missing ID")
	}
	return node.findSuccessor(args.ID)
}

func handlePutFile(node *Node, args PutFileArgs) (Ack, error) {
	if args.Filename == "" {
		return Ack{}, errors.New("PutFile: empty filename")
	}

	node.storeFile(args.Filename, args.Content)
	return Ack{OK: true}, nil
}

func handleGetFile(node *Node, args GetFileArgs) (GetFileReply, error) {
	if args.Filename == "" {
		return GetFileReply{}, errors.New("GetFile: empty filename")
	}

	content, found := node.loadFile(args.Filename)
	return GetFileReply{Found: found, Content: content}, nil
}

func handleTransferFiles(node *Node, args TransferFilesArgs) (Ack, error) {
	for filename, content := range args.Files {
		node.storeFile(filename, content)
	}
	return Ack{OK: true}, nil
}