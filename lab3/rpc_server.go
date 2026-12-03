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

// Accepts incoming RPC connections.
func rpcServer(listener net.Listener, node *Node) {
	defer listener.Close()

	fmt.Println("RPC server listening on", listener.Addr())

	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("accept error:", err)
			return
		}

		go handleConnection(conn, node)
	}
}

// Handles one RPC request and response per TCP connection.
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

// Dispatches a decoded request to the corresponding RPC handler.
func dispatch(request Request, node *Node) (resp Response) {

	defer func() {
		if r := recover(); r != nil {
			fmt.Println("panic while handling", request.Method, ":", r)
			resp = fail("internal error")
		}
	}()

	switch request.Method {
	case "Chord.Ping":
		return respond(handlePing(), nil)

	case "Chord.GetPredecessor":
		return respond(handleGetPredecessor(node), nil)

	case "Chord.GetSuccessors":
		return respond(handleGetSuccessors(node), nil)

	case "Chord.Notify":
		var args NotifyArgs
		if err := json.Unmarshal(request.Payload, &args); err != nil {
			return fail("invalid Notify request")
		}
		return respond(handleNotify(node, args))

	case "Chord.FindSuccessor":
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

// Builds an error response for the caller.
func fail(message string) Response {
	return Response{Success: false, Error: message}
}

// Acknowledges a liveness check.
func handlePing() Ack {
	return Ack{OK: true}
}

// Returns the current predecessor.
func handleGetPredecessor(node *Node) GetPredecessorReply {
	return node.getPredecessor()
}

// Returns a snapshot of the successor list.
func handleGetSuccessors(node *Node) GetSuccessorsReply {
	return GetSuccessorsReply{
		Successors: node.getSuccessors(),
	}
}

// Passes a predecessor candidate to the Chord core.
func handleNotify(node *Node, args NotifyArgs) (Ack, error) {
	err := node.notify(args.Node)

	if err != nil {
		return Ack{}, err
	}

	return Ack{OK: true}, nil
}

// Returns the owner or alternative routing hops.
func handleFindSuccessor(node *Node, args FindSuccessorArgs) (FindSuccessorReply, error) {
	return node.findSuccessor(args.ID)
}

// Stores an incoming file in local storage.
func handlePutFile(node *Node, args PutFileArgs) (Ack, error) {
	if args.Filename == "" {
		return Ack{}, errors.New("PutFile: empty filename")
	}

	node.storeFile(args.Filename, args.Content)
	return Ack{OK: true}, nil
}

// Retrieves a file from local storage.
func handleGetFile(node *Node, args GetFileArgs) (GetFileReply, error) {
	if args.Filename == "" {
		return GetFileReply{}, errors.New("GetFile: empty filename")
	}

	content, found := node.loadFile(args.Filename)
	return GetFileReply{Found: found, Content: content}, nil
}

// Stores a batch of incoming files.
func handleTransferFiles(node *Node, args TransferFilesArgs) (Ack, error) {
	for filename, content := range args.Files {
		node.storeFile(filename, content)
	}
	return Ack{OK: true}, nil
}
