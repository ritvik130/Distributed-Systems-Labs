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
			if errors.Is(err, net.ErrClosed) {
				return
			}

			fmt.Println("accept error:", err)
			time.Sleep(100 * time.Millisecond)
			continue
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

	// Recover from panics during request handling so a single bad RPC does not
	// crash the process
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

	case "Chord.PutReplicaFile":
		var args PutReplicaFileArgs
		if err := json.Unmarshal(request.Payload, &args); err != nil {
			return fail("invalid PutReplicaFile request")
		}
		return respond(handlePutReplicaFile(node, args))

	case "Chord.GetReplicaFile":
		var args GetReplicaFileArgs
		if err := json.Unmarshal(request.Payload, &args); err != nil {
			return fail("invalid GetReplicaFile request")
		}
		return respond(handleGetReplicaFile(node, args))
	case "Kademlia.FindNode":
		var args FindNodeArgs

		if err := json.Unmarshal(request.Payload, &args); err != nil {
			return fail("invalid FindNode request")
		}

		return respond(handleFindNode(node, args))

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

// Stores an incoming file in local storage.
func handlePutFile(node *Node, args PutFileArgs) (Ack, error) {
	if args.Filename == "" {
		return Ack{}, errors.New("PutFile: empty filename")
	}

	if err := node.storeFileAndReplicate(args.Filename, args.Content); err != nil {
		return Ack{}, err
	}

	return Ack{OK: true}, nil
}

// Retrieves a file from local storage.
func handleGetFile(node *Node, args GetFileArgs) (GetFileReply, error) {
	if args.Filename == "" {
		return GetFileReply{}, errors.New("GetFile: empty filename")
	}

	content, version, found := node.loadFileWithVersion(args.Filename)
	return GetFileReply{Found: found, Content: content, Version: version}, nil
}

// Stores a batch of incoming files.
func handleTransferFiles(node *Node, args TransferFilesArgs) (Ack, error) {
	for filename, content := range args.Files {
		var err error
		if version, hasVersion := args.Versions[filename]; hasVersion {
			err = node.storeFileWithVersion(filename, content, version)
			if err == nil {
				storedContent, storedVersion, found := node.loadFileWithVersion(filename)
				if found {
					err = node.replicateFile(filename, storedContent, storedVersion)
				}
			}
		} else {
			err = node.storeFileAndReplicate(filename, content)
		}
		if err != nil {
			return Ack{OK: false}, fmt.Errorf("TransferFiles: failed to store %s: %w", filename, err)
		}
	}
	return Ack{OK: true}, nil
}

// Stores an incoming replica in local replica storage.
func handlePutReplicaFile(node *Node, args PutReplicaFileArgs) (Ack, error) {
	if args.Filename == "" {
		return Ack{}, errors.New("PutReplicaFile: empty filename")
	}

	if err := node.storeReplica(args.Filename, args.Replica); err != nil {
		return Ack{}, err
	}

	return Ack{OK: true}, nil
}

// Retrieves a replica from local replica storage.
func handleGetReplicaFile(node *Node, args GetReplicaFileArgs) (GetReplicaFileReply, error) {
	if args.Filename == "" {
		return GetReplicaFileReply{}, errors.New("GetReplicaFile: empty filename")
	}

	replica, found := node.loadReplica(args.Filename)
	return GetReplicaFileReply{Found: found, Replica: replica}, nil
}

// Returns the closest known contacts to the requested target.
func handleFindNode(node *Node, args FindNodeArgs) (FindNodeReply, error) {
	if args.Target == nil || args.Target.Sign() < 0 ||
		args.Target.BitLen() > m {
		return FindNodeReply{}, fmt.Errorf("invalid target ID")
	}

	if args.Sender.ID == nil || args.Sender.Address == "" ||
		args.Sender.ID.Sign() < 0 || args.Sender.ID.BitLen() > m {
		return FindNodeReply{}, fmt.Errorf("invalid sender")
	}

	node.rememberContact(args.Sender)

	return FindNodeReply{
		Node:     node.SelfRef,
		Contacts: node.closestContacts(args.Target),
	}, nil
}
