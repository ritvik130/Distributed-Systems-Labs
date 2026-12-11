package raft

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labrpc"
)

// Types and constants
// -------------------

type ServerState int

const (
	Follower ServerState = iota
	Candidate
	Leader
)

const (
	minElectionTimeout = 400 * time.Millisecond
	maxElectionTimeout = 700 * time.Millisecond
	heartbeatInterval  = 120 * time.Millisecond
)

type LogEntry struct {
	Term    int
	Command interface{}
}

type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type Raft struct {
	mu        sync.Mutex
	peers     []*labrpc.ClientEnd
	persister *Persister
	me        int
	dead      int32

	// Persistent state
	currentTerm int
	votedFor    int
	log         []LogEntry

	// Server state and election timing
	state            ServerState
	electionDeadline time.Time
}

// Initialization and lifecycle
// ----------------------------

// Creates and initializes a Raft peer.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {

	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	rf.currentTerm = 0
	rf.votedFor = -1
	rf.state = Follower
	rf.log = []LogEntry{}

	rf.readPersist(persister.ReadRaftState())
	rf.resetElectionTimeout()

	go rf.ticker()
	go rf.heartbeatLoop()

	return rf
}

// Returns the current term and whether this peer is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	var term int
	var isleader bool

	term = rf.currentTerm
	isleader = rf.state == Leader

	return term, isleader
}

func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// Part 2A - Leader election
// -------------------------

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// Sets a new randomized election deadline.
func (rf *Raft) resetElectionTimeout() {
	timeout := int(minElectionTimeout) + rand.Intn(int(maxElectionTimeout)-int(minElectionTimeout))

	rf.electionDeadline = time.Now().Add(time.Duration(timeout))
}

// Handles incoming vote requests.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
	}

	reply.Term = rf.currentTerm

	if rf.votedFor == -1 || rf.votedFor == args.CandidateID {
		rf.votedFor = args.CandidateID
		reply.VoteGranted = true
		rf.resetElectionTimeout()
	}
}

func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// Starts a new election and processes vote replies.
func (rf *Raft) startElection() {
	votes := 1
	majority := len(rf.peers)/2 + 1

	rf.mu.Lock()

	if rf.state == Leader || time.Now().Before(rf.electionDeadline) {
		rf.mu.Unlock()
		return
	}

	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me

	rf.resetElectionTimeout()

	args := &RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateID:  rf.me,
		LastLogIndex: 0,
		LastLogTerm:  0,
	}

	if votes >= majority {
		rf.state = Leader
		rf.mu.Unlock()
		return
	}

	rf.mu.Unlock()

	query := func(i int) {
		var reply RequestVoteReply

		ok := rf.sendRequestVote(i, args, &reply)

		if !ok {
			return
		}

		rf.mu.Lock()
		defer rf.mu.Unlock()

		if reply.Term > rf.currentTerm {
			rf.currentTerm = reply.Term
			rf.votedFor = -1
			rf.state = Follower
			rf.resetElectionTimeout()
			return
		}

		if rf.state != Candidate || rf.currentTerm != args.Term {
			return
		}

		if reply.VoteGranted {
			votes++

			if votes >= majority {
				rf.state = Leader
			}
		}
	}

	for i := range rf.peers {
		if i == rf.me {
			continue
		}

		go query(i)
	}
}

// Checks whether a new election should start.
// Your code here (2A): finish the ticker.
// Checks whether a new election should start.
func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.startElection()
		time.Sleep(15 * time.Millisecond)
	}
}

// Part 2A - Heartbeats
// --------------------

type AppendEntriesArgs struct {
	Term     int
	LeaderID int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

// Handles incoming heartbeats.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}

	rf.state = Follower
	rf.resetElectionTimeout()

	reply.Success = true
	reply.Term = rf.currentTerm
}

// Sends an AppendEntries RPC to a peer.
func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// Sends a round of heartbeats to the other peers.
func (rf *Raft) sendHeartbeats() {
	rf.mu.Lock()

	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}

	args := &AppendEntriesArgs{
		Term:     rf.currentTerm,
		LeaderID: rf.me,
	}

	rf.mu.Unlock()

	query := func(i int) {
		var reply AppendEntriesReply

		ok := rf.sendAppendEntries(i, args, &reply)

		if !ok {
			return
		}

		rf.mu.Lock()
		defer rf.mu.Unlock()

		if reply.Term > rf.currentTerm {
			rf.currentTerm = reply.Term
			rf.votedFor = -1
			rf.state = Follower
			rf.resetElectionTimeout()
			return
		}
	}

	for i := range rf.peers {
		if i == rf.me {
			continue
		}

		go query(i)
	}
}

// Periodically sends heartbeats while the peer is alive.
func (rf *Raft) heartbeatLoop() {
	for !rf.killed() {
		rf.sendHeartbeats()
		time.Sleep(heartbeatInterval)
	}
}

// Part 2B - Log replication
// -------------------------

func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (2B).

	return index, term, isLeader
}

// Part 2C - Persistence
// ---------------------

func (rf *Raft) persist() {
	// Your code here (2C).
}

func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 {
		return
	}
	// Your code here (2C).
}

// Part 2D - Snapshots
// -------------------

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (2D).
}
