package raft

import (
	"math"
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
	applyCh   chan ApplyMsg
	applyCond *sync.Cond

	// Persistent state
	currentTerm int
	votedFor    int
	log         []LogEntry

	// Server state and election timing
	state            ServerState
	electionDeadline time.Time

	commitIndex int
	lastApplied int

	nextIndex  []int
	matchIndex []int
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
	rf.applyCh = applyCh
	rf.applyCond = sync.NewCond(&rf.mu)

	rf.currentTerm = 0
	rf.votedFor = -1
	rf.state = Follower
	rf.log = []LogEntry{}

	rf.commitIndex = 0
	rf.lastApplied = 0

	rf.readPersist(persister.ReadRaftState())
	rf.resetElectionTimeout()

	go rf.ticker()
	go rf.heartbeatLoop()
	go rf.applier()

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

	// Get our own last log index and term.
	lastLogIndex := len(rf.log)
	lastLogTerm := 0

	if lastLogIndex > 0 {
		lastLogTerm = rf.log[lastLogIndex-1].Term
	}

	// Check whether the candidate's log is at least as up-to-date as ours.
	logIsUpToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	canVote := rf.votedFor == -1 || rf.votedFor == args.CandidateID

	if canVote && logIsUpToDate {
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

	lastLogIndex := len(rf.log)
	lastLogTerm := 0

	if lastLogIndex > 0 {
		lastLogTerm = rf.log[lastLogIndex-1].Term
	}

	args := &RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateID:  rf.me,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	if votes >= majority {
		rf.becomeLeader()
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
				rf.becomeLeader()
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
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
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

	if args.PrevLogIndex > len(rf.log) {
		reply.Success = false
		return
	}

	if args.PrevLogIndex > 0 && rf.log[args.PrevLogIndex-1].Term != args.PrevLogTerm {
		reply.Success = false
		return
	}

	for i, entry := range args.Entries {
		index := args.PrevLogIndex + i

		// Case 1: Entry doesn't exist.
		if index >= len(rf.log) {
			rf.log = append(rf.log, entry)
			continue
		}

		// Case 2: Entry already matches.
		if rf.log[index].Term == entry.Term {
			continue
		}

		// Case 3: Entry conflicts.
		rf.log = rf.log[:index]

		for j := i; j < len(args.Entries); j++ {
			rf.log = append(rf.log, args.Entries[j])
		}
		break
	}

	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = int(math.Min(float64(args.LeaderCommit), float64(len(rf.log))))
		rf.applyCond.Signal()
	}

	reply.Term = rf.currentTerm
	reply.Success = true
}

func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	for {
		// Wait until there is a committed entry to apply.
		for rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}

		entry := rf.log[rf.lastApplied]

		msg := ApplyMsg{
			CommandValid: true,
			Command:      entry.Command,
			CommandIndex: rf.lastApplied + 1,
		}
		rf.lastApplied++

		rf.mu.Unlock()
		rf.applyCh <- msg
		rf.mu.Lock()
	}
}

func (rf *Raft) becomeLeader() {
	rf.state = Leader

	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))

	for i := range rf.peers {
		rf.nextIndex[i] = len(rf.log) + 1
		rf.matchIndex[i] = 0
	}

	rf.matchIndex[rf.me] = len(rf.log)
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

	rf.mu.Unlock()

	query := func(i int) {
		rf.mu.Lock()

		next := rf.nextIndex[i]
		prevLogIndex := next - 1
		prevLogTerm := 0

		if prevLogIndex > 0 {
			prevLogTerm = rf.log[prevLogIndex-1].Term
		}

		entries := append([]LogEntry(nil), rf.log[next-1:]...)

		args := &AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderID:     rf.me,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries,
			LeaderCommit: rf.commitIndex,
		}

		rf.mu.Unlock()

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

		if rf.state != Leader || rf.currentTerm != args.Term {
			return
		}

		if reply.Success {
			replicatedIndex := args.PrevLogIndex + len(args.Entries)
			rf.matchIndex[i] = int(math.Max(float64(rf.matchIndex[i]), float64(replicatedIndex)))
			rf.nextIndex[i] = int(math.Max(float64(rf.nextIndex[i]), float64(rf.matchIndex[i]+1)))
			rf.advanceCommitIndex()
		} else {
			if rf.nextIndex[i] == next {
				rf.nextIndex[i] = int(math.Max(1, float64(rf.nextIndex[i]-1)))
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

// Advances the leader's commit index when an entry is replicated on a majority.
func (rf *Raft) advanceCommitIndex() {
	if rf.state != Leader {
		return
	}

	majority := len(rf.peers)/2 + 1

	for n := len(rf.log); n > rf.commitIndex; n-- {
		if rf.log[n-1].Term != rf.currentTerm {
			continue
		}

		replicated := 0

		for i := range rf.peers {
			if i == rf.me {
				replicated++
				continue
			}

			if rf.matchIndex[i] >= n {
				replicated++
			}
		}

		if replicated >= majority {
			rf.commitIndex = n
			rf.applyCond.Signal()
			break
		}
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
	rf.mu.Lock()

	if rf.state != Leader {
		rf.mu.Unlock()
		return -1, -1, false
	}

	index := len(rf.log) + 1
	term := rf.currentTerm

	newEntry := LogEntry{
		Command: command,
		Term:    term,
	}

	rf.log = append(rf.log, newEntry)
	rf.matchIndex[rf.me] = index

	rf.mu.Unlock()

	go rf.sendHeartbeats()

	return index, term, true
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
