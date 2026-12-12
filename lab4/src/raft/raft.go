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

	// Volatile state (2B)
	commitIndex int
	lastApplied int
	nextIndex   []int
	matchIndex  []int
	applyCh     chan ApplyMsg
	done        chan struct{}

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
	rf.log = []LogEntry{{Term: 0}}
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.applyCh = applyCh
	rf.done = make(chan struct{})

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

// thread-safe version of if dead == 0 then dead = 1 close(done)
func (rf *Raft) Kill() {
	if atomic.CompareAndSwapInt32(&rf.dead, 0, 1) {
		close(rf.done)
	}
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

	lastLogIndex := len(rf.log) - 1
	lastLogTerm := rf.log[lastLogIndex].Term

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

	if rf.killed() || rf.state == Leader || time.Now().Before(rf.electionDeadline) {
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
		LastLogIndex: len(rf.log) - 1,
		LastLogTerm:  rf.log[len(rf.log)-1].Term,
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

		if rf.killed() || rf.state != Candidate || rf.currentTerm != args.Term {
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
func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.startElection()
		time.Sleep(15 * time.Millisecond)
	}
}

// Parts 2A and 2B - Heartbeats and replication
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
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
}

// Handles incoming heartbeats and log replication requests.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Success = false
	reply.ConflictTerm = -1

	// Reject outdated leaders.
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}

	rf.state = Follower
	rf.resetElectionTimeout()
	reply.Term = rf.currentTerm

	// Check if the previous log entry exists.
	if args.PrevLogIndex >= len(rf.log) {
		reply.ConflictIndex = len(rf.log)
		return
	}

	// Find the beginning of the conflicting term.
	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.ConflictTerm = rf.log[args.PrevLogIndex].Term
		reply.ConflictIndex = args.PrevLogIndex

		for reply.ConflictIndex > 0 &&
			rf.log[reply.ConflictIndex-1].Term == reply.ConflictTerm {

			reply.ConflictIndex--
		}

		return
	}

	// Skip matching entries and replace or append the rest.
	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i

		// Append missing entries.
		if index >= len(rf.log) {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}

		// Replace conflicting entries.
		if rf.log[index].Term != entry.Term {
			rf.log = append(rf.log[:index], args.Entries[i:]...)
			break
		}
	}

	// Update the commit index without exceeding the matched log.
	lastMatched := args.PrevLogIndex + len(args.Entries)
	newCommit := args.LeaderCommit

	// Limit commitment to matching entries.
	if newCommit > lastMatched {
		newCommit = lastMatched
	}

	// Only advance the commit index.
	if newCommit > rf.commitIndex {
		rf.commitIndex = newCommit
	}

	reply.Success = true
}

// Sends an AppendEntries RPC to a peer.
func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// Sends each follower the log entries it needs, or an empty heartbeat.
func (rf *Raft) sendHeartbeats() {
	rf.mu.Lock()

	if rf.killed() || rf.state != Leader {
		rf.mu.Unlock()
		return
	}

	term := rf.currentTerm
	rf.mu.Unlock()

	query := func(i int) {
		rf.mu.Lock()

		if rf.killed() || rf.state != Leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return
		}

		sentNext := rf.nextIndex[i]

		args := &AppendEntriesArgs{
			Term:         term,
			LeaderID:     rf.me,
			PrevLogIndex: sentNext - 1,
			PrevLogTerm:  rf.log[sentNext-1].Term,
			Entries:      append([]LogEntry(nil), rf.log[sentNext:]...),
			LeaderCommit: rf.commitIndex,
		}

		rf.mu.Unlock()

		var reply AppendEntriesReply

		if !rf.sendAppendEntries(i, args, &reply) {
			return
		}

		rf.mu.Lock()
		defer rf.mu.Unlock()

		// Step down if a higher term is discovered.
		if reply.Term > rf.currentTerm {
			rf.currentTerm = reply.Term
			rf.votedFor = -1
			rf.state = Follower
			rf.resetElectionTimeout()
			return
		}

		// Ignore replies from previous terms or leadership.
		if rf.killed() || rf.state != Leader || rf.currentTerm != args.Term {
			return
		}

		// Successful replication.
		if reply.Success {
			matched := args.PrevLogIndex + len(args.Entries)

			if matched > rf.matchIndex[i] {
				rf.matchIndex[i] = matched
				rf.nextIndex[i] = matched + 1
			}

			rf.advanceCommitIndex()
			return
		}

		// Ignore outdated conflict replies.
		if rf.nextIndex[i] != sentNext {
			return
		}

		// Find the next index to retry from.
		newNext := reply.ConflictIndex

		if reply.ConflictTerm != -1 {
			for j := len(rf.log) - 1; j > 0; j-- {
				if rf.log[j].Term == reply.ConflictTerm {
					newNext = j + 1
					break
				}
			}
		}

		// Do not go behind confirmed entries.
		if newNext < rf.matchIndex[i]+1 {
			newNext = rf.matchIndex[i] + 1
		}

		rf.nextIndex[i] = newNext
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

// Appends a client command to the leader log without waiting for commitment.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.killed() || rf.state != Leader {
		return -1, rf.currentTerm, false
	}

	newLog := LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	}

	rf.log = append(rf.log, newLog)
	index := len(rf.log) - 1

	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1

	rf.advanceCommitIndex()

	return index, rf.currentTerm, true
}

// Initializes replication state after winning an election. Caller holds rf.mu.
func (rf *Raft) becomeLeader() {
	rf.state = Leader
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))

	for i := range rf.peers {
		rf.nextIndex[i] = len(rf.log)
	}
	rf.matchIndex[rf.me] = len(rf.log) - 1
}

// Commits current-term entries replicated on a majority. Caller holds rf.mu.
func (rf *Raft) advanceCommitIndex() {
	for index := len(rf.log) - 1; index > rf.commitIndex; index-- {
		if rf.log[index].Term != rf.currentTerm {
			continue
		}

		count := 0
		for _, matched := range rf.matchIndex {
			if matched >= index {
				count++
			}
		}

		if count >= len(rf.peers)/2+1 {
			rf.commitIndex = index
			return
		}
	}
}

// Delivers committed commands to the application in log order.
func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.lastApplied >= rf.commitIndex {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}

		index := rf.lastApplied + 1
		msg := ApplyMsg{
			CommandValid: true,
			Command:      rf.log[index].Command,
			CommandIndex: index,
		}
		rf.mu.Unlock()

		select {
		case rf.applyCh <- msg:
		case <-rf.done:
			return
		}

		rf.mu.Lock()
		rf.lastApplied = index
		rf.mu.Unlock()
	}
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
