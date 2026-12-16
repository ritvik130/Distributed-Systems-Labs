package raft

import (
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labrpc"
)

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
	currentTerm       int
	votedFor          int
	log               []LogEntry
	lastIncludedIndex int
	snapshot          []byte

	// Volatile state (2B)
	commitIndex     int
	lastApplied     int
	nextIndex       []int
	matchIndex      []int
	applyCh         chan ApplyMsg
	applyCond       *sync.Cond
	done            chan struct{}
	pendingSnapshot *ApplyMsg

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
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.done = make(chan struct{})

	rf.readPersist(persister.ReadRaftState())
	rf.snapshot = persister.ReadSnapshot()
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex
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

// Stops the peer and wakes the applier if it is waiting.
func (rf *Raft) Kill() {
	if atomic.CompareAndSwapInt32(&rf.dead, 0, 1) {
		close(rf.done)

		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
	}
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}
