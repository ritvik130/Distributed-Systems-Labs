package raft

import (
	"math/rand"
	"time"
)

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
		rf.persist()
	}

	reply.Term = rf.currentTerm

	// Get our own last log index and term.
	lastLogIndex := rf.lastLogIndex()
	lastLogTerm := rf.termAt(lastLogIndex)

	// Check whether the candidate's log is at least as up-to-date as ours.
	logIsUpToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	canVote := rf.votedFor == -1 || rf.votedFor == args.CandidateID

	if canVote && logIsUpToDate {
		rf.votedFor = args.CandidateID
		rf.persist()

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
	rf.persist()

	rf.resetElectionTimeout()

	args := &RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateID:  rf.me,
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.termAt(rf.lastLogIndex()),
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
			rf.persist()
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

// Initializes replication state after winning an election. Caller holds rf.mu.
func (rf *Raft) becomeLeader() {
	rf.state = Leader

	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))

	for i := range rf.peers {
		rf.nextIndex[i] = rf.lastLogIndex() + 1
	}

	rf.matchIndex[rf.me] = rf.lastLogIndex()
}
