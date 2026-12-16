package raft

import "time"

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
		rf.persist()
	}

	rf.state = Follower
	rf.resetElectionTimeout()
	reply.Term = rf.currentTerm

	// The requested prefix is already covered by our snapshot.
	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		return
	}

	// Check if the previous log entry exists.
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.ConflictIndex = rf.lastLogIndex() + 1
		return
	}

	// Find the beginning of the conflicting term.
	if rf.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		reply.ConflictTerm = rf.termAt(args.PrevLogIndex)
		reply.ConflictIndex = args.PrevLogIndex

		for reply.ConflictIndex > rf.lastIncludedIndex &&
			rf.termAt(reply.ConflictIndex-1) == reply.ConflictTerm {

			reply.ConflictIndex--
		}

		return
	}

	// Skip matching entries and replace or append the rest.
	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i
		localIndex := index - rf.lastIncludedIndex

		// Append missing entries.
		if index > rf.lastLogIndex() {
			rf.log = append(rf.log, args.Entries[i:]...)
			rf.persist()
			break
		}

		// Replace conflicting entries.
		if rf.log[localIndex].Term != entry.Term {
			rf.log = append(rf.log[:localIndex], args.Entries[i:]...)
			rf.persist()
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
		rf.applyCond.Signal()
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

		// The follower needs entries that we have already compacted.
		if sentNext <= rf.lastIncludedIndex {
			args := &InstallSnapshotArgs{
				Term:              term,
				LeaderID:          rf.me,
				LastIncludedIndex: rf.lastIncludedIndex,
				LastIncludedTerm:  rf.log[0].Term,
				Data:              clone(rf.snapshot),
			}
			rf.mu.Unlock()
			rf.sendSnapshot(i, args)
			return
		}

		args := &AppendEntriesArgs{
			Term:         term,
			LeaderID:     rf.me,
			PrevLogIndex: sentNext - 1,
			PrevLogTerm:  rf.termAt(sentNext - 1),
			Entries:      append([]LogEntry(nil), rf.log[sentNext-rf.lastIncludedIndex:]...),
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
			rf.persist()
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
			for j := rf.lastLogIndex(); j >= rf.lastIncludedIndex; j-- {
				if rf.termAt(j) == reply.ConflictTerm {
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
	rf.persist()

	index := rf.lastLogIndex()

	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1

	rf.advanceCommitIndex()

	return index, rf.currentTerm, true
}
