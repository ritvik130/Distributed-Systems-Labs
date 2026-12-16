package raft

// The service has saved its state through index, so we can discard that prefix.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.killed() || index <= rf.lastIncludedIndex ||
		index > rf.lastApplied || index > rf.commitIndex {
		return
	}

	term := rf.termAt(index)
	localIndex := index - rf.lastIncludedIndex

	// Keep a dummy entry at the snapshot boundary and copy the remaining suffix.
	rf.log = append([]LogEntry{{Term: term}}, rf.log[localIndex+1:]...)
	rf.lastIncludedIndex = index
	rf.snapshot = clone(snapshot)
	rf.persist()
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

// Installs a snapshot received from the leader.
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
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

	// Never move the committed or applied state backwards.
	if args.LastIncludedIndex <= rf.commitIndex {
		return
	}

	index := args.LastIncludedIndex
	term := args.LastIncludedTerm
	newLog := []LogEntry{{Term: term}}

	// Keep the suffix only if our log agrees at the snapshot boundary.
	if index <= rf.lastLogIndex() && rf.termAt(index) == term {
		newLog = append(newLog, rf.log[index-rf.lastIncludedIndex+1:]...)
	}

	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.snapshot = clone(args.Data)
	rf.commitIndex = index
	rf.persist()

	// Only the applier sends ApplyMsgs, preserving delivery order.
	rf.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      clone(rf.snapshot),
		SnapshotTerm:  term,
		SnapshotIndex: index,
	}
	rf.applyCond.Signal()
}

// Sends a snapshot and updates replication progress after the reply.
func (rf *Raft) sendSnapshot(server int, args *InstallSnapshotArgs) {
	var reply InstallSnapshotReply
	if !rf.peers[server].Call("Raft.InstallSnapshot", args, &reply) {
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

	if rf.killed() || rf.state != Leader || rf.currentTerm != args.Term {
		return
	}

	// A delayed snapshot reply must not undo newer replication progress.
	if args.LastIncludedIndex > rf.matchIndex[server] {
		rf.matchIndex[server] = args.LastIncludedIndex
		rf.nextIndex[server] = args.LastIncludedIndex + 1
	}
	rf.advanceCommitIndex()
}
