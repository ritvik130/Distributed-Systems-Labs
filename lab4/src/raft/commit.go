package raft

// Commits current-term entries replicated on a majority. Caller holds rf.mu.
func (rf *Raft) advanceCommitIndex() {
	if rf.state != Leader {
		return
	}

	majority := len(rf.peers)/2 + 1

	for index := rf.lastLogIndex(); index > rf.commitIndex; index-- {
		if rf.termAt(index) != rf.currentTerm {
			continue
		}

		count := 0
		for _, matched := range rf.matchIndex {
			if matched >= index {
				count++
			}
		}

		if count >= majority {
			rf.commitIndex = index
			rf.applyCond.Signal()
			return
		}
	}
}

// Delivers committed commands to the application in log order.
func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		// Wait until there is a committed entry to apply.
		for rf.pendingSnapshot == nil && rf.lastApplied >= rf.commitIndex && !rf.killed() {
			rf.applyCond.Wait()
		}

		if rf.killed() {
			rf.mu.Unlock()
			return
		}

		var msg ApplyMsg

		// Deliver a pending snapshot before any later log entries.
		if rf.pendingSnapshot != nil {
			msg = *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			rf.lastApplied = msg.SnapshotIndex
		} else {
			index := rf.lastApplied + 1
			msg = ApplyMsg{
				CommandValid: true,
				Command:      rf.log[index-rf.lastIncludedIndex].Command,
				CommandIndex: index,
			}
			// The service may call Snapshot as soon as it receives this message.
			rf.lastApplied = index
		}
		rf.mu.Unlock()

		select {
		case rf.applyCh <- msg:
		case <-rf.done:
			return
		}
	}
}
