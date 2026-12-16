package raft

type LogEntry struct {
	Term    int
	Command interface{}
}

// Returns the global index of the last retained log entry.
// Caller holds rf.mu (or is initializing the peer).
func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

// Returns the term at a retained global index, including the snapshot boundary.
func (rf *Raft) termAt(index int) int {
	return rf.log[index-rf.lastIncludedIndex].Term
}
