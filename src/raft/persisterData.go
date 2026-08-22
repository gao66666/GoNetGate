package raft

//
// support for Raft and kvraft to save persistent
// Raft state (log &c) and k/v server snapshots.
//
// we will use the original persister.go to test your code for grading.
// so, while you can modify this code to help you debug, please
// test with the original before submitting.
//

import (
	"sync"
	"time"
)

type Persister struct {
	mu        sync.Mutex
	raftstate []byte
	snapshot  []byte
}

func MakePersister() *Persister {
	return &Persister{}
}

func clone(orig []byte) []byte {
	x := make([]byte, len(orig))
	copy(x, orig)
	return x
}

func (ps *Persister) Copy() *Persister {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	np := MakePersister()
	np.raftstate = ps.raftstate
	np.snapshot = ps.snapshot
	return np
}

func (ps *Persister) SaveRaftState(state []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.raftstate = clone(state)
}

func (ps *Persister) ReadRaftState() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return clone(ps.raftstate)
}

func (ps *Persister) RaftStateSize() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.raftstate)
}

// Save both Raft state and K/V snapshot as a single atomic action,
// to help avoid them getting out of sync.
func (ps *Persister) SaveStateAndSnapshot(state []byte, snapshot []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.raftstate = clone(state)
	ps.snapshot = clone(snapshot)
}

func (ps *Persister) ReadSnapshot() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return clone(ps.snapshot)
}

func (ps *Persister) SnapshotSize() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.snapshot)
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Snapshot          []byte
}
type InstallSnapshotReply struct {
	Term    int
	Success bool
}

func (rf *Raft) SendSnapshot(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) {

	if !rf.peers[server].Call("Raft.ReceiveInstallSnapshot", args, reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomFollower(reply.Term)
		return
	}
	if !reply.Success || !rf.isStateUnchanged(Leader, args.Term) {
		return
	}
	if args.LastIncludedIndex > rf.matchIndex[server] {
		rf.matchIndex[server] = args.LastIncludedIndex
	}
	if args.LastIncludedIndex+1 > rf.nextIndex[server] {
		rf.nextIndex[server] = args.LastIncludedIndex + 1
	}
	rf.sendReplication(server)
}

func (rf *Raft) ReceiveInstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term > rf.currentTerm {
		rf.becomFollower(args.Term)
	}
	if args.Term == rf.currentTerm && rf.character != Follower {
		rf.character = Follower
	}
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		reply.Success = false
		return
	}
	rf.lastHeartbeatTime = time.Now()
	rf.electionTimeout = randomElectionTimeout()
	reply.Term = rf.currentTerm
	if args.LastIncludedIndex <= rf.lastIncludedIndex ||
		args.LastIncludedIndex <= rf.commitIndex {
		// 让follower不必重复安装已拥有该快照边界或更靠后的状态。
		//正常情况下，follower 的 lastIncludedIndex 不会大于 leader 的 lastIncludedIndex。
		//但是RPC延时可能导致 follower 的 lastIncludedIndex 大于 leader 的 lastIncludedIndex。
		reply.Success = true
		return
	}
	reply.Success = true

	keepSuffix := args.LastIncludedIndex <= rf.lastLogIndex() &&
		rf.logTermAt(args.LastIncludedIndex) == args.LastIncludedTerm

	if keepSuffix {
		rf.logs = append(
			[]LogEntry{{Term: args.LastIncludedTerm}},
			rf.entriesFrom(args.LastIncludedIndex+1)...,
		)
	} else {
		rf.logs = []LogEntry{{Term: args.LastIncludedTerm}}
	}
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.commitIndex = args.LastIncludedIndex
	rf.lastAppliedIndex = args.LastIncludedIndex

	rf.persister.SaveStateAndSnapshot(
		rf.encodePersistentState(),
		args.Snapshot,
	)
	rf.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Snapshot,
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}

}
