package raft

import (
	"sort"
	"time"
)

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	Entries      []LogEntry
	PrevLogTerm  int
	PrevLogIndex int
	CommitIndex  int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
}

// checkCommit 根据多数 matchIndex 推进 leader 的 commitIndex。
// 调用方必须持有 rf.mu。
func (rf *Raft) checkCommit() {
	match := make([]int, len(rf.matchIndex))
	copy(match, rf.matchIndex)
	match[rf.me] = rf.lastLogIndex()
	sort.Ints(match)
	majorityIndex := match[len(match)/2]
	if majorityIndex > rf.commitIndex && rf.logTermAt(majorityIndex) == rf.currentTerm {
		rf.commitIndex = majorityIndex
	}
}

// applyLogs 按索引顺序将已提交日志送往状态机。
func (rf *Raft) applyLogs() {
	for !rf.killed() {
		rf.mu.Lock()

		if rf.pendingSnapshot != nil {
			applyMsg := *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			rf.mu.Unlock()
			rf.apply <- applyMsg
			continue
		}
		if rf.lastAppliedIndex >= rf.commitIndex {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}
		next := rf.lastAppliedIndex + 1
		applyMsg := ApplyMsg{
			CommandValid: true,
			Command:      rf.logAt(next).Command,
			CommandIndex: next,
		}
		rf.mu.Unlock()

		// 发送给状态机时不能持有 rf.mu；状态机可能同步调用 Snapshot。
		rf.apply <- applyMsg

		rf.mu.Lock()
		// 发送期间可能安装了更新的快照，因此不能将 lastAppliedIndex 回退。
		rf.lastAppliedIndex = max(rf.lastAppliedIndex, next)
		rf.mu.Unlock()
	}
}

// SendAppendEntries 发送复制请求并据回复更新 follower 复制进度。
func (rf *Raft) SendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) {
	if !rf.peers[server].Call("Raft.ReceiveAppendEntries", args, reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomFollower(reply.Term)
		return
	}
	if !rf.isStateUnchanged(Leader, args.Term) {
		return
	}
	if reply.Success {
		if args.PrevLogIndex+len(args.Entries) > rf.matchIndex[server] {
			rf.matchIndex[server] = args.PrevLogIndex + len(args.Entries)
		}
		rf.nextIndex[server] = rf.matchIndex[server] + 1
		rf.checkCommit()
		return
	}
	if args.PrevLogIndex+1 != rf.nextIndex[server] {
		return
	}
	rf.dealAppendEntriesConflict(server, reply)
}

// sendReplication 根据该 follower 的 nextIndex 选择日志复制或快照传输。
// 调用方必须持有 rf.mu。
func (rf *Raft) sendReplication(server int) {
	nextIndex := rf.nextIndex[server]
	if nextIndex <= rf.lastIncludedIndex {
		args := &InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderId:          rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Snapshot:          rf.persister.ReadSnapshot(),
		}
		go rf.SendSnapshot(server, args, &InstallSnapshotReply{})
		return
	}

	args := &AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: nextIndex - 1,
		PrevLogTerm:  rf.logTermAt(nextIndex - 1),
		Entries:      rf.entriesFrom(nextIndex),
		CommitIndex:  rf.commitIndex,
	}
	go rf.SendAppendEntries(server, args, &AppendEntriesReply{})
}

func (rf *Raft) dealAppendEntriesConflict(server int, reply *AppendEntriesReply) {
	nextIndex := reply.ConflictIndex
	if reply.ConflictTerm != -1 {
		//同一个日志索引，在 leader 和 follower 上 term 不同，回退到 follower 上该 term 的第一条日志索引。
		for i := rf.lastLogIndex(); i >= rf.lastIncludedIndex; i-- {
			if rf.logTermAt(i) == reply.ConflictTerm {
				nextIndex = i + 1
				break
			}
		}
	}
	nextIndex = max(1, nextIndex)
	nextIndex = min(rf.lastLogIndex()+1, nextIndex)
	rf.nextIndex[server] = nextIndex
	// 立即重试；nextIndex 落在快照内时会自动发送 InstallSnapshot。
	rf.sendReplication(server)
}

// ReceiveAppendEntries 校验前缀，追加或覆盖冲突日志，并更新 follower 提交位置。
func (rf *Raft) ReceiveAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	//#########   检验身份、任期、日志prev索引以及对应任期	##################
	if args.Term > rf.currentTerm {
		rf.becomFollower(args.Term)
	}
	if args.Term == rf.currentTerm && rf.character != Follower {
		rf.character = Follower
	}
	if args.Term < rf.currentTerm {
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}
	rf.lastHeartbeatTime = time.Now()
	if args.PrevLogIndex < rf.lastIncludedIndex {
		// prevLogIndex 落在快照中，说明 follower 日志已被 leader 覆盖，拒绝复制。
		reply.Success = false
		reply.Term = rf.currentTerm
		reply.ConflictTerm = -1
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		return
	}

	rf.electionTimeout = randomElectionTimeout()
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.Success = false
		reply.Term = rf.currentTerm
		reply.ConflictTerm = -1
		reply.ConflictIndex = rf.lastLogIndex() + 1
		return
	}
	if rf.logTermAt(args.PrevLogIndex) != args.PrevLogTerm { //索引相同，但任期不同，说明日志冲突
		reply.Success = false
		reply.Term = rf.currentTerm
		reply.ConflictTerm = rf.logTermAt(args.PrevLogIndex)
		reply.ConflictIndex = args.PrevLogIndex
		for reply.ConflictIndex > rf.lastIncludedIndex &&
			rf.logTermAt(reply.ConflictIndex-1) == reply.ConflictTerm {
			reply.ConflictIndex--
		}
		return
	}

	//########   检验通过；追加或覆盖冲突日志	##################

	logsChanged := false
	for i := 0; i < len(args.Entries); i++ {
		localIndex := args.PrevLogIndex + 1 + i
		if localIndex > rf.lastLogIndex() {
			rf.logs = append(rf.logs, args.Entries[i:]...)
			logsChanged = true
			break
		}
		if rf.logTermAt(localIndex) != args.Entries[i].Term {
			//覆盖冲突日志
			rf.replaceLogFrom(localIndex, args.Entries[i:])
			logsChanged = true
			break
		}
	}
	if logsChanged {
		rf.persist()
	}
	reply.Success = true
	reply.Term = rf.currentTerm
	rf.commitIndex = max(rf.commitIndex, min(args.CommitIndex, args.PrevLogIndex+len(args.Entries)))
}

// broadcastHeartbeat 向每个 follower 发送其 nextIndex 起的日志。
// 调用方必须持有 rf.mu。
func (rf *Raft) broadcastHeartbeat() {
	if rf.character != Leader {
		return
	}
	for node := range rf.peers {
		if node == rf.me {
			continue
		}
		rf.sendReplication(node)
	}
}
