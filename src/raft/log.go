package raft

// LogEntry 是一条复制到 Raft 日志的状态机命令。
type LogEntry struct {
	Command interface{}
	Term    int
}

// ************** 日志索引访问 ***************
//
// 2B：logs[0] 是 dummy，Raft 逻辑索引可直接作为切片下标。
// 2D：snapshot 裁剪日志后，索引偏移只在这些方法中处理；调用方始终传递 Raft 逻辑索引。
func (rf *Raft) lastLogIndex() int {
	return len(rf.logs) - 1 + rf.lastIncludedIndex
}

// logAt 返回指定 Raft 索引的日志条目。
func (rf *Raft) logAt(index int) LogEntry {
	return rf.logs[index-rf.lastIncludedIndex]
}

// logTermAt 返回指定 Raft 索引的任期号。
func (rf *Raft) logTermAt(index int) int {
	return rf.logAt(index).Term
}

// lastLogTerm 返回最后一条日志的任期；空日志时返回 dummy 的任期 0。
func (rf *Raft) lastLogTerm() int {
	return rf.logTermAt(rf.lastLogIndex())
}

// entriesFrom 返回从指定 Raft 索引开始的日志副本。
func (rf *Raft) entriesFrom(index int) []LogEntry {
	offset := index - rf.lastIncludedIndex
	return append([]LogEntry(nil), rf.logs[offset:]...)
}

// replaceLogFrom 保留 index 之前的日志，并从 index 开始替换。
func (rf *Raft) replaceLogFrom(index int, entries []LogEntry) {
	offset := index - rf.lastIncludedIndex
	rf.logs = append(rf.logs[:offset], entries...)
}
