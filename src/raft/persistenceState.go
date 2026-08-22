package raft

import (
	"bytes"

	"6.824/labgob"
)

// persist 将 currentTerm、voteFor 与 logs 保存到稳定存储。
// 2C 实现时，dummy 日志也必须一并保存。
func (rf *Raft) persist() {
	var buffer bytes.Buffer
	encoder := labgob.NewEncoder(&buffer)

	// 编码顺序必须与 readPersist 的解码顺序完全一致。
	if encoder.Encode(rf.currentTerm) != nil ||
		encoder.Encode(rf.voteFor) != nil ||
		encoder.Encode(rf.logs) != nil {
		return
	}

	rf.persister.SaveRaftState(buffer.Bytes())
}

// readPersist 从稳定存储恢复 Raft 状态。
// 无持久化数据时，Make 已经创建 logs[0] dummy。
func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}

	decoder := labgob.NewDecoder(bytes.NewBuffer(data))
	var currentTerm int
	var voteFor int
	var logs []LogEntry
	if decoder.Decode(&currentTerm) != nil ||
		decoder.Decode(&voteFor) != nil ||
		decoder.Decode(&logs) != nil {
		return
	}

	rf.currentTerm = currentTerm
	rf.voteFor = voteFor
	rf.logs = logs
}

// CondInstallSnapshot 在 2D 中安装来自 Raft 的快照。
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {
	// Your code here (2D).
	return true
}

// Snapshot 在 2D 中裁剪已包含在快照内的日志。
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (2D).
}
