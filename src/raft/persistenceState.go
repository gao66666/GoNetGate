package raft

import (
	"bytes"

	"6.824/labgob"
)

// persist 保存全部 Raft 持久状态。
func (rf *Raft) persist() {
	rf.persister.SaveRaftState(rf.encodePersistentState())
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
	var lastIncludedIndex int
	var lastIncludedTerm int
	var logs []LogEntry
	if decoder.Decode(&currentTerm) != nil ||
		decoder.Decode(&voteFor) != nil ||
		decoder.Decode(&lastIncludedIndex) != nil ||
		decoder.Decode(&lastIncludedTerm) != nil ||
		decoder.Decode(&logs) != nil {
		return
	}

	rf.currentTerm = currentTerm
	rf.voteFor = voteFor
	rf.lastIncludedIndex = lastIncludedIndex
	rf.lastIncludedTerm = lastIncludedTerm
	rf.logs = logs
}

// CondInstallSnapshot 在 2D 中安装来自 Raft 的快照。
// 确保是安装的最新快照，且快照对应的日志已被应用到状态机。
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// ReceiveInstallSnapshot 已安装并持久化 Raft 快照。
	// 仅当该 ApplyMsg 仍对应当前快照边界时，状态机才可安装它。
	return rf.lastIncludedIndex == lastIncludedIndex &&
		rf.lastIncludedTerm == lastIncludedTerm
}

func (rf *Raft) encodePersistentState() []byte {
	var buffer bytes.Buffer
	encoder := labgob.NewEncoder(&buffer)

	encoder.Encode(rf.currentTerm)
	encoder.Encode(rf.voteFor)
	encoder.Encode(rf.lastIncludedIndex)
	encoder.Encode(rf.lastIncludedTerm)
	encoder.Encode(rf.logs)

	return buffer.Bytes()
}

// Snapshot 在 2D 中裁剪已包含在快照内的日志。
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 状态机只会为已经执行的已提交日志请求快照。applyCh 的接收方
	// 可能先于 applyLogs 更新 lastAppliedIndex 运行，因此以 commitIndex
	// 作为 Raft 侧的安全上界，避免拒绝有效快照。
	if index <= rf.lastIncludedIndex || index > rf.commitIndex {
		return
	}

	oldOffset := index - rf.lastIncludedIndex
	includedTerm := rf.logTermAt(index)
	suffix := rf.logs[oldOffset+1:]

	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = includedTerm
	rf.logs = append([]LogEntry{{Term: includedTerm}}, suffix...)

	// 截断后的 Raft 状态与 snapshot 必须原子保存。
	rf.persister.SaveStateAndSnapshot(
		rf.encodePersistentState(),
		snapshot,
	)
}
