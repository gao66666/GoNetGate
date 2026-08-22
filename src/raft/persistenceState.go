package raft

// persist 将 currentTerm、voteFor 与 logs 保存到稳定存储。
// 2C 实现时，dummy 日志也必须一并保存。
func (rf *Raft) persist() {
	// Your code here (2C).
}

// readPersist 从稳定存储恢复 Raft 状态。
// 无持久化数据时，Make 已经创建 logs[0] dummy。
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 {
		return
	}
	// Your code here (2C).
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
