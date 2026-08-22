package raft

import (
	"sync"
	"sync/atomic"
	"time"

	"6.824/labrpc"
)

// ApplyMsg 是 Raft 向状态机提交日志或快照的消息。
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type Character int

const (
	Follower Character = iota
	Leader
	Candidate
)

// Raft 保存节点状态；选举、复制、日志和持久化逻辑分别位于同包其他文件。
type Raft struct {
	mu        sync.Mutex
	peers     []*labrpc.ClientEnd
	persister *Persister
	me        int
	dead      int32

	character    Character
	currentTerm  int
	voteFor      int
	votesGranted map[int]bool

	// logs[0] 是 dummy。2B 中 Raft 逻辑索引与切片下标一致，真实日志从 index 1 开始。
	logs              []LogEntry
	lastHeartbeatTime time.Time
	electionTimeout   time.Duration
	matchIndex        []int
	nextIndex         []int

	commitIndex      int
	apply            chan ApplyMsg
	lastAppliedIndex int
}

// GetState 返回当前任期及当前节点是否自认为 leader。
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.character == Leader
}

// Start 将命令加入 leader 日志，并开始向 follower 复制。
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	index := rf.lastLogIndex() + 1
	term := rf.currentTerm
	if rf.character != Leader {
		return index, term, false
	}

	rf.logs = append(rf.logs, LogEntry{Command: command, Term: term})
	rf.persist()
	rf.checkCommit() // 避免单节点不会提交，立即尝试提交 leader 自己的日志。
	commitIndex := rf.commitIndex
	for node := range rf.peers {
		if node == rf.me {
			continue
		}
		nextIndex := rf.nextIndex[node]
		args := &AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderId:     rf.me,
			Entries:      rf.entriesFrom(nextIndex),
			PrevLogIndex: nextIndex - 1,
			PrevLogTerm:  rf.logTermAt(nextIndex - 1),
			CommitIndex:  commitIndex,
		}
		go rf.SendAppendEntries(node, args, &AppendEntriesReply{})
	}

	return index, term, true
}

// Kill 标记节点停止；长运行协程通过 killed 退出。
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
}

func (rf *Raft) killed() bool {
	return atomic.LoadInt32(&rf.dead) == 1
}

// Make 创建 Raft 节点并启动选举、日志应用协程。
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	// dummy 使 index 0 表示空前缀，首条真实日志固定为 index 1。
	rf.logs = []LogEntry{{Term: 0}}
	rf.persister = persister
	rf.me = me
	rf.lastHeartbeatTime = time.Now()
	rf.electionTimeout = randomElectionTimeout()
	rf.apply = applyCh
	for range rf.peers {
		rf.nextIndex = append(rf.nextIndex, 1)
		rf.matchIndex = append(rf.matchIndex, 0)
	}
	rf.voteFor = -1

	rf.readPersist(persister.ReadRaftState())

	go rf.ticker()
	go rf.applyLogs()
	return rf
}
