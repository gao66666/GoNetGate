package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	//	"bytes"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	//	"6.824/labgob"
	"6.824/labrpc"
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 2D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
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

// A Go object implementing a single Raft peer.
// raft 节点

type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers-当前节点通往集群中所有节点的 RPC 客户端端点。
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()  /标记当前 Raft 实例是否已经被测试程序关闭。

	character   Character // 节点角色
	currentTerm int       // 当前任期号
	voteFor     []int     // 当前任期内收到的投票人的ID  (被谁投票了)
	allowVote   bool      // 当前任期内是否允许给别人（也包括自己）投票

	logs              []LogEntry // 日志条目
	lastHeartbeatTime time.Time  // 上一次收到心跳包的时间戳
	electionTimeout   time.Duration
	matchIndex        []int // 对于每一个服务器，已经复制到该节点的日志的最高索引值
	nextIndex         []int // 对于每一个服务器，下一个需要发送给该节点的那的日志条目的索引值

	commitIndex int // 已知被提交的最高日志条目的索引值

	apply chan ApplyMsg // 每次有新的日志条目被提交时，Raft 节点应该通过 applyCh 向服务（或测试程序）发送 ApplyMsg 消息。
	// Your data here (2A, 2B, 2C).
	// Look at the paper's Figure 2 for a description of what

	lastAppliedIndex int // 已经被应用到状态机的最高日志条目的索引值
	// state a Raft server must maintain.

}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	var term int
	var isleader bool
	// Your code here (2A).
	term = rf.currentTerm
	if rf.character == Leader {
		isleader = true
	} else {
		isleader = false
	}

	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
func (rf *Raft) persist() {
	// Your code here (2C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// data := w.Bytes()
	// rf.persister.SaveRaftState(data)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (2C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// A service wants to switch to snapshot.  Only do so if Raft hasn't
// have more recent info since it communicate the snapshot on applyCh.
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {

	// Your code here (2D).

	return true
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (2D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	CurrentTerm    int // 候选人的任期号
	CandidateIndex int // 候选人的 ID
	//2B
	LastLogIndex int //候选人最后的日志条目的索引值
	LastLogTerm  int //候选人最后的日志条目的任期号

}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (2A).
	ReplyIndex  int  //投票人的节点ID]
	ReplyTerm   int  //投票人的任期号
	VoteIndex   int  // 被投票的节点ID
	VoteTerm    int  // 被投票的节点请求投票的任期号
	VoteSuccess bool // 是否愿意给它投票
}

func (rf *Raft) refuseVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	reply.VoteSuccess = false
	reply.VoteIndex = args.CandidateIndex
	reply.VoteTerm = args.CurrentTerm
	reply.ReplyIndex = rf.me
	reply.ReplyTerm = rf.currentTerm
}

func (rf *Raft) acceptVote(args *RequestVoteArgs, reply *RequestVoteReply) {

	reply.VoteSuccess = true
	reply.VoteIndex = args.CandidateIndex
	reply.VoteTerm = args.CurrentTerm
	reply.ReplyIndex = rf.me
	reply.ReplyTerm = rf.currentTerm
	rf.allowVote = false //标记当前任期内已经投过票
	rf.lastHeartbeatTime = time.Now()
	rf.electionTimeout = randomElectionTimeout()
}

func (rf *Raft) becomFollower(newTerm int) {
	rf.currentTerm = newTerm
	rf.character = Follower
	rf.voteFor = []int{}
	rf.allowVote = true
}

//
// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
//

// isStateUnchanged 检查发请求时的角色和任期到现在有没有变化。
// 在 RPC 回复回来后调用，如果角色变了或任期变了，说明是过期回复，应该丢弃。
// 调用方必须已经持有 rf.mu 锁。
func (rf *Raft) isStateUnchanged(expectedRole Character, expectedTerm int) bool {
	return rf.character == expectedRole && rf.currentTerm == expectedTerm
}

func (rf *Raft) becomeLeader() {
	rf.character = Leader
	rf.allowVote = false              //变为leader后，不能再投票了
	
	//重设下一个需要发送给该节点的那的日志条目的索引值
	for node := range rf.peers {
		if node == rf.me {
			continue
		}
		rf.nextIndex[node] = len(rf.logs) + 1
		rf.matchIndex[node] = 0
	}
	rf.lastHeartbeatTime = time.Now() //更新上一次收到心跳包的时间戳
	//立即发送心跳
	rf.broadcastHeartbeat()
}

// 请求别人给自己投票
func (rf *Raft) RequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {

	ok := rf.peers[server].Call("Raft.ReplyRequestVote", args, reply)
	if !ok {
		return false
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.ReplyTerm > rf.currentTerm { //发现更高任期，并且任期号大于自己的任期号，说明自己已经落后了，变为follower
		rf.becomFollower(reply.ReplyTerm)
		return false
	}
	// 检查有没有过期：角色还是 Candidate、任期没变
	if reply.VoteSuccess && rf.isStateUnchanged(Candidate, args.CurrentTerm) {
		rf.voteFor = append(rf.voteFor, reply.ReplyIndex)
		if len(rf.voteFor) > len(rf.peers)/2 { //如果自己是candidate，并且收到了超过半数的投票，变为leader
			rf.becomeLeader()
		}
	}

	return ok
}

// example RequestVote RPC handler.“
// 别人发来请求，希望给它投票
func (rf *Raft) ReplyRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	/****** 别人请求给它投一票   *********/
	rf.mu.Lock()
	defer rf.mu.Unlock()

	candidateTerm := args.CurrentTerm

	/****** 尝试给别人投票   *********/
	if candidateTerm < rf.currentTerm { //如果请求投票的任期号小于自己的任期号，拒绝投票
		rf.refuseVote(args, reply)
		return
	} else if candidateTerm > rf.currentTerm { //如果请求投票的任期号大于自己的任期号，更新自己的任期号，并且重置投票状态
		rf.becomFollower(candidateTerm)
	}
	/****** 查验自己的身份   *********/
	if rf.character == Leader { //如果自己是leader，直接拒绝投票
		rf.refuseVote(args, reply)
		return
	}

	//比最后一条的 Term → 谁的 Term 大谁更新
	//Term 相同 → 比谁的日志更长
	myLastTerm := 0
	if len(rf.logs) > 0 {
		myLastTerm = rf.logs[len(rf.logs)-1].Term
	}
	if args.LastLogTerm < myLastTerm || (args.LastLogTerm == myLastTerm && args.LastLogIndex < len(rf.logs)) {
		//任期更小，或者任期相同，日志更短就拒绝投票
		rf.refuseVote(args, reply)
		return
	}

	//检查是否已经投过票
	if !rf.allowVote { //如果已经投过票，拒绝投票
		rf.refuseVote(args, reply)
		return
	} else {
		//给它投票
		rf.acceptVote(args, reply)
	}

}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.

type LogEntry struct {
	Command interface{} //命令
	Term    int         //任期号
}

type AppendEntriesArgs struct {
	Term         int        // leader的任期号
	LeaderId     int        // leader的ID
	Entries      []LogEntry //日志条目（被当做心跳包使用时，这个为空；一次性发送多个日志条目时，这里有值）
	PrevLogTerm  int        //紧邻新日志条目之前的那个日志条目的任期号
	PrevLogIndex int        //紧邻新日志条目之前的那个日志条目的索引值
	CommitIndex  int        // leader 已知被提交的最高日志条目的索引值
}
type AppendEntriesReply struct {
	Term          int  // 当前任期号，用于leader去更新自己的任期号
	Success       bool // 是否成功
	ConflictTerm  int  // PrevLogIndex 存在但任期不匹配时，Follower 在该位置的任期
	ConflictIndex int  // 冲突任期首次出现的位置；日志过短时为 Follower 的下一条日志索引
}

func (rf *Raft) checkCommit() {
	// 把每个节点的 matchIndex 排序，取中位数
	match := make([]int, len(rf.matchIndex))
	copy(match, rf.matchIndex)
	match[rf.me] = len(rf.logs) // leader 自己当然有全部日志
	sort.Ints(match)

	// 中位数 = 至少半数节点都有的日志索引
	majorityIndex := match[len(match)/2]

	// 只能提交当前任期的日志（Raft 安全性要求）
	if majorityIndex > rf.commitIndex && rf.logs[majorityIndex-1].Term == rf.currentTerm {
		rf.commitIndex = majorityIndex
	}

}
func (rf *Raft) applyLogs() {
	for !rf.killed() {
		rf.mu.Lock()

		if rf.lastAppliedIndex >= rf.commitIndex {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}

		next := rf.lastAppliedIndex + 1
		// 在锁内根据 next 构造 ApplyMsg
		
		applyMsg := ApplyMsg{
			CommandValid: true,
			Command:      rf.logs[next-1].Command,
			CommandIndex: next,
		}
		rf.mu.Unlock()
		rf.apply <- applyMsg

		rf.mu.Lock()
		rf.lastAppliedIndex = next
		rf.mu.Unlock()
	}

}


func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// Your code here (2B).
	index := len(rf.logs)+1
	term := rf.currentTerm
	isLeader := true
	if rf.character != Leader {
		isLeader = false
		return index, term, isLeader
	}

	logEntry := LogEntry{
		Command: command,
		Term:    term,
	}
	rf.logs = append(rf.logs, logEntry)
	/************* 开始分发日志 *******************/


	commitIndex := rf.commitIndex
	for node := range rf.peers {
		if node == rf.me {
			continue
		}
		nextIndex := rf.nextIndex[node] //下一个需要发送给该节点的日志条目的索引值
		logEntrys := append([]LogEntry(nil), rf.logs[nextIndex-1:]...)
		prevLogTerm := 0
		if nextIndex > 1 {
			prevLogTerm = rf.logs[nextIndex-2].Term //紧邻新日志条目之前的那个日志条目的任期号
		}

		args := &AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderId:     rf.me,
			Entries:      logEntrys,
			PrevLogIndex: nextIndex - 1,             //紧邻新日志条目之前的那个日志条目的索引值
			PrevLogTerm:  prevLogTerm, //紧邻新日志条目之前的那个日志条目的任期号
			CommitIndex:  commitIndex,           // leader 已知被提交的最高日志条目的索引值
		}
		reply := &AppendEntriesReply{}
		go rf.SendAppendEntries(node, args, reply)
	}
	//如果收到多个节点的回复，说明日志已经被大多数节点接收，提交日志。
	//这部分由中位数自行判定，封装在SendAppendEntries函数中，调用checkCommit()函数即可。

	// Your code here (2B).

	return index, term, isLeader
}

// RPC调用时间不确定，锁的使用范围要考虑
func (rf *Raft) SendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) {

	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	if !ok {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm { //如果别人拒绝了，并且任期号大于自己的任期号，说明自己已经落后了，变为follower
		rf.becomFollower(reply.Term)
		return
	}
	if rf.isStateUnchanged(Leader, args.Term) == false { //如果自己不是leader了，或任期不对
		return
	}

	if reply.Success {
		// 这个 follower 确认收到了 → 更新 matchIndex
		if args.PrevLogIndex+len(args.Entries) > rf.matchIndex[server] {
			rf.matchIndex[server] = args.PrevLogIndex + len(args.Entries)
		}
		rf.nextIndex[server] = rf.matchIndex[server] + 1
		// 每次更新完就检查是否能提交
		rf.checkCommit()
	} else {
		// 只有回复仍对应当前 nextIndex 时才回退，忽略过期失败回复。
		if args.PrevLogIndex+1 == rf.nextIndex[server] && rf.nextIndex[server] > 1 {
			nextIndex := reply.ConflictIndex

			// 如果 Leader 也有冲突任期，直接跳到该任期最后一条日志的后一位。
			if reply.ConflictTerm != -1 {
				for i := len(rf.logs) - 1; i >= 0; i-- {
					if rf.logs[i].Term == reply.ConflictTerm {
						nextIndex = i + 2 // i 是 0-based；下一条 Raft 索引需要再加 1。
						break
					}
				}
			}

			if nextIndex < 1 {
				nextIndex = 1
			}
			if nextIndex > len(rf.logs)+1 {
				nextIndex = len(rf.logs) + 1
			}
			rf.nextIndex[server] = nextIndex
		}
	}


}

// 接收到别人的心跳包
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	/********** 身份与任期核验 **************/

	if args.Term > rf.currentTerm {
		rf.becomFollower(args.Term)
	}
	if args.Term == rf.currentTerm && rf.character != Follower { //如果自己是候选人，并且任期号相同，说明自己落后了，变为follower
		rf.character = Follower //变换角色，但是不重置投票状态，否则可能在一个任期内会重复投票
	}

	if args.Term < rf.currentTerm {
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}
	rf.lastHeartbeatTime = time.Now()
	rf.electionTimeout = randomElectionTimeout() //随机化选举超时时间
	/********** 日志检测与追加 **********/
	// 检查 PrevLogIndex 处的任期是否匹配
	if args.PrevLogIndex > len(rf.logs) { // 即使是空心跳也要检测前置日志。
		reply.Success = false
		reply.Term = rf.currentTerm
		reply.ConflictTerm = -1
		reply.ConflictIndex = len(rf.logs) + 1
		return
	}

	if args.PrevLogIndex > 0 && rf.logs[args.PrevLogIndex-1].Term != args.PrevLogTerm {
		reply.Success = false
		reply.Term = rf.currentTerm
		reply.ConflictTerm = rf.logs[args.PrevLogIndex-1].Term
		reply.ConflictIndex = args.PrevLogIndex

		// 找到该冲突任期在 Follower 日志中第一次出现的 Raft 索引。
		for reply.ConflictIndex > 1 &&
			rf.logs[reply.ConflictIndex-2].Term == reply.ConflictTerm {
			reply.ConflictIndex--
		}
		return
	}

	for i := 0; i < len(args.Entries); i++ {
		localPos := args.PrevLogIndex + i

		if localPos >= len(rf.logs) {
			rf.logs = append(rf.logs, args.Entries[i:]...)
			break
		}

		if rf.logs[localPos].Term != args.Entries[i].Term {
			rf.logs = append(rf.logs[:localPos], args.Entries[i:]...)
			break
		}
	}
	/********** 接受别人的心跳包 **************/
	reply.Success = true
	reply.Term = rf.currentTerm
	rf.commitIndex = max(rf.commitIndex, min(args.CommitIndex, args.PrevLogIndex+len(args.Entries))) //更新已知被提交的最高日志条目的索引值
	//这里用min是因为，这个args.commitIndex是Leader的commitIndex，可能比自己已经提交的commitIndex还要大，不能直接用max，否则会导致自己提交了还没应用的日志条目。

}

// 发送心跳包给所有节点
func (rf *Raft) broadcastHeartbeat() {
	/********** 检验身份 ***********/
	if rf.character != Leader {
		return
	}


	//向所有节点发送心跳
	for node := range rf.peers {
		if node == rf.me {
			continue
		}
		prevLogTerm := 0
		nextIndex := rf.nextIndex[node]
		prevLogIndex := nextIndex - 1
		if prevLogIndex > 0 {
			prevLogTerm = rf.logs[prevLogIndex-1].Term
		}
		entries := append([]LogEntry(nil), rf.logs[nextIndex-1:]...)
		args := &AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderId:     rf.me,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			//普通心跳包，直接用当前任期号作为紧邻新日志条目之前的那个日志条目的任期号
			Entries:     entries,
			CommitIndex: rf.commitIndex,
		}
		reply := &AppendEntriesReply{}
		go rf.SendAppendEntries(node, args, reply)

	}
}

func randomElectionTimeout() time.Duration {
	return time.Duration(400+rand.Intn(300)) * time.Millisecond
}

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {

		if rf.killed() {
			return
		}

		rf.mu.Lock()
		// Your code here to check if a leader election should
		// be started and to randomize sleeping time using
		// time.Sleep().

		if rf.character == Leader {
			rf.broadcastHeartbeat()
		} else {
			if time.Since(rf.lastHeartbeatTime) >= rf.electionTimeout { //如果超过1.5秒没有收到心跳包，开始选举
				rf.character = Candidate
				rf.currentTerm++
				rf.allowVote = true
				rf.voteFor = []int{}
				rf.voteFor = append(rf.voteFor, rf.me) //给自己投票
				rf.allowVote = false                   //投过票了，不能再投给别人
				candidateTerm := rf.currentTerm
				rf.lastHeartbeatTime = time.Now()
				rf.electionTimeout = randomElectionTimeout()
				for node := range rf.peers {
					if node == rf.me {
						continue
					}
					LastLogIndex := len(rf.logs)
					LastLogTerm := 0
					if LastLogIndex > 0 {
						LastLogTerm = rf.logs[LastLogIndex-1].Term
					}
					args := &RequestVoteArgs{
						CurrentTerm:    candidateTerm,
						CandidateIndex: rf.me,
						LastLogIndex:   LastLogIndex,
						LastLogTerm:    LastLogTerm,
					}
					reply := &RequestVoteReply{}
					go rf.RequestVote(node, args, reply)
				}
			}
		}
		rf.mu.Unlock()
	}

	// Your code here to check if a leader election should
	// be started and to randomize sleeping time using
	// time.Sleep().

}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.lastHeartbeatTime = time.Now()
	rf.electionTimeout = randomElectionTimeout()
	rf.apply = applyCh
	//rf.nextIndex初始化时应该是1
	for range rf.peers {
		rf.nextIndex = append(rf.nextIndex, 1)
		rf.matchIndex = append(rf.matchIndex, 0)
	}

	// Your initialization code here (2A, 2B, 2C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.applyLogs() //启动日志应用协程

	return rf
}
