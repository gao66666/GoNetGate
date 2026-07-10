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
	"sync"
	"sync/atomic"
	"time"

	//	"6.824/labgob"
	"6.824/labrpc"
)


//
// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 2D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
//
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

//
// A Go object implementing a single Raft peer.
// raft 节点
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers-当前节点通往集群中所有节点的 RPC 客户端端点。
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()  /标记当前 Raft 实例是否已经被测试程序关闭。

	character Character // 节点角色
	currentTerm int // 当前任期号
	voteFor []int // 当前任期内收到的投票人的ID  (被谁投票了)
	allowVote bool // 当前任期内是否允许投票,当没收到leader心跳时为true，收到到投票请求，且成功投票后为false


	lastHeartbeatTime time.Time // 上一次收到心跳包的时间戳
	electionTimeout   time.Duration

	// Your data here (2A, 2B, 2C).
	// Look at the paper's Figure 2 for a description of what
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
	term=rf.currentTerm
	if rf.character == Leader {
		isleader = true
	}else {
		isleader = false
	}

	return term, isleader
}

//
// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
//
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


//
// restore previously persisted state.
//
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


//
// A service wants to switch to snapshot.  Only do so if Raft hasn't
// have more recent info since it communicate the snapshot on applyCh.
//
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


//
// example RequestVote RPC arguments structure.
// field names must start with capital letters!
//
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	CurrentTerm    int // 候选人的任期号
	CandidateIndex int // 候选人的 ID

}

//
// example RequestVote RPC reply structure.
// field names must start with capital letters!
//
type RequestVoteReply struct {
	// Your data here (2A).
	ReplyIndex  int  //投票人的节点ID]
	ReplyTerm   int  //投票人的任期号
	VoteIndex   int  // 被投票的节点ID
	VoteTerm    int  // 被投票的节点请求投票的任期号
	VoteSuccess bool // 是否愿意给它投票
}


func (rf *Raft)refuseVote(args *RequestVoteArgs, reply *RequestVoteReply) {
		reply.VoteSuccess = false
		reply.VoteIndex = args.CandidateIndex
		reply.VoteTerm = args.CurrentTerm
		reply.ReplyIndex = rf.me
		reply.ReplyTerm = rf.currentTerm
}




func (rf *Raft)acceptVote(args *RequestVoteArgs, reply *RequestVoteReply) {


		reply.VoteSuccess = true
		reply.VoteIndex = args.CandidateIndex
		reply.VoteTerm = args.CurrentTerm
		reply.ReplyIndex = rf.me
		reply.ReplyTerm = rf.currentTerm
		rf.allowVote = false //标记当前任期内已经投过票
}

func (rf *Raft)becomFollower(newTerm int) {
		rf.currentTerm = newTerm
		rf.character = Follower
		rf.voteFor = []int{}
		rf.allowVote = true
}

// example RequestVote RPC handler.
//别人发来请求，希望给它投票
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	/****** 别人请求给它投一票   *********/
	candidateTerm := args.CurrentTerm
	candidateIndex := args.CandidateIndex

	rf.mu.Lock()
	defer rf.mu.Unlock()


	/****** 尝试给别人投票   *********/
	if candidateTerm < rf.currentTerm { //如果请求投票的任期号小于自己的任期号，拒绝投票
		rf.refuseVote(args, reply)
		return
	}else if candidateTerm > rf.currentTerm { //如果请求投票的任期号大于自己的任期号，更新自己的任期号，并且重置投票状态，等下一个请求到来时重新投票
		rf.becomFollower(candidateTerm)
	}
	//检查是否已经投过票
	if !rf.allowVote { //如果已经投过票，拒绝投票
		rf.refuseVote(args, reply)
		return
	}
	/****** 先查验自己的身份   *********/
	if rf.character == Leader { //如果自己是leader，直接拒绝投票
		rf.refuseVote(args, reply)
		return
	}
	//给它投票
	rf.acceptVote(args, reply)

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


//请求别人给自己投票
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {


	/****** 先核验身份，只有candidate才能让别人给自己投票   *********/ 
	if	 rf.character != Candidate {
		return false
	}

	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	rf.mu.Lock()
	defer rf.mu.unlock()
	if reply.VoteSuccess && rf.character==Candidate && rf.currnentTerm==reply.VoteTerm { //如果别人同意给自己投票，并且自己还是candidate，并且任期号没有变化{

			rf.voteFor = append(rf.voteFor, reply.ReplyIndex)
			if rf.character == Candidate && len(rf.voteFor) > len(rf.peers)/2 { //如果自己是candidate，并且收到了超过半数的投票，变为leader
				rf.character = Leader
				rf.allowVote = false //变为leader后，不能再投票了
				rf.lastHeartbeatTime = time.Now() //更新上一次收到心跳包的时间戳
				//立即发送心跳
				rf.broadcastHeartbeat()
			}
		}else {
			if reply.ReplyTerm > rf.currentTerm { //如果别人拒绝投票，并且任期号大于自己的任期号，说明自己已经落后了，变为follower
				rf.becomFollower(reply.ReplyTerm)
			}
		}
	


	return ok
}


//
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
//
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (2B).


	return index, term, isLeader
}



type AppendEntriesArgs struct {
	Term int // leader的任期号
	LeaderId int // leader的ID
}
type AppendEntriesReply struct {
	Term int // 当前任期号，用于leader去更新自己的任期号
	Success bool // 是否成功
}



//RPC调用时间不确定，不使用锁
func (rf *Raft) SendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.peers[server].Call("Raft.AppendEntries", args, reply)
	if reply.Success == false && reply.Term > rf.currentTerm { //如果别人拒绝了，并且任期号大于自己的任期号，说明自己已经落后了，变为follower
		rf.becomFollower(reply.Term)
	}

}

//发送心跳包给所有节点
func (rf *Raft)broadcastHeartbeat() {
	/********** 检验身份 ***********/
	if rf.character !=Leader{
		return
	}
	//向所有节点发送心跳
	for node:=range(rf.peers){
		if node == rf.me {
			continue
		}
		args := &AppendEntriesArgs{
			Term: rf.currentTerm,
			LeaderId: rf.me,
		}
		reply := &AppendEntriesReply{}
		go rf.SendAppendEntries(node, args, reply)

	}
}

//接收到别人的心跳包
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	/********** 检验别人的任期号 **************/
	if args.Term < rf.currentTerm {
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}else if args.Term > rf.currentTerm {
		rf.becomFollower(args.Term)
	}
	/********** 接受别人的心跳包 **************/
	rf.allowVote = true //收到心跳包，允许投票
	rf.allowVoteMe = true //收到心跳包，允许投票给自己
	reply.Success = true
	reply.Term = rf.currentTerm
	rf.lastHeartbeatTime = time.Now() //更新上一次收到心跳包的时间戳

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
			}else {
				if time.Since(rf.lastElectionReset) >= rf.electionTimeout{ //如果超过1.5秒没有收到心跳包，开始选举
					rf.character = Candidate
					rf.currentTerm++
					rf.allowVote = true
					rf.voteFor = []int{}
					rf.voteFor = append(rf.voteFor, rf.me) //给自己投票
					candidateTerm := rf.currentTerm
					for node:=range(rf.peers){
						if node == rf.me {
							continue
						}
						args := &RequestVoteArgs{
							CurrentTerm: candidateTerm,
							CandidateIndex: rf.me,
						}
						reply := &RequestVoteReply{}
						go rf.sendRequestVote(node, args, reply)
					}
				}else{
					rf.lastHeartbeatTime = time.Now() //更新上一次收到心跳包的时间戳
					rf.electionTimeout = randomElectionTimeout() //随机化选举超时时间
				}
			}
			rf.mu.Unlock()
		}

		// Your code here to check if a leader election should
		// be started and to randomize sleeping time using
		// time.Sleep().

	
}












//
// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
//
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}


//
// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
//
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.lastHeartbeatTime = time.Now()
	rf.electionTimeout = randomElectionTimeout()

	// Your initialization code here (2A, 2B, 2C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()


	return rf
}
