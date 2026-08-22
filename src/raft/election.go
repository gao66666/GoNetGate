package raft

import (
	"math/rand"
	"time"
)

type RequestVoteArgs struct {
	CurrentTerm    int
	CandidateIndex int
	LastLogIndex   int
	LastLogTerm    int
}

type RequestVoteReply struct {
	ReplyIndex  int
	ReplyTerm   int
	VoteIndex   int
	VoteTerm    int
	VoteSuccess bool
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
	rf.voteFor = args.CandidateIndex
	rf.persist()
	rf.lastHeartbeatTime = time.Now()
	rf.electionTimeout = randomElectionTimeout()
}

// becomFollower 在发现更高任期时重置本任期投票状态。
func (rf *Raft) becomFollower(newTerm int) {
	if newTerm > rf.currentTerm {
		rf.currentTerm = newTerm
		rf.voteFor = -1
		rf.persist()
	}
	rf.character = Follower
	rf.votesGranted = nil
}

// isStateUnchanged 用于丢弃过期 RPC 回复；调用方必须持有 rf.mu。
func (rf *Raft) isStateUnchanged(expectedRole Character, expectedTerm int) bool {
	return rf.character == expectedRole && rf.currentTerm == expectedTerm
}

// becomeLeader 初始化每个 follower 的复制进度并立即发送心跳。
func (rf *Raft) becomeLeader() {
	rf.character = Leader
	for node := range rf.peers {
		if node == rf.me {
			continue
		}
		rf.nextIndex[node] = rf.lastLogIndex() + 1
		rf.matchIndex[node] = 0
	}
	rf.lastHeartbeatTime = time.Now()
	rf.broadcastHeartbeat()
}

// RequestVote 向一个 成员 请求选票，并处理返回结果。
func (rf *Raft) RequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	if !rf.peers[server].Call("Raft.ReplyRequestVote", args, reply) {
		return false
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.ReplyTerm > rf.currentTerm {
		rf.becomFollower(reply.ReplyTerm)
		return false
	}
	if reply.VoteSuccess && rf.isStateUnchanged(Candidate, args.CurrentTerm) {
		if !rf.votesGranted[reply.ReplyIndex] {
			rf.votesGranted[reply.ReplyIndex] = true
		}
		if len(rf.votesGranted) > len(rf.peers)/2 {
			rf.becomeLeader()
		}
	}
	return true
}

// raft 节点成员 按任期、日志新旧程度和本任期投票记录决定是否投票。
func (rf *Raft) ReplyRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.CurrentTerm < rf.currentTerm {
		rf.refuseVote(args, reply)
		return
	}
	if args.CurrentTerm > rf.currentTerm {
		rf.becomFollower(args.CurrentTerm)
	}
	myLastTerm := rf.lastLogTerm()
	if args.LastLogTerm < myLastTerm ||
		(args.LastLogTerm == myLastTerm && args.LastLogIndex < rf.lastLogIndex()) {
		rf.refuseVote(args, reply)
		return
	}
	if rf.voteFor != -1 && rf.voteFor != args.CandidateIndex {
		rf.refuseVote(args, reply)
		return
	}
	rf.acceptVote(args, reply)
}

func randomElectionTimeout() time.Duration {
	return time.Duration(400+rand.Intn(300)) * time.Millisecond
}

// leader ticker 定期发送心跳，或在选举超时后发起新一轮竞选。
func (rf *Raft) ticker() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		if rf.killed() {
			return
		}
		rf.mu.Lock()
		if rf.character == Leader {
			rf.broadcastHeartbeat()
		} else if time.Since(rf.lastHeartbeatTime) >= rf.electionTimeout {
				rf.character = Candidate
				rf.currentTerm++
				rf.voteFor = rf.me
				rf.persist()
				rf.votesGranted = map[int]bool{rf.me: true}
			if len(rf.votesGranted) > len(rf.peers)/2 {
				rf.becomeLeader()
				return
			}
			candidateTerm := rf.currentTerm
			rf.lastHeartbeatTime = time.Now()
			rf.electionTimeout = randomElectionTimeout()
			for node := range rf.peers {
				if node == rf.me {
					continue
				}
				args := &RequestVoteArgs{
					CurrentTerm:    candidateTerm,
					CandidateIndex: rf.me,
					LastLogIndex:   rf.lastLogIndex(),
					LastLogTerm:    rf.lastLogTerm(),
				}
				go rf.RequestVote(node, args, &RequestVoteReply{})
			}
		}
		rf.mu.Unlock()
	}
}
