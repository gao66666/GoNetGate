package shardctrler

import (
	"sort"
	"sync"
	"time"

	"6.824/labgob"
	"6.824/labrpc"
	"6.824/raft"
)

type ShardCtrler struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg

	// Raft 的角色、任期和日志由 rf 维护；这里保存调度服务自身的状态。
	configs []Config // 按配置编号索引

	// 已完成请求用于去重；waiters 记录等待对应操作被 Raft 提交的 RPC handler。
	lastSeq map[int64]int
	waiters map[RequestID][]chan applyResult
}

type Op struct {
	Type     OperationType
	ClientID int64
	SeqID    int

	Servers map[int][]string // Join
	GIDs    []int            // Leave
	Shard   int              // Move
	GID     int              // Move
	Num     int              // Query
}

// OperationType 标识一条写入调度中心 Raft 日志的操作。
type OperationType string

const (
	OpJoin  OperationType = "Join"
	OpLeave OperationType = "Leave"
	OpMove  OperationType = "Move"
	OpQuery OperationType = "Query"
)

// RequestID 唯一标识一个客户端请求。
type RequestID struct {
	ClientID int64
	SeqID    int
}

// applyResult 是状态机执行 Op 后交给等待中的 RPC handler 的结果。
type applyResult struct {
	RequestID RequestID
	Config    Config
}

func (sc *ShardCtrler) Join(args *JoinArgs, reply *JoinReply) {
	op := Op{
		Type:     OpJoin,
		ClientID: args.ClientID,
		SeqID:    args.SeqID,
		Servers:  copyGroups(args.Servers),
	}
	_, ok := sc.submit(op)
	reply.WrongLeader = !ok
	if ok {
		reply.Err = OK
	}
}

func (sc *ShardCtrler) Leave(args *LeaveArgs, reply *LeaveReply) {
	op := Op{
		Type:     OpLeave,
		ClientID: args.ClientID,
		SeqID:    args.SeqID,
		GIDs:     append([]int(nil), args.GIDs...),
	}
	_, ok := sc.submit(op)
	reply.WrongLeader = !ok
	if ok {
		reply.Err = OK
	}
}

func (sc *ShardCtrler) Move(args *MoveArgs, reply *MoveReply) {
	op := Op{
		Type:     OpMove,
		ClientID: args.ClientID,
		SeqID:    args.SeqID,
		Shard:    args.Shard,
		GID:      args.GID,
	}
	_, ok := sc.submit(op)
	reply.WrongLeader = !ok
	if ok {
		reply.Err = OK
	}
}

func (sc *ShardCtrler) Query(args *QueryArgs, reply *QueryReply) {
	op := Op{Type: OpQuery, ClientID: args.ClientID, SeqID: args.SeqID, Num: args.Num}
	result, ok := sc.submit(op)
	reply.WrongLeader = !ok
	if ok {
		reply.Err = OK
		reply.Config = result.Config
	}
}

// submit 将操作写入 Raft，并等待其被本机状态机执行。
func (sc *ShardCtrler) submit(op Op) (applyResult, bool) {
	if _, isLeader := sc.rf.GetState(); !isLeader {
		return applyResult{}, false
	}

	id := RequestID{ClientID: op.ClientID, SeqID: op.SeqID}
	resultCh := make(chan applyResult, 1)
	sc.mu.Lock()
	sc.waiters[id] = append(sc.waiters[id], resultCh)
	sc.mu.Unlock()

	_, _, isLeader := sc.rf.Start(op)
	if !isLeader {
		sc.removeWaiter(id, resultCh)
		return applyResult{}, false
	}

	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()
	select {
	case result := <-resultCh:
		if result.RequestID != id {
			return applyResult{}, false
		}
		return result, true
	case <-timer.C:
		sc.removeWaiter(id, resultCh)
		return applyResult{}, false
	}
}

func (sc *ShardCtrler) removeWaiter(id RequestID, resultCh chan applyResult) {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	waiters := sc.waiters[id]
	for index, waiter := range waiters {
		if waiter != resultCh {
			continue
		}
		waiters = append(waiters[:index], waiters[index+1:]...)
		break
	}
	if len(waiters) == 0 {
		delete(sc.waiters, id)
	} else {
		sc.waiters[id] = waiters
	}
}

func (sc *ShardCtrler) applyLoop() {
	for message := range sc.applyCh {
		if !message.CommandValid {
			continue
		}

		op, ok := message.Command.(Op)
		if !ok {
			continue
		}
		id := RequestID{ClientID: op.ClientID, SeqID: op.SeqID}

		sc.mu.Lock()
		sc.applyOperationLocked(op)
		result := applyResult{RequestID: id}
		if op.Type == OpQuery {
			result.Config = sc.configForLocked(op.Num)
		}
		waiters := sc.waiters[id]
		delete(sc.waiters, id)
		sc.mu.Unlock()

		for _, waiter := range waiters {
			waiter <- result
		}
	}
}

func (sc *ShardCtrler) applyOperationLocked(op Op) {
	if op.Type != OpQuery {
		if lastSeq, seen := sc.lastSeq[op.ClientID]; seen && op.SeqID <= lastSeq {
			return
		}
	}

	switch op.Type {
	case OpJoin:
		next := copyConfig(sc.configs[len(sc.configs)-1])
		next.Num++
		for gid, servers := range op.Servers {
			next.Groups[gid] = append([]string(nil), servers...)
		}
		rebalance(&next)
		sc.configs = append(sc.configs, next)
	case OpLeave:
		next := copyConfig(sc.configs[len(sc.configs)-1])
		next.Num++
		for _, gid := range op.GIDs {
			delete(next.Groups, gid)
		}
		rebalance(&next)
		sc.configs = append(sc.configs, next)
	case OpMove:
		next := copyConfig(sc.configs[len(sc.configs)-1])
		next.Num++
		if op.Shard >= 0 && op.Shard < NShards {
			next.Shards[op.Shard] = op.GID
		}
		sc.configs = append(sc.configs, next)
	}

	if op.Type != OpQuery {
		sc.lastSeq[op.ClientID] = op.SeqID
	}
}

func (sc *ShardCtrler) configForLocked(num int) Config {
	if num == -1 || num >= len(sc.configs) {
		return copyConfig(sc.configs[len(sc.configs)-1])
	}
	return copyConfig(sc.configs[num])
}

func copyConfig(config Config) Config {
	return Config{
		Num:    config.Num,
		Shards: config.Shards,
		Groups: copyGroups(config.Groups),
	}
}

func copyGroups(groups map[int][]string) map[int][]string {
	copy := make(map[int][]string, len(groups))
	for gid, servers := range groups {
		copy[gid] = append([]string(nil), servers...)
	}
	return copy
}

// rebalance 在保留尽可能多的现有 shard 归属的前提下，让各组负载相差至多一个 shard。
func rebalance(config *Config) {
	if len(config.Groups) == 0 {
		config.Shards = [NShards]int{}
		return
	}

	gids := make([]int, 0, len(config.Groups))
	for gid := range config.Groups {
		gids = append(gids, gid)
	}
	sort.Ints(gids)

	target := make(map[int]int, len(gids))
	for index, gid := range gids {
		target[gid] = NShards / len(gids)
		if index < NShards%len(gids) {
			target[gid]++
		}
	}

	owned := make(map[int][]int, len(gids))
	for shard, gid := range config.Shards {
		if _, exists := config.Groups[gid]; exists {
			owned[gid] = append(owned[gid], shard)
		}
	}

	free := make([]int, 0, NShards)
	for shard, gid := range config.Shards {
		if _, exists := config.Groups[gid]; !exists {
			free = append(free, shard)
		}
	}
	for _, gid := range gids {
		for len(owned[gid]) > target[gid] {
			last := len(owned[gid]) - 1
			free = append(free, owned[gid][last])
			owned[gid] = owned[gid][:last]
		}
	}
	sort.Ints(free)

	position := 0
	for _, gid := range gids {
		for len(owned[gid]) < target[gid] {
			shard := free[position]
			position++
			config.Shards[shard] = gid
			owned[gid] = append(owned[gid], shard)
		}
	}
}

// the tester calls Kill() when a ShardCtrler instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
func (sc *ShardCtrler) Kill() {
	sc.rf.Kill()
	// Your code here, if desired.
}

// needed by shardkv tester
func (sc *ShardCtrler) Raft() *raft.Raft {
	return sc.rf
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant shardctrler service.
// me is the index of the current server in servers[].
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister) *ShardCtrler {
	sc := new(ShardCtrler)
	sc.me = me

	sc.configs = make([]Config, 1)
	sc.configs[0].Groups = map[int][]string{}
	sc.lastSeq = make(map[int64]int)
	sc.waiters = make(map[RequestID][]chan applyResult)

	labgob.Register(Op{})
	sc.applyCh = make(chan raft.ApplyMsg)
	//servers 是一组raft节点的客户端端点，me 是当前节点的索引，persister 是用于持久化状态的对象。StartServer 函数创建一个新的 ShardCtrler 实例，并初始化其状态，包括配置列表、已完成请求的映射和等待通道。然后，它注册 Op 类型以便在 Raft 日志中使用，并创建一个应用消息通道。最后，它启动 Raft 实例并返回 ShardCtrler 实例。
	sc.rf = raft.Make(servers, me, persister, sc.applyCh)
	go sc.applyLoop()

	// Your code here.

	return sc
}
