package shardkv

import (
	"bytes"
	"sync"
	"sync/atomic"
	"time"

	"6.824/labgob"
	"6.824/labrpc"
	"6.824/raft"
	"6.824/shardctrler"
)

type Op struct {
	Type      OpType
	ClientID  int64
	SeqID     int
	ControlID int64
	Key       string
	Value     string
	Shard     int
	ConfigNum int
	Data      map[string]string
	LastSeq   map[int64]int

	// Config 由调度中心配置查询得到，再通过本组 Raft 统一应用。
	Config shardctrler.Config
}

type OpType string

const (
	OpGet           OpType = "Get"
	OpPut           OpType = "Put"
	OpAppend        OpType = "Append"
	OpApplyConfig   OpType = "ApplyConfig"
	OpInstallShard  OpType = "InstallShard"
	OpDeleteShard   OpType = "DeleteShard"
	OpConfirmDelete OpType = "ConfirmDelete"
	OpFinishDelete  OpType = "FinishDelete"
)

type ShardState int

const (
	ShardNotOwned ShardState = iota
	ShardPulling
	ShardServing
)

// ChangeRecord 记录当前配置中尚未完成的跨组分片变动。
// ConfigNum 让延迟到达的确认不会影响后续配置中的同一个 shard。
type ChangeRecord struct {
	ConfigNum int
	Direction ChangeDirection
	State     ChangeState
	Servers   []string
}

type ChangeDirection int

const (
	ChangeIncoming ChangeDirection = iota
	ChangeOutgoing
)

type ChangeState int

const (
	ChangePulling    ChangeState = iota // 新拥有者：尚未取得数据。
	ChangeWaitingGC                     // 新拥有者：已安装，等待旧拥有者的删除通知。
	ChangeWaitingAck                    // 旧拥有者：保留数据，等待新拥有者请求删除。
	ChangeDeleted                       // 旧拥有者：已删除，等待通知新拥有者成功。
	ChangeComplete                      // 两端确认完成，保留记录供幂等重试。
)

type requestID struct {
	clientID int64
	seqID    int
}

type applyResult struct {
	id    requestID
	err   Err
	value string
}

type ShardKV struct {
	mu           sync.Mutex
	me           int
	rf           *raft.Raft
	applyCh      chan raft.ApplyMsg
	persister    *raft.Persister
	make_end     func(string) *labrpc.ClientEnd
	gid          int
	ctrlers      []*labrpc.ClientEnd
	maxraftstate int // snapshot if log grows this big
	dead         int32

	mck            *shardctrler.Clerk
	config         shardctrler.Config
	oldConfig      shardctrler.Config
	shards         [shardctrler.NShards]map[string]string
	shardState     [shardctrler.NShards]ShardState
	changes        map[int]ChangeRecord
	lastSeq        map[int64]int
	waiters        map[requestID][]chan applyResult
	deleteWaiters  map[int64]chan bool
	confirmWaiters map[int64]chan bool
	nextControlID  int64
}

func (kv *ShardKV) Get(args *GetArgs, reply *GetReply) {
	if !kv.servesKey(args.Key) {
		reply.Err = ErrWrongGroup
		return
	}

	result, ok := kv.submit(Op{
		Type:     OpGet,
		ClientID: args.ClientID,
		SeqID:    args.SeqID,
		Key:      args.Key,
	})
	if !ok {
		reply.Err = ErrWrongLeader
		return
	}

	reply.Err = result.err
	reply.Value = result.value
}

func (kv *ShardKV) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	if !kv.servesKey(args.Key) {
		reply.Err = ErrWrongGroup
		return
	}

	id := requestID{clientID: args.ClientID, seqID: args.SeqID}
	kv.mu.Lock()
	lastSeq, seen := kv.lastSeq[args.ClientID]
	if seen && args.SeqID <= lastSeq {
		kv.mu.Unlock()
		reply.Err = OK
		return
	}
	kv.mu.Unlock()

	opType := OpPut
	if args.Op == "Append" {
		opType = OpAppend
	}
	result, ok := kv.submit(Op{
		Type:     opType,
		ClientID: id.clientID,
		SeqID:    id.seqID,
		Key:      args.Key,
		Value:    args.Value,
	})
	if !ok {
		reply.Err = ErrWrongLeader
		return
	}
	reply.Err = result.err
}

// submit 将数据操作交给本组 Raft，并等待本机状态机应用结果。
func (kv *ShardKV) submit(op Op) (applyResult, bool) {
	if _, isLeader := kv.rf.GetState(); !isLeader {
		return applyResult{}, false
	}

	id := requestID{clientID: op.ClientID, seqID: op.SeqID}
	resultCh := make(chan applyResult, 1)
	kv.mu.Lock()
	kv.waiters[id] = append(kv.waiters[id], resultCh)
	kv.mu.Unlock()

	_, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		kv.removeWaiter(id, resultCh)
		return applyResult{}, false
	}

	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()
	select {
	case result := <-resultCh:
		return result, result.id == id
	case <-timer.C:
		kv.removeWaiter(id, resultCh)
		return applyResult{}, false
	}
}

func (kv *ShardKV) removeWaiter(id requestID, resultCh chan applyResult) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	waiters := kv.waiters[id]
	for index, waiter := range waiters {
		if waiter != resultCh {
			continue
		}
		waiters = append(waiters[:index], waiters[index+1:]...)
		break
	}
	if len(waiters) == 0 {
		delete(kv.waiters, id)
	} else {
		kv.waiters[id] = waiters
	}
}

func (kv *ShardKV) applyLoop() {
	for message := range kv.applyCh {
		if message.SnapshotValid {
			if kv.rf.CondInstallSnapshot(message.SnapshotTerm, message.SnapshotIndex, message.Snapshot) {
				kv.mu.Lock()
				kv.restoreSnapshotLocked(message.Snapshot)
				kv.mu.Unlock()
			}
			continue
		}
		if !message.CommandValid {
			continue
		}
		op, ok := message.Command.(Op)
		if !ok {
			continue
		}

		kv.mu.Lock()
		var waiters []chan applyResult
		var result applyResult
		var deleteWaiter chan bool
		var deleted bool
		var confirmWaiter chan bool
		var confirmed bool
		switch op.Type {
		case OpApplyConfig:
			kv.applyConfigLocked(op.Config)
		case OpInstallShard:
			kv.installShardLocked(op)
		case OpDeleteShard:
			deleted = kv.deleteShardLocked(op)
			deleteWaiter = kv.deleteWaiters[op.ControlID]
			delete(kv.deleteWaiters, op.ControlID)
		case OpConfirmDelete:
			confirmed = kv.confirmDeleteLocked(op)
			confirmWaiter = kv.confirmWaiters[op.ControlID]
			delete(kv.confirmWaiters, op.ControlID)
		case OpFinishDelete:
			kv.finishDeleteLocked(op)
		default:
			id := requestID{clientID: op.ClientID, seqID: op.SeqID}
			result = kv.applyDataOperationLocked(op, id)
			waiters = kv.waiters[id]
			delete(kv.waiters, id)
		}

		var snapshot []byte
		if kv.maxraftstate != -1 && kv.persister.RaftStateSize() >= kv.maxraftstate {
			snapshot = kv.encodeSnapshotLocked()
		}
		kv.mu.Unlock()

		for _, waiter := range waiters {
			waiter <- result
		}
		if deleteWaiter != nil {
			deleteWaiter <- deleted
		}
		if confirmWaiter != nil {
			confirmWaiter <- confirmed
		}
		if snapshot != nil {
			kv.rf.Snapshot(message.CommandIndex, snapshot)
		}
	}
}

func (kv *ShardKV) encodeSnapshotLocked() []byte {
	var buffer bytes.Buffer
	encoder := labgob.NewEncoder(&buffer)
	if encoder.Encode(kv.shards) != nil ||
		encoder.Encode(kv.lastSeq) != nil ||
		encoder.Encode(kv.config) != nil ||
		encoder.Encode(kv.oldConfig) != nil ||
		encoder.Encode(kv.shardState) != nil ||
		encoder.Encode(kv.changes) != nil {
		return nil
	}
	return buffer.Bytes()
}

func (kv *ShardKV) restoreSnapshotLocked(snapshot []byte) {
	if len(snapshot) == 0 {
		return
	}

	decoder := labgob.NewDecoder(bytes.NewBuffer(snapshot))
	var shards [shardctrler.NShards]map[string]string
	var lastSeq map[int64]int
	var config shardctrler.Config
	var oldConfig shardctrler.Config
	var shardState [shardctrler.NShards]ShardState
	var changes map[int]ChangeRecord
	if decoder.Decode(&shards) != nil ||
		decoder.Decode(&lastSeq) != nil ||
		decoder.Decode(&config) != nil ||
		decoder.Decode(&oldConfig) != nil ||
		decoder.Decode(&shardState) != nil ||
		decoder.Decode(&changes) != nil {
		return
	}

	for shard := range shards {
		if shards[shard] == nil {
			shards[shard] = make(map[string]string)
		}
	}
	if lastSeq == nil {
		lastSeq = make(map[int64]int)
	}
	if config.Groups == nil {
		config.Groups = make(map[int][]string)
	}
	if oldConfig.Groups == nil {
		oldConfig.Groups = make(map[int][]string)
	}
	if changes == nil {
		changes = make(map[int]ChangeRecord)
	}

	kv.shards = shards
	kv.lastSeq = lastSeq
	kv.config = config
	kv.oldConfig = oldConfig
	kv.shardState = shardState
	kv.changes = changes
}

func (kv *ShardKV) applyConfigLocked(nextConfig shardctrler.Config) {
	if nextConfig.Num != kv.config.Num+1 {
		return
	}

	kv.oldConfig = copyConfig(kv.config)
	kv.config = copyConfig(nextConfig)
	for shard := range kv.shardState {
		oldGID := kv.oldConfig.Shards[shard]
		newGID := kv.config.Shards[shard]
		switch {
		case oldGID == kv.gid && newGID != kv.gid:
			kv.shardState[shard] = ShardNotOwned
			kv.changes[shard] = ChangeRecord{
				ConfigNum: kv.config.Num,
				Direction: ChangeOutgoing,
				State:     ChangeWaitingAck,
				Servers:   append([]string(nil), kv.config.Groups[newGID]...),
			}
		case oldGID == kv.gid || oldGID == 0:
			kv.shardState[shard] = ShardServing
		case newGID == kv.gid:
			kv.shardState[shard] = ShardPulling
			kv.changes[shard] = ChangeRecord{
				ConfigNum: kv.config.Num,
				Direction: ChangeIncoming,
				State:     ChangePulling,
				Servers:   append([]string(nil), kv.oldConfig.Groups[oldGID]...),
			}
		default:
			kv.shardState[shard] = ShardNotOwned
		}
	}
}

func (kv *ShardKV) installShardLocked(op Op) {
	if op.Shard < 0 || op.Shard >= shardctrler.NShards || op.ConfigNum != kv.config.Num || kv.shardState[op.Shard] != ShardPulling {
		return
	}
	change, exists := kv.changes[op.Shard]
	if !exists || change.ConfigNum != op.ConfigNum || change.Direction != ChangeIncoming || change.State != ChangePulling {
		return
	}

	kv.shards[op.Shard] = copyShardData(op.Data)
	for clientID, seqID := range op.LastSeq {
		if lastSeq, seen := kv.lastSeq[clientID]; !seen || seqID > lastSeq {
			kv.lastSeq[clientID] = seqID
		}
	}
	kv.shardState[op.Shard] = ShardServing
	change.State = ChangeWaitingGC
	kv.changes[op.Shard] = change
}

// deleteShardLocked 在旧拥有者 Raft 应用日志时真正清除数据。
func (kv *ShardKV) deleteShardLocked(op Op) bool {
	if op.Shard < 0 || op.Shard >= shardctrler.NShards || kv.config.Num < op.ConfigNum {
		return false
	}

	change, exists := kv.changes[op.Shard]
	if !exists || change.ConfigNum != op.ConfigNum || change.Direction != ChangeOutgoing {
		return false
	}
	if change.State == ChangeDeleted || change.State == ChangeComplete {
		return true
	}
	if change.State != ChangeWaitingAck {
		return false
	}

	kv.shards[op.Shard] = make(map[string]string)
	change.State = ChangeDeleted
	kv.changes[op.Shard] = change
	return true
}

// confirmDeleteLocked 在新拥有者记录“旧组已完成删除”。
func (kv *ShardKV) confirmDeleteLocked(op Op) bool {
	change, exists := kv.changes[op.Shard]
	if !exists || change.ConfigNum != op.ConfigNum || change.Direction != ChangeIncoming {
		return false
	}
	if change.State == ChangeComplete {
		return true
	}
	if change.State != ChangeWaitingGC {
		return false
	}
	change.State = ChangeComplete
	kv.changes[op.Shard] = change
	return true
}

// finishDeleteLocked 在旧拥有者记录“新拥有者已收到删除通知”。
func (kv *ShardKV) finishDeleteLocked(op Op) {
	change, exists := kv.changes[op.Shard]
	if !exists || change.ConfigNum != op.ConfigNum || change.Direction != ChangeOutgoing || change.State != ChangeDeleted {
		return
	}
	change.State = ChangeComplete
	kv.changes[op.Shard] = change
}

func (kv *ShardKV) applyDataOperationLocked(op Op, id requestID) applyResult {
	result := applyResult{id: id, err: OK}
	shard := key2shard(op.Key)
	if !kv.servesShardLocked(shard) {
		result.err = ErrWrongGroup
		return result
	}

	switch op.Type {
	case OpGet:
		value, exists := kv.shards[shard][op.Key]
		if !exists {
			result.err = ErrNoKey
			return result
		}
		result.value = value
	case OpPut:
		if lastSeq, seen := kv.lastSeq[op.ClientID]; !seen || op.SeqID > lastSeq {
			kv.shards[shard][op.Key] = op.Value
			kv.lastSeq[op.ClientID] = op.SeqID
		}
	case OpAppend:
		if lastSeq, seen := kv.lastSeq[op.ClientID]; !seen || op.SeqID > lastSeq {
			kv.shards[shard][op.Key] += op.Value
			kv.lastSeq[op.ClientID] = op.SeqID
		}
	}
	return result
}

func (kv *ShardKV) servesKey(key string) bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.servesShardLocked(key2shard(key))
}

func (kv *ShardKV) servesShardLocked(shard int) bool {
	return kv.config.Shards[shard] == kv.gid && kv.shardState[shard] == ShardServing
}

func (kv *ShardKV) pollConfig() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for !kv.killed() {
		<-ticker.C
		if _, isLeader := kv.rf.GetState(); !isLeader {
			continue
		}

		kv.mu.Lock()
		ready := kv.allShardsReadyLocked()
		nextConfigNum := kv.config.Num + 1
		kv.mu.Unlock()
		if !ready {
			continue
		}

		nextConfig := kv.mck.Query(nextConfigNum)
		if nextConfig.Num != nextConfigNum {
			continue
		}
		kv.rf.Start(Op{Type: OpApplyConfig, Config: copyConfig(nextConfig)})
	}
}

func (kv *ShardKV) allShardsReadyLocked() bool {
	// 表中历史记录不会清除；只有尚未完成的记录才阻塞下一版配置。
	for _, change := range kv.changes {
		if change.State != ChangeComplete {
			return false
		}
	}
	return true
}

type pullTask struct {
	shard     int
	configNum int
	servers   []string
}

func (kv *ShardKV) migrationLoop() {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for !kv.killed() {
		<-ticker.C
		if _, isLeader := kv.rf.GetState(); !isLeader {
			continue
		}
		kv.pullOneShard()
	}
}

func (kv *ShardKV) pullOneShard() bool {
	task, ok := kv.nextPullTask()
	if !ok {
		return false
	}

	args := FetchShardArgs{Shard: task.shard, ConfigNum: task.configNum}
	for _, server := range task.servers {
		end := kv.make_end(server)
		var reply FetchShardReply
		if !end.Call("ShardKV.FetchShard", &args, &reply) || reply.Err != OK {
			continue
		}

		kv.rf.Start(Op{
			Type:      OpInstallShard,
			Shard:     task.shard,
			ConfigNum: task.configNum,
			Data:      copyShardData(reply.Data),
			LastSeq:   copyLastSeq(reply.LastSeq),
		})
		return true
	}
	return true
}

func (kv *ShardKV) nextPullTask() (pullTask, bool) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	for shard, change := range kv.changes {
		if change.Direction != ChangeIncoming || change.State != ChangePulling {
			continue
		}
		return pullTask{
			shard:     shard,
			configNum: change.ConfigNum,
			servers:   append([]string(nil), change.Servers...),
		}, true
	}
	return pullTask{}, false
}

// FetchShard 由新拥有者调用。只有旧组 leader 在已应用目标配置后才能返回数据。
func (kv *ShardKV) FetchShard(args *FetchShardArgs, reply *FetchShardReply) {
	if _, isLeader := kv.rf.GetState(); !isLeader {
		reply.Err = ErrWrongLeader
		return
	}
	if args.Shard < 0 || args.Shard >= shardctrler.NShards {
		reply.Err = ErrWrongGroup
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.config.Num < args.ConfigNum {
		reply.Err = ErrNotReady
		return
	}

	reply.Err = OK
	reply.Data = copyShardData(kv.shards[args.Shard])
	reply.LastSeq = copyLastSeq(kv.lastSeq)
}

// DeleteShard 由新拥有者调用。返回 OK 代表旧拥有者已经通过本组 Raft
// 提交并应用了删除，而不仅仅是收到了 RPC。
func (kv *ShardKV) DeleteShard(args *DeleteShardArgs, reply *DeleteShardReply) {
	if _, isLeader := kv.rf.GetState(); !isLeader {
		reply.Err = ErrWrongLeader
		return
	}
	if args.Shard < 0 || args.Shard >= shardctrler.NShards {
		reply.Err = ErrWrongGroup
		return
	}

	kv.mu.Lock()
	if kv.config.Num < args.ConfigNum {
		kv.mu.Unlock()
		reply.Err = ErrNotReady
		return
	}
	change, exists := kv.changes[args.Shard]
	if !exists {
		kv.mu.Unlock()
		reply.Err = ErrNotReady
		return
	}
	if change.ConfigNum != args.ConfigNum || change.Direction != ChangeOutgoing {
		kv.mu.Unlock()
		reply.Err = ErrNotReady
		return
	}
	if change.State == ChangeDeleted || change.State == ChangeComplete {
		kv.mu.Unlock()
		reply.Err = OK
		return
	}
	if change.State != ChangeWaitingAck {
		kv.mu.Unlock()
		reply.Err = ErrNotReady
		return
	}

	controlID := atomic.AddInt64(&kv.nextControlID, 1)
	resultCh := make(chan bool, 1)
	kv.deleteWaiters[controlID] = resultCh
	kv.mu.Unlock()

	_, _, isLeader := kv.rf.Start(Op{
		Type:      OpDeleteShard,
		Shard:     args.Shard,
		ConfigNum: args.ConfigNum,
		ControlID: controlID,
	})
	if !isLeader {
		kv.removeDeleteWaiter(controlID, resultCh)
		reply.Err = ErrWrongLeader
		return
	}

	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()
	select {
	case deleted := <-resultCh:
		if deleted {
			reply.Err = OK
		} else {
			reply.Err = ErrNotReady
		}
	case <-timer.C:
		kv.removeDeleteWaiter(controlID, resultCh)
		reply.Err = ErrWrongLeader
	}
}

func (kv *ShardKV) removeDeleteWaiter(controlID int64, resultCh chan bool) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.deleteWaiters[controlID] == resultCh {
		delete(kv.deleteWaiters, controlID)
	}
}

// NotifyDeleteShard 是旧拥有者的最终确认。只有 G2 将此通知通过本组 Raft
// 应用后才回复 OK；这样通知丢失时，G1 可以安全重发，G2 也不会提前结束变动。
func (kv *ShardKV) NotifyDeleteShard(args *NotifyDeleteShardArgs, reply *NotifyDeleteShardReply) {
	if _, isLeader := kv.rf.GetState(); !isLeader {
		reply.Err = ErrWrongLeader
		return
	}
	if args.Shard < 0 || args.Shard >= shardctrler.NShards {
		reply.Err = ErrWrongGroup
		return
	}

	kv.mu.Lock()
	if kv.config.Num < args.ConfigNum {
		kv.mu.Unlock()
		reply.Err = ErrNotReady
		return
	}
	change, exists := kv.changes[args.Shard]
	if !exists || change.ConfigNum != args.ConfigNum || change.Direction != ChangeIncoming {
		kv.mu.Unlock()
		reply.Err = ErrNotReady
		return
	}
	if change.State == ChangeComplete {
		kv.mu.Unlock()
		reply.Err = OK
		return
	}
	if change.State != ChangeWaitingGC {
		kv.mu.Unlock()
		reply.Err = ErrNotReady
		return
	}

	controlID := atomic.AddInt64(&kv.nextControlID, 1)
	resultCh := make(chan bool, 1)
	kv.confirmWaiters[controlID] = resultCh
	kv.mu.Unlock()

	_, _, isLeader := kv.rf.Start(Op{
		Type:      OpConfirmDelete,
		Shard:     args.Shard,
		ConfigNum: args.ConfigNum,
		ControlID: controlID,
	})
	if !isLeader {
		kv.removeConfirmWaiter(controlID, resultCh)
		reply.Err = ErrWrongLeader
		return
	}

	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()
	select {
	case confirmed := <-resultCh:
		if confirmed {
			reply.Err = OK
		} else {
			reply.Err = ErrNotReady
		}
	case <-timer.C:
		kv.removeConfirmWaiter(controlID, resultCh)
		reply.Err = ErrWrongLeader
	}
}

func (kv *ShardKV) removeConfirmWaiter(controlID int64, resultCh chan bool) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.confirmWaiters[controlID] == resultCh {
		delete(kv.confirmWaiters, controlID)
	}
}

type deleteTask struct {
	shard     int
	configNum int
	servers   []string
}

// gcLoop 负责两个方向的可靠确认：新拥有者重发删除请求，旧拥有者重发删除通知。
func (kv *ShardKV) gcLoop() {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for !kv.killed() {
		<-ticker.C
		if _, isLeader := kv.rf.GetState(); !isLeader {
			continue
		}
		kv.requestDeleteOneShard()
		kv.notifyOneDeletedShard()
	}
}

// requestDeleteOneShard 由新拥有者定时重发，直到收到旧拥有者的主动通知。
func (kv *ShardKV) requestDeleteOneShard() {
	task, ok := kv.nextDeleteTask()
	if !ok {
		return
	}

	args := DeleteShardArgs{Shard: task.shard, ConfigNum: task.configNum}
	for _, server := range task.servers {
		end := kv.make_end(server)
		var reply DeleteShardReply
		if !end.Call("ShardKV.DeleteShard", &args, &reply) || reply.Err != OK {
			continue
		}

		return
	}
}

func (kv *ShardKV) nextDeleteTask() (deleteTask, bool) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	for shard, change := range kv.changes {
		if change.Direction != ChangeIncoming || change.State != ChangeWaitingGC {
			continue
		}
		return deleteTask{
			shard:     shard,
			configNum: change.ConfigNum,
			servers:   append([]string(nil), change.Servers...),
		}, true
	}
	return deleteTask{}, false
}

type notifyTask struct {
	shard     int
	configNum int
	servers   []string
}

// notifyOneDeletedShard 由旧拥有者定时重发，直到新拥有者把通知写入其 Raft。
func (kv *ShardKV) notifyOneDeletedShard() {
	task, ok := kv.nextNotifyTask()
	if !ok {
		return
	}

	args := NotifyDeleteShardArgs{Shard: task.shard, ConfigNum: task.configNum}
	for _, server := range task.servers {
		end := kv.make_end(server)
		var reply NotifyDeleteShardReply
		if !end.Call("ShardKV.NotifyDeleteShard", &args, &reply) || reply.Err != OK {
			continue
		}

		kv.rf.Start(Op{
			Type:      OpFinishDelete,
			Shard:     task.shard,
			ConfigNum: task.configNum,
		})
		return
	}
}

func (kv *ShardKV) nextNotifyTask() (notifyTask, bool) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	for shard, change := range kv.changes {
		if change.Direction != ChangeOutgoing || change.State != ChangeDeleted {
			continue
		}
		return notifyTask{
			shard:     shard,
			configNum: change.ConfigNum,
			servers:   append([]string(nil), change.Servers...),
		}, true
	}
	return notifyTask{}, false
}

func (kv *ShardKV) killed() bool {
	return atomic.LoadInt32(&kv.dead) != 0
}

func copyConfig(config shardctrler.Config) shardctrler.Config {
	groups := make(map[int][]string, len(config.Groups))
	for gid, servers := range config.Groups {
		groups[gid] = append([]string(nil), servers...)
	}
	return shardctrler.Config{Num: config.Num, Shards: config.Shards, Groups: groups}
}

func copyShardData(data map[string]string) map[string]string {
	copy := make(map[string]string, len(data))
	for key, value := range data {
		copy[key] = value
	}
	return copy
}

func copyLastSeq(lastSeq map[int64]int) map[int64]int {
	copy := make(map[int64]int, len(lastSeq))
	for clientID, seqID := range lastSeq {
		copy[clientID] = seqID
	}
	return copy
}

// the tester calls Kill() when a ShardKV instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
func (kv *ShardKV) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
}

// servers[] contains the ports of the servers in this group.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
//
// the k/v server should snapshot when Raft's saved state exceeds
// maxraftstate bytes, in order to allow Raft to garbage-collect its
// log. if maxraftstate is -1, you don't need to snapshot.
//
// gid is this group's GID, for interacting with the shardctrler.
//
// pass ctrlers[] to shardctrler.MakeClerk() so you can send
// RPCs to the shardctrler.
//
// make_end(servername) turns a server name from a
// Config.Groups[gid][i] into a labrpc.ClientEnd on which you can
// send RPCs. You'll need this to send RPCs to other groups.
//
// look at client.go for examples of how to use ctrlers[]
// and make_end() to send RPCs to the group owning a specific shard.
//
// StartServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int, gid int, ctrlers []*labrpc.ClientEnd, make_end func(string) *labrpc.ClientEnd) *ShardKV {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(Op{})

	kv := new(ShardKV)
	kv.me = me
	kv.maxraftstate = maxraftstate
	kv.persister = persister
	kv.make_end = make_end
	kv.gid = gid
	kv.ctrlers = ctrlers
	kv.mck = shardctrler.MakeClerk(kv.ctrlers)
	kv.config.Groups = make(map[int][]string)
	kv.oldConfig.Groups = make(map[int][]string)
	kv.lastSeq = make(map[int64]int)
	kv.waiters = make(map[requestID][]chan applyResult)
	kv.changes = make(map[int]ChangeRecord)
	kv.deleteWaiters = make(map[int64]chan bool)
	kv.confirmWaiters = make(map[int64]chan bool)
	atomic.StoreInt64(&kv.nextControlID, time.Now().UnixNano())
	for shard := range kv.shards {
		kv.shards[shard] = make(map[string]string)
	}

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)
	go kv.applyLoop()
	go kv.pollConfig()
	go kv.migrationLoop()
	go kv.gcLoop()

	return kv
}
