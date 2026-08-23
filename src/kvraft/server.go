package kvraft

import (
	"bytes"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"6.824/labgob"
	"6.824/labrpc"
	"6.824/raft"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
	ClientId int64
	SeqId    int
	Option   string // "Get" / "Put" / "Append"
	Key      string
	Value    string
}

type KVServer struct {
	mu        sync.Mutex
	me        int
	rf        *raft.Raft
	applyCh   chan raft.ApplyMsg
	persister *raft.Persister
	dead      int32 // set by Kill()

	maxraftstate int // snapshot if log grows this big

	// Your definitions here.
	db      map[string]string               // key-value 数据库
	notify  map[requestId]chan notifyResult // 用于通知等待的 RPC handler，key 为客户端请求
	lastSeq map[int64]int                   // 每个客户端最后执行的写请求序号
}

type requestId struct {
	clientId int64
	seqId    int
}

type notifyResult struct {
	Success  bool
	Value    string
	Err      Err
	ClientId int64
	SeqId    int
}

// encodeSnapshotLocked 序列化状态机及其去重状态。
// 调用方必须持有 kv.mu。
func (kv *KVServer) encodeSnapshotLocked() []byte {
	var buffer bytes.Buffer
	encoder := labgob.NewEncoder(&buffer)
	if encoder.Encode(kv.db) != nil || encoder.Encode(kv.lastSeq) != nil {
		return nil
	}
	return buffer.Bytes()
}

// restoreSnapshotLocked 从快照恢复状态机及去重状态。
// 调用方必须持有 kv.mu。
func (kv *KVServer) restoreSnapshotLocked(snapshot []byte) {
	if len(snapshot) == 0 {
		return
	}

	decoder := labgob.NewDecoder(bytes.NewBuffer(snapshot))
	var db map[string]string
	var lastSeq map[int64]int
	if decoder.Decode(&db) != nil || decoder.Decode(&lastSeq) != nil {
		return
	}

	if db == nil {
		db = make(map[string]string)
	}
	if lastSeq == nil {
		lastSeq = make(map[int64]int)
	}
	kv.db = db
	kv.lastSeq = lastSeq
}

func (kv *KVServer) applyLoop() {
	for msg := range kv.applyCh {
		if msg.SnapshotValid {
			if kv.rf.CondInstallSnapshot(msg.SnapshotTerm, msg.SnapshotIndex, msg.Snapshot) {
				kv.mu.Lock()
				kv.restoreSnapshotLocked(msg.Snapshot)
				kv.mu.Unlock()
			}
			continue
		}

		if !msg.CommandValid {
			continue
		}
		var resultCh chan notifyResult
		var snapshot []byte

		kv.mu.Lock()
		op := msg.Command.(Op)
		value := ""
		switch op.Option {
		case "Put":
			lastSeq, seen := kv.lastSeq[op.ClientId]
			if !seen || op.SeqId > lastSeq {
				kv.db[op.Key] = op.Value
				kv.lastSeq[op.ClientId] = op.SeqId
			}
		case "Append":
			lastSeq, seen := kv.lastSeq[op.ClientId]
			if !seen || op.SeqId > lastSeq {
				kv.db[op.Key] += op.Value
				kv.lastSeq[op.ClientId] = op.SeqId
			}
		case "Get":
			value = kv.db[op.Key]
		}
		result := notifyResult{
			Success:  true,
			Value:    value,
			Err:      OK,
			ClientId: op.ClientId,
			SeqId:    op.SeqId,
		}
		id := requestId{clientId: op.ClientId, seqId: op.SeqId}
		if ch, ok := kv.notify[id]; ok {
			delete(kv.notify, id)
			resultCh = ch
		}
		// 如果开启了快照功能且 Raft 状态大小超过阈值，则生成快照。
		if kv.maxraftstate != -1 && kv.persister.RaftStateSize() >= kv.maxraftstate {
			snapshot = kv.encodeSnapshotLocked()
		}
		kv.mu.Unlock()

		if resultCh != nil {
			resultCh <- result
		}
		if snapshot != nil {
			kv.rf.Snapshot(msg.CommandIndex, snapshot)
		}
		// 这里按顺序实际执行 Get / Put / Append，
		// 更新 kv.db、去重记录，并通知等待 msg.CommandIndex 的 RPC handler。
	}
}

func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	// Your code here.
	if kv.killed() {
		reply.Err = ErrWrongLeader
		return
	}

	if _, isLeader := kv.rf.GetState(); !isLeader {
		reply.Err = ErrWrongLeader
		return
	}
	Option := Op{
		ClientId: args.ClientId,
		SeqId:    args.SeqId,
		Option:   args.Option,
		Key:      args.Key,
	}
	id := requestId{clientId: args.ClientId, seqId: args.SeqId}
	resultCh := make(chan notifyResult, 1)

	// 在提交 Raft 日志前注册等待通道，避免已提交结果先到达。
	kv.mu.Lock()
	kv.notify[id] = resultCh
	kv.mu.Unlock()

	// index,term,Success
	_, _, Success := kv.rf.Start(Option)
	if !Success {
		kv.mu.Lock()
		if kv.notify[id] == resultCh {
			delete(kv.notify, id)
		}
		kv.mu.Unlock()
		reply.Err = ErrWrongLeader
		return
	}

	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()

	select {
	case result := <-resultCh:
		// 收到 applyLoop 的结果，正常处理
		if result.ClientId != args.ClientId || result.SeqId != args.SeqId {
			reply.Err = ErrWrongLeader
			return
		}
		reply.Value = result.Value
		reply.Err = result.Err
	case <-timer.C:
		// 该请求迟迟未提交，交给 Clerk 重试
		kv.mu.Lock()
		if kv.notify[id] == resultCh {
			delete(kv.notify, id)
		}
		kv.mu.Unlock()

		reply.Err = ErrWrongLeader
		return
	}

}

func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	if kv.killed() {
		reply.Err = ErrWrongLeader
		return
	}

	if _, isLeader := kv.rf.GetState(); !isLeader {
		reply.Err = ErrWrongLeader
		return
	}

	id := requestId{clientId: args.ClientId, seqId: args.SeqId}
	kv.mu.Lock()
	lastSeq, seen := kv.lastSeq[args.ClientId]
	if seen && args.SeqId <= lastSeq {
		kv.mu.Unlock()
		reply.Err = OK
		return
	}

	resultCh := make(chan notifyResult, 1)
	kv.notify[id] = resultCh
	kv.mu.Unlock()

	op := Op{
		ClientId: args.ClientId,
		SeqId:    args.SeqId,
		Option:   args.Op,
		Key:      args.Key,
		Value:    args.Value,
	}
	_, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		kv.mu.Lock()
		if kv.notify[id] == resultCh {
			delete(kv.notify, id)
		}
		kv.mu.Unlock()

		reply.Err = ErrWrongLeader
		return
	}

	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()

	select {
	case result := <-resultCh:
		if result.ClientId != args.ClientId || result.SeqId != args.SeqId {
			reply.Err = ErrWrongLeader
			return
		}
		reply.Err = result.Err
	case <-timer.C:
		kv.mu.Lock()
		if kv.notify[id] == resultCh {
			delete(kv.notify, id)
		}
		kv.mu.Unlock()

		reply.Err = ErrWrongLeader
	}
}

// the tester calls Kill() when a KVServer instance won't
// be needed again. for your convenience, we supply
// code to set rf.dead (without needing a lock),
// and a killed() method to test rf.dead in
// long-running loops. you can also add your own
// code to Kill(). you're not required to do anything
// about this, but it may be convenient (for example)
// to suppress debug output from a Kill()ed instance.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
	// Your code here, if desired.
}

// has this server been killed?
func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
// me is the index of the current server in servers[].
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// the k/v server should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
// StartKVServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int) *KVServer {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(Op{})

	kv := new(KVServer)
	kv.me = me
	kv.maxraftstate = maxraftstate
	kv.persister = persister

	// You may need initialization code here.

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)

	// You may need initialization code here.
	kv.db = make(map[string]string)
	kv.notify = make(map[requestId]chan notifyResult)
	kv.lastSeq = make(map[int64]int)
	go kv.applyLoop()

	return kv
}
