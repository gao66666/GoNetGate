package shardkv

//
// Sharded key/value server.
// Lots of replica groups, each running Raft.
// Shardctrler decides which group serves each shard.
// Shardctrler may change shard assignment from time to time.
//
// You will have to modify these definitions.
//

const (
	OK             = "OK"
	ErrNoKey       = "ErrNoKey"
	ErrWrongGroup  = "ErrWrongGroup"
	ErrWrongLeader = "ErrWrongLeader"
	ErrNotReady    = "ErrNotReady"
)

type Err string

// Put or Append
type PutAppendArgs struct {
	Key      string
	Value    string
	Op       string // "Put" or "Append"
	ClientID int64
	SeqID    int
	// Field names must start with capital letters,
	// otherwise RPC will break.
}

type PutAppendReply struct {
	Err Err
}

type GetArgs struct {
	Key      string
	ClientID int64
	SeqID    int
}

type GetReply struct {
	Err   Err
	Value string
}

// FetchShard 仅用于新拥有者从旧拥有者拉取某个 shard 的状态。
type FetchShardArgs struct {
	Shard     int
	ConfigNum int
}

type FetchShardReply struct {
	Err     Err
	Data    map[string]string
	LastSeq map[int64]int
}

// DeleteShard 由新拥有者在本地完成安装后调用。
// 旧拥有者必须先将删除操作提交到自己的 Raft，才能返回 OK。
type DeleteShardArgs struct {
	Shard     int
	ConfigNum int
}

type DeleteShardReply struct {
	Err Err
}

// NotifyDeleteShard 由旧拥有者在真正删除数据后，通知新拥有者。
type NotifyDeleteShardArgs struct {
	Shard     int
	ConfigNum int
}

type NotifyDeleteShardReply struct {
	Err Err
}
