package kvraft

import (
	"crypto/rand"
	"math/big"

	"6.824/labrpc"
)

type Clerk struct {
	servers []*labrpc.ClientEnd //保存所有服务器的客户端端点
	// You will have to modify this struct.
	clientId   int64
	seqId      int
	lastLeader int // 记录上一次请求的 leader，优化请求发送
}

// nrand() 返回一个随机的 64 位整数。用于生成客户端 ID。
func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

func MakeClerk(servers []*labrpc.ClientEnd) *Clerk {
	ck := new(Clerk)
	ck.servers = servers
	// You'll have to add code here.
	ck.clientId = nrand()
	ck.seqId = 0
	return ck
}

type ClerkRequestArgs struct {
	ClientId int64
	SeqId    int
	op       string // "Get" / "Put" / "Append"
	Key      string
	Value    string
	// You will have to add definitions here.
}
type ClerkRequestReply struct {
	Success bool
	Value   string
}

//
// fetch the current value for a key.
// returns "" if the key does not exist.
// keeps trying forever in the face of all other errors.
//
// you can send an RPC with code like this:
// ok := ck.servers[i].Call("KVServer.Get", &args, &reply)
//
// the types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. and reply must be passed as a pointer.

func (ck *Clerk) Get(key string) string {
	seq := ck.seqId // 本次逻辑请求固定使用它
	lastLeader := ck.lastLeader
	args := GetArgs{
		ClientId: ck.clientId,
		SeqId:    seq,
		Option:   "Get",
		Key:      key,
	}
	for {
		reply := GetReply{}
		ok := ck.SendGetRequest(lastLeader, &args, &reply)
		if ok && reply.Err == "OK" {
			ck.seqId++
			ck.lastLeader = lastLeader
			return reply.Value
		} else {
			lastLeader = (lastLeader + 1) % len(ck.servers) // 轮询尝试下一个服务器
		}

	}
}

// shared by Put and Append.
//
// you can send an RPC with code like this:
// ok := ck.servers[i].Call("KVServer.PutAppend", &args, &reply)
//
// the types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. and reply must be passed as a pointer.
func (ck *Clerk) PutAppend(key string, value string, op string) {
	seq := ck.seqId
	lastLeader := ck.lastLeader
	args := PutAppendArgs{
		Key:      key,
		Value:    value,
		Op:       op,
		ClientId: ck.clientId,
		SeqId:    seq,
	}

	for {
		reply := PutAppendReply{}
		ok := ck.servers[lastLeader].Call("KVServer.PutAppend", &args, &reply)
		if ok && reply.Err == OK {
			ck.seqId++
			ck.lastLeader = lastLeader
			return
		}

		lastLeader = (lastLeader + 1) % len(ck.servers)
	}
}

func (ck *Clerk) Put(key string, value string) {
	ck.PutAppend(key, value, "Put")
}
func (ck *Clerk) Append(key string, value string) {
	ck.PutAppend(key, value, "Append")
}

func (ck *Clerk) SendGetRequest(server int, args *GetArgs, reply *GetReply) bool {
	if !ck.servers[server].Call("KVServer.Get", args, reply) {
		return false
	}
	return true
}
