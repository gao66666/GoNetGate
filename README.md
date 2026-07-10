
# Lab1
费了好多精力，总算把Lab1的实验跑通了。纪录一下设计思路，提供一些参考。

## task 复用

起初，我是想woker发起请求就创建一个task,任务被完成task就被GC销毁。但这样，在面对大量的文件时，就会进行大量的
task创建与销毁。考虑到复用；我用了一个freeTaskPool存储还没有被使用的task。
+ 如果池子为空，就创建task。task被完成或者超时就重置然后放回池子。
+ 如果池子不空，就取一个task来用。

## task的存储

一开始是想用一个列表之类的东西,每有一个task就放入列表。但这样不太方便操作，比如更改task的状态或者重置task，将状态从执行中->完成。我就需要遍历整个列表，判断task id是否对应。
这听起来很糟糕。所以我想了想还是用taskMap(taskID,task)。这样去组织task的存储，对task的操作就能很便利。

## 超时后怎么恢复状态？，如何分配文件？

一个worker如果超时了，那么它拿到的是哪个文件，所以task需要绑定一个文件（文件名或者文件索引）。这个文件怎么分配给其他worker。我这里用的是isUsed[bool]列表。每当一个文件被worker取走，就标记为isUsed[fileIndex]=true,fileIndex++。

对于超时监测，我是用一个循环定时启用的函数（time.NewTicker），遍历taskMap监测当前的task是否有超时。如果超时了，取出这个task对应的文件索引fileIndex。接着 isUsed[fileIndex]=false。然后重置task放回池子。

## 怎么判断所有的map任务或者reduce任务完成了

依靠report。用两个数组记录每个文件/每个分区的完成状态：mapCompleted[]和reduceCompleted[]。
收到report时标记对应的文件或分区为已完成，然后遍历检查是否全部完成。
一开始用的是计数器（finishedMaps/finishedReduce），但发现一个问题：
如果一个分区因为worker崩溃被反复重新分配、反复完成，计数器会虚高，
导致coordinator以为所有分区都做完了，提前退出。
用完成位数组替代计数器后，每个分区只标记一次完成，从根本上解决了重复计数的问题。

## worker的执行流程

主要有两个阶段：map和reduce，混合在一个循环中。
+ 先尝试请求map任务：如果成功就处理，完成后report，继续下一轮
+ map没活干了就尝试reduce任务：如果成功就处理，完成后report，继续下一轮
+ 两个都没活干时sleep一会再重试，等待coordinator先退出

这样worker不会因为暂时没活就退出，等coordinator真正完成所有工作后，
RPC连接断开，worker自然退出。

## 数据结构（最终版）

```go
type Coordinator struct {
    mu              sync.Mutex
    files           []string
    nReduce         int
    used            []bool          // 文件是否被使用
    mapCompleted    []bool          // 文件是否已完成map
    freeTaskPool    []*Task         // 空闲task池
    taskMap         map[string]*Task
    state           string          // running -> mapFinished -> reduceFinished
    reduceUsed      []bool          // reduce分区是否被使用
    reduceCompleted []bool          // reduce分区是否已完成
}

type Task struct {
    ID        string
    State     TaskState       // Idle -> InProgress -> Completed
    WorkerID  string
    File      string
    FileIndex int             // 文件索引，超时释放used时使用
    index     int             // reduce分区号
    Type      string          // "map" 或 "reduce"
    startTime time.Time
}
```

## 踩坑记录

一开始只通过了5/7，后面花了不少时间去debug和调整方案才全部通过7/7。实践才出真知！


###  RPC 字段必须大写
Go的 `net/rpc` 底层用 `gob` 编码，只序列化大写字母开头的导出字段。


###  Windows 跨盘重命名静默失败
`os.CreateTemp("", ...)` 在系统临时目录（C盘）创建文件，`os.Rename` 到工作目录（E盘）。
Windows不支持跨盘原子重命名，但Rename返回的error被忽略了，等到reduce阶段找不到中间文件才崩溃。
CreateTemp的目录要和目标文件在同一盘符，error不要忽略。

###  计数器不能用来判断"是否全部完成"
一开始用finishedMaps/finishedReduce计数器，每收到一次report就+1。
但crash场景下，一个分区可能被反复重新分配、反复完成上报，
计数器虚高达到nReduce，coordinator以为全做完了提前退出。
"全完成"应该用每个文件/每个分区的完成位来判断，而不是总数。

###  超时释放要覆盖所有资源
map超时释放 `used[fileIndex]`，但reduce超时忘了释放 `reduceUsed[index]`。
导致reduce分区被永久标记为"使用中"，永远不会被重新分配。
coordinator一直等这个分区完成，最终被180s超时杀掉，输出不全。


###  Task回收后ID要换新
Completed或超时的task回收放回池子时，没有换新ID。
导致同样的task ID可以被反复分配、反复上报，
配合上面的计数器问题，加剧了计数器虚高。另一方面是不好存日志进行后续复现。

# Lab2

## Raft 的核心是状态机，而不是多态

每个 Raft 节点在任意时刻都处于 `Follower`、`Candidate`、`Leader` 三种状态之一。
这里的角色更适合用枚举状态表示，而不是分别创建三个角色对象，再通过接口或指针实现多态。

Raft 论文描述的核心逻辑就是状态转换：选举超时后成为 Candidate，获得多数票后成为 Leader，
发现更高 term 后退回 Follower。使用一个明确的 `state` 字段更贴近 Figure 2，也更容易处理并发状态变化和调试。

具体行为可以拆分到 `startElection`、`broadcastHeartbeat`、`becomeFollower`、
`becomeCandidate`、`becomeLeader` 等方法中。状态转换方法同时维护 term、投票和计时器等相关状态，
避免这些操作散落在各处。

## 投票流程中发现更高 term 的两个方向

投票流程中，节点可能从两个方向发现比 `currentTerm` 更高的任期：

1. 作为接收方，在 `RequestVote` 中收到 `args.Term > currentTerm` 的投票请求。
2. 作为 Candidate 请求别人投票后，收到 `reply.Term > currentTerm` 的投票回复。

这两种情况都遵循同一条 Raft 规则：任何 RPC 请求或回复带来的 term 大于
`currentTerm` 时，节点都要更新 `currentTerm`、转为 Follower，并将 `votedFor` 重置为 `-1`。
任期只能增加，不能被过期回复改小。

两者的后续处理不同：收到更高 term 的请求时，降级后还要继续判断是否满足投票条件；
收到更高 term 的回复时，旧 term 的选举已经失效，应停止统计本轮选票。
因此可以封装统一的 `becomeFollower(newTerm)` 状态转换，但是否重置选举计时器应由具体事件决定。
