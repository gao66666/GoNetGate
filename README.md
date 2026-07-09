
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
依靠report，传过来的args，要表明来自于map worker还是 reduce worker。需要用两个变量放在Coordinator中，纪录已经完成worker数量或者reduce worker数量
+ finishedMaps:当数量超过了文件数。Coordinator的状态标记为 mapFinished
+ finishedReduce:当数量超过了nReduce（分区数量）时，Coordinator的状态标记为reduceFinished

## worker的执行流程
主要有两个阶段：map和reduce,两个for循环
+ map阶段：发起请求->获得响应（被指定了文件）->对指定文件进行map获得kv->暂存中间结果文件（文件名-key分区）->report

当响应被Coordinator拒绝时（文件全部被完成了或者没有可以被分配的文件时）退出循环

+ reduce阶段：发起请求->获得响应（被指定了分区）->根据(文件名-key分区)遍历所有文件取得该分区的结果->进行reduce统计->生成输出文件->report

当响应被Coordinator拒绝时（分区全部被完成了或者没有可以被分配的分区时）退出循环

## 主要的数据结构

```go
type Coordinator struct {
	mu              sync.Mutex
	files           []string
	nReduce         int     //分区数量
	used            []bool //表示文件是否被使用
	freeTaskPool    []*Task //空闲的task
	taskMap         map[string]*Task 
	state           string
	finishedMaps    int
	finishedReduce  int
	nextReduceIndex int //给reduce worker分配的index
}
type Task struct {
	ID        string
	State     TaskState
	WorkerID  string
	File      string //给map worker匹配的文件名字
	FileIndex int    //文件在files数组中的索引，用于超时重置
	index     int    //给reduce worker匹配的index
	Type      string //任务类型，map或者reduce
	startTime time.Time
}
```
