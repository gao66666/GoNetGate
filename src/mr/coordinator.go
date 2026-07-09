package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
)

type TaskState int

func GetRandomID() string {
	return uuid.NewString()
}

const (
	Idle TaskState = iota
	InProgress
	Completed
)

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

func CreateTask(file string, taskType string, workerID string) *Task {
	task := &Task{
		ID:        GetRandomID(),
		State:     Idle,
		File:      file,
		Type:      taskType,
		WorkerID:  workerID,
		startTime: time.Now(),
	}
	return task
}

type Coordinator struct {
	mu              sync.Mutex
	files           []string
	nReduce         int
	used            []bool //表示文件是否被使用
	mapCompleted    []bool //表示文件是否已完成map
	freeTaskPool    []*Task
	taskMap         map[string]*Task
	state           string
	reduceUsed      []bool      //表示reduce分区是否被使用
	reduceCompleted []bool      //表示reduce分区是否已完成
}

type RequestArgs struct {
	Type string
	ID   string
}

type CoordinatorReply struct {
	TaskID  string
	File    string //给map worker分配的文件名
	NReduce int    //给map worker分配的reduce数量
	Index   int    //给reduce worker分配的index
	Nfiles  int    //文件总数
	Success bool
}

type ReportArgs struct {
	TaskID string
}

type ReportReply struct {
	Success bool
}

// worker 发起调用，请求一个task
func (c *Coordinator) RequestMapTask(args *RequestArgs, reply *CoordinatorReply) error {

	c.mu.Lock()
	numL := len(c.files)
	for i := 0; i < len(c.files); i++ { //找到还没有被使用的文件
		if !c.used[i] {
			numL = i
			break
		}
	}
	if numL == len(c.files) { //如果所有文件都已经被使用
		reply.Success = false
		defer c.mu.Unlock()
		return nil
	}
	var newTask *Task
	if len(c.freeTaskPool) > 0 {
		newTask = c.freeTaskPool[0]
		c.freeTaskPool = c.freeTaskPool[1:]
	} else {
		newTask = CreateTask("", args.Type, args.ID)
	}

	c.used[numL] = true //标识第numL个文件已经被使用
	newTask.File = c.files[numL]
	newTask.FileIndex = numL
	newTask.State = InProgress
	newTask.startTime = time.Now() //更新任务的开始时间
	c.taskMap[newTask.ID] = newTask
	reply.TaskID = newTask.ID
	reply.Success = true
	reply.File = newTask.File
	reply.Index = numL
	reply.NReduce = c.nReduce
	defer c.mu.Unlock()
	return nil
}

func (c *Coordinator) ReportTask(args *ReportArgs, reply *ReportReply) error {

	c.mu.Lock()
	if task, exists := c.taskMap[args.TaskID]; exists {
		if task.State == Completed {
			reply.Success = true
			defer c.mu.Unlock()
			return nil
		}
		task.State = Completed

		allDone := false
		switch task.Type {
		case "map":
			c.mapCompleted[task.FileIndex] = true
			allDone = true
			for i := 0; i < len(c.files); i++ {
				if !c.mapCompleted[i] {
					allDone = false
					break
				}
			}
			if allDone {
				c.state = "mapFinished"
			}
		case "reduce":
			c.reduceCompleted[task.index] = true
			allDone = true
			for i := 0; i < c.nReduce; i++ {
				if !c.reduceCompleted[i] {
					allDone = false
					break
				}
			}
			if allDone {
				c.state = "reduceFinished"
			}
		}
		c.ReassignTask(task)
		reply.Success = true
	} else {
		reply.Success = false
	}
	defer c.mu.Unlock()

	return nil
}

// 写文件前鉴权：task 必须在 taskMap 里且处于 InProgress 状态
// 超时回收或已完成的任务不允许写入
func (c *Coordinator) TaskPermit(args *ReportArgs, reply *ReportReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if task, exists := c.taskMap[args.TaskID]; exists && task.State == InProgress {
		reply.Success = true
		return nil
	}
	reply.Success = false
	return nil
}

// 被已经持有锁的函数调用，重新分配task，这里不需要再加锁
func (c *Coordinator) ReassignTask(task *Task) {
	delete(c.taskMap, task.ID)
	task.ID = GetRandomID()
	task.State = Idle
	task.File = ""
	task.FileIndex = -1
	c.freeTaskPool = append(c.freeTaskPool, task)
}

// 一个定时检查tasks里面的task是否超时的函数
func (c *Coordinator) CheckTaskTimeout() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		c.mu.Lock()

		for _, task := range c.taskMap {
			if task.State == InProgress && time.Since(task.startTime) > 10*time.Second {
				if task.Type == "map" {
					c.used[task.FileIndex] = false
				} else if task.Type == "reduce" {
					c.reduceUsed[task.index] = false
				}
				c.ReassignTask(task)
			}
		}
		c.mu.Unlock()
	}
}

func (c *Coordinator) RequestReduceTask(args *RequestArgs, reply *CoordinatorReply) error {

	c.mu.Lock()
	if c.state != "mapFinished" {
		reply.Success = false
		defer c.mu.Unlock()
		return nil
	}
	// 找一个空闲的分区号
	idx := -1
	for i := 0; i < c.nReduce; i++ {
		if !c.reduceUsed[i] && !c.reduceCompleted[i] {
			idx = i
			break
		}
	}
	if idx == -1 {
		reply.Success = false
		defer c.mu.Unlock()
		return nil
	}
	var newTask *Task
	if len(c.freeTaskPool) > 0 {
		newTask = c.freeTaskPool[0]
		c.freeTaskPool = c.freeTaskPool[1:]
	} else {
		newTask = CreateTask("", args.Type, args.ID)
	}
	c.reduceUsed[idx] = true
	newTask.State = InProgress
	newTask.startTime = time.Now()
	newTask.Type = "reduce"
	newTask.index = idx
	c.taskMap[newTask.ID] = newTask
	reply.TaskID = newTask.ID
	reply.Success = true
	reply.NReduce = c.nReduce
	reply.Index = idx
	reply.Nfiles = len(c.files)
	defer c.mu.Unlock()
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	netType, addr := coordinatorAddr()
	if netType == "unix" {
		os.Remove(addr)
	}
	l, e := net.Listen(netType, addr)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == "reduceFinished"
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{files: files, nReduce: nReduce, state: "running"}

	c.used = make([]bool, len(files))
	c.mapCompleted = make([]bool, len(files))
	c.reduceUsed = make([]bool, nReduce)
	c.reduceCompleted = make([]bool, nReduce)
	c.taskMap = make(map[string]*Task)
	go c.CheckTaskTimeout()
	c.server()
	return &c
}
