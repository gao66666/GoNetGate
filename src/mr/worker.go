package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

func wokerMap(mapf func(string, string) []KeyValue) CoordinatorReply {
	id := GetRandomID()
	args := RequestArgs{ID: id, Type: "map"}
	reply := CoordinatorReply{}
	call("Coordinator.RequestMapTask", &args, &reply)
	if reply.Success == false {
		return reply
	}
	content, err := os.ReadFile(reply.File)
	if err != nil {
		log.Fatal(err)
		return reply
	}
	kvs := mapf(reply.File, string(content))

	// 为每个分区创建一个临时文件 + JSON encoder
	encoders := make([]*json.Encoder, reply.NReduce)
	files := make([]*os.File, reply.NReduce)
	for i := 0; i < reply.NReduce; i++ {
		tmpFile, _ := os.CreateTemp(".", "mr-tmp-*")
		files[i] = tmpFile
		encoders[i] = json.NewEncoder(tmpFile)
	}
	// 分发 key-value
	for _, kv := range kvs {
		idx := ihash(kv.Key) % reply.NReduce
		encoders[idx].Encode(kv)
	}

	// 关闭并重命名
	for i := 0; i < reply.NReduce; i++ {
		files[i].Close()
		os.Rename(files[i].Name(), fmt.Sprintf("mr-%d-%d", reply.Index, i))
	}
	return reply
}

func workerReduce(reducef func(string, []string) string) CoordinatorReply {
	id := GetRandomID()
	args := RequestArgs{ID: id, Type: "reduce"}
	reply := CoordinatorReply{}
	call("Coordinator.RequestReduceTask", &args, &reply)
	if reply.Success {
		// 读取临时文件并解码
		kvs := make(map[string][]string)
		for i := 0; i < reply.Nfiles; i++ {
			fileName := fmt.Sprintf("mr-%d-%d", i, reply.Index)
			file, err := os.Open(fileName)
			if err != nil {
				log.Fatal(err)
			}
			decoder := json.NewDecoder(file)
			for {
				var kv KeyValue
				if err := decoder.Decode(&kv); err != nil {
					break
				}
				kvs[kv.Key] = append(kvs[kv.Key], kv.Value)
			}
			file.Close()
		}

		// check if task is still valid before writing
		permitReply := ReportReply{}
		call("Coordinator.TaskPermit", &ReportArgs{TaskID: reply.TaskID}, &permitReply)
		if !permitReply.Success {
			return reply
		}

		// 执行 reduce 函数并写入输出文件
		outputFileName := fmt.Sprintf("mr-out-%d", reply.Index)
		outputFile, err := os.Create(outputFileName)
		if err != nil {
			log.Fatal(err)
		}
		for key, values := range kvs {
			result := reducef(key, values)
			fmt.Fprintf(outputFile, "%v %v\n", key, result)
		}
		outputFile.Close()
	}
	return reply
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue, reducef func(string, []string) string) {

	for {
		mapReply := wokerMap(mapf)
		if mapReply.Success {
			reportReply := ReportReply{}
			call("Coordinator.ReportTask", &ReportArgs{TaskID: mapReply.TaskID}, &reportReply)
			continue
		}

		reduceReply := workerReduce(reducef)
		if reduceReply.Success {
			reportReply := ReportReply{}
			call("Coordinator.ReportTask", &ReportArgs{TaskID: reduceReply.TaskID}, &reportReply)
			continue
		}

		// 都没活干，等 coordinator 退出
		time.Sleep(time.Second)
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	netType, addr := coordinatorAddr()
	c, err := rpc.DialHTTP(netType, addr)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
