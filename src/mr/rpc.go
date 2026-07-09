package mr

import (
	"os"
	"strconv"
)

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// returns the network type ("tcp" or "unix") and address
func coordinatorAddr() (string, string) {
	if os.Getenv("MR_TCP") != "" {
		return "tcp", "127.0.0.1:1234"
	}
	s := "/var/tmp/824-mr-"
	s += strconv.Itoa(os.Getuid())
	return "unix", s
}
