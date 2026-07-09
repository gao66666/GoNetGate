package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//


//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.


// coordinatorSock returns the address the coordinator listens on.
// Uses TCP on Windows (Unix sockets not supported), Unix sockets on other platforms.
func coordinatorSock() string {
	return "127.0.0.1:1234"
}
