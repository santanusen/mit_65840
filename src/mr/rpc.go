package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import "os"
import "strconv"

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
type Dummy struct {} // RPC equivalent of nil.

// Task type:
//
// 'MapTask' and 'ReduceTask' ask a worker to run the mr-app's Map and Reduce
// functions respectively.
// A 'WaitTask' is sent to the worker as an indication that all tasks in the
// current phase is either in "Running" or in "Finished" state and there are
// no "Ready" tasks to be picked up.
// A 'StopTask' is sent to the worker to indicate that everythin is done and
// the worker should exit.
type TaskType int
const (
	MapTask TaskType = iota
	ReduceTask
	WaitTask
	StopTask
)

// Task info:
//
// Information about a task maintained inside a task-entry by the coordinator
// and also sent to a worker in response to a RequestTask() RPC.
type TaskInfoType struct {
	Taskid int
	Task TaskType
	Files []string
}

// Response to a RequestTask() RPC.
type TaskRequestReply struct {
	TaskInfo TaskInfoType
	NReduce int
}

// Information about a task completion sent from the worker.
type TaskCompleteNotifyArgs struct {
	Taskid int
	Success bool
}



// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
