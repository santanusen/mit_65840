package mr

import "container/list"
import "fmt"
import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "sync"
import "time"

// Task status:
//
// Tasks beging in the "Ready" state.
// Once a task is sent to a worker, it moves to "Running" state.
// After a worker calls NotifyTaskComplete, the task moves to "Finished" state. 
// If a task does not finish within timeout, it moves back to "Ready" state.
type TaskStatusEnum int
const (
	Ready TaskStatusEnum = iota
	Running
	Finished
)

// Data associated with a single task entry maintained inside the task-list.
type TaskEntry struct {
	Tinfo  TaskInfoType
	Status TaskStatusEnum
	Tstamp time.Time
}

type Coordinator struct {
	// Your definitions here.
	flist []string
	numReduce int
	taskPhase TaskType
	taskList []TaskEntry
	readyQ *list.List
	nPending int
	mu sync.Mutex
}

// Set up the coordinator for the map phase.
// Add a MapTask in the task-list for each file in the input file list.
// Mark each task state as "Ready" and add its task-id to the ready queue.
func (c *Coordinator) enterMapPhase() {
	//fmt.Println("Entering map phase ...")
	c.taskPhase = MapTask
	c.readyQ = list.New()
	c.nPending = len(c.flist)

	for i := 0; i < len(c.flist); i++ {
		tinfo := TaskInfoType {
			Taskid : i,
			Task : MapTask,
			Files : []string{c.flist[i]},
		}
		task := TaskEntry {
			Tinfo : tinfo,
			Status : Ready,
			Tstamp : time.Now(),
		}
		c.taskList = append(c.taskList, task)
		c.readyQ.PushBack(i)
	}
}

// Set up the coordinator for the reduce phase.
// Add numReduce ReduceTask-s in the task-list with the list of output files
// from the map phase targeted to the particular reduce task.
// Mark each task state as "Ready" and add its task-id to the ready queue.
func (c *Coordinator) enterReducePhase() {
	//fmt.Println("Entering reduce phase ...")
	c.taskPhase = ReduceTask
	c.taskList = []TaskEntry{}
	c.readyQ = list.New()
	c.nPending = c.numReduce

	for i := 0; i < c.numReduce; i++ {
		tinfo := TaskInfoType {
			Taskid : i,
			Task : ReduceTask,
			Files : []string{},
		}

		for j := 0; j < len(c.flist); j++ {
			tinfo.Files = append(tinfo.Files,
					fmt.Sprintf("map-out-%d-%d", j, i))
		}

		task := TaskEntry {
			Tinfo : tinfo,
			Status : Ready,
			Tstamp : time.Now(),
		}
		c.taskList = append(c.taskList, task)
		c.readyQ.PushBack(i)
	}
}

// Your code here -- RPC handlers for the worker to call.

// RPC for workers to request a task. If the coordinator is in the MapTask or
// ReduceTask phase, it picks up the first task from the ready queue and retuns
// it. If there are no tasks present in the ready queue, it asks the worker to
// wait by sending a WaitTask. If the coordinator is in StopTask phase, it asks
// the requesting worker to exit by sending a StopTask.
func (c *Coordinator) RequestTask(_ *Dummy, reply *TaskRequestReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch c.taskPhase {
	case MapTask, ReduceTask:
		if c.readyQ.Len() == 0 {
			reply.TaskInfo.Taskid = 0
			reply.TaskInfo.Files = []string{}
			reply.NReduce = 0
			reply.TaskInfo.Task = WaitTask
		} else {
			e := c.readyQ.Front()
			tid := c.readyQ.Remove(e).(int)
			reply.TaskInfo = c.taskList[tid].Tinfo
			reply.NReduce = c.numReduce
			c.taskList[tid].Status = Running
			c.taskList[tid].Tstamp = time.Now()
		}
	case StopTask:
		reply.TaskInfo.Taskid = 0
		reply.TaskInfo.Files = []string{}
		reply.NReduce = 0
		reply.TaskInfo.Task = StopTask
	}

	return nil
}

// Task monitoring thread. Runs every 500ms. Checks if a task has been in
// the "Running" state for more than 10 seconds. If so, it restarts the task
// by putting it back to the ready queue and changing its state to "Ready". 
func (c *Coordinator) TaskMonitor() {
	monitor := true
	for monitor == true {
		time.Sleep(500 * time.Millisecond)
		c.mu.Lock()
		if c.taskPhase == StopTask {
			monitor = false
		} else {
			for tid := 0; tid < len(c.taskList); tid++ {
				if c.taskList[tid].Status == Running &&
				   time.Since(c.taskList[tid].Tstamp) >=
				   (10 * time.Second) {
					   c.taskList[tid].Status = Ready
					   c.readyQ.PushBack(tid)
					   log.Printf("Restarting task:%v:%v\n",
					   	c.taskPhase, tid)
				}
			}
		}

		c.mu.Unlock()
	}
}

// RPC to notify completion of a task. Changes the task state to "Finished".
// Decrements the number of pending tasks (tasks not in "Finished" state yet).
// If the number of pending tasks reaches 0, it advances the coordinator to
// the next phase.
func (c *Coordinator) NotifyTaskComplete(args *TaskCompleteNotifyArgs,
					 _ *Dummy) error {
	//fmt.Printf("Task: %v, success: %v\n", args.Taskid, args.Success)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.taskList[args.Taskid].Status != Finished {
		c.taskList[args.Taskid].Status = Finished
		c.taskList[args.Taskid].Tstamp = time.Now()
		c.nPending--
		if c.nPending == 0 {
			if c.taskPhase == MapTask {
				c.enterReducePhase()
			} else if  c.taskPhase == ReduceTask {
				c.taskPhase = StopTask
			}
		}
	}
	return nil
}


//
// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
//
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}


//
// start a thread that listens for RPCs from worker.go
//
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}


//
// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
//
func (c *Coordinator) Done() bool {
	ret := false

	// Your code here.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.taskPhase == StopTask {
		ret = true
	}

	return ret
}

//
// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
//
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator {
		flist : files,
		numReduce : nReduce,
	}

	// Your code here.
	c.enterMapPhase()
	go c.TaskMonitor()

	c.server()
	return &c
}
