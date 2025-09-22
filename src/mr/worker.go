package mr

import "encoding/json"
import "fmt"
import "os"
import "log"
import "io/ioutil"
import "hash/fnv"
import "math/rand"
import "net/rpc"
import "sort"
import "time"


//
// Map functions return a slice of KeyValue.
//
type KeyValue struct {
	Key   string
	Value string
}

// Input to a reduce function is a slice of key and a list of values.
type KeyVlist struct {
	Key   string
	Vlist []string
}

// for sorting by key.
type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// for sorting a KeyVlist slice by key.
type ByKvlKey []KeyVlist

// for sorting a KeyVlist slice by key.
func (a ByKvlKey) Len() int           { return len(a) }
func (a ByKvlKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKvlKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

//
// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
//
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// Make a NotifyTaskComplete RPC call to the Coordinator.
func notifyTaskCompletion(taskid int, success bool) {
	dummy := Dummy{}
	notif := TaskCompleteNotifyArgs {
		Taskid : taskid,
		Success : success,
	}
	call("Coordinator.NotifyTaskComplete", &notif, &dummy)
}

// Handles a single Map task.
// Reads the content of each input file in the task's file list, calls mr-app's
// "mapf" with the content, accumulates the KV-s returned by mapf into an
// intermediate slice of KeyValue-s. Maps each key from the intermediate slice
// to a specific reduce task and outputs the key and the corresponding list of
// values encoded in json to an output file targeted from this worker to the
// specific reduce task.
func HandleMap(workerId uint32, reply *TaskRequestReply,
		mapf func(string, string) []KeyValue) bool {
	ofiles := make([] *os.File, reply.NReduce)
	oencoders := make([] *json.Encoder, reply.NReduce)
	kvls := make([] []KeyVlist, reply.NReduce)
	var err error

	defer func() {
		// Atomic rename of temporary files to map output files.
		for i := 0; i < reply.NReduce; i++ {
			if ofiles[i] != nil {
				ofiles[i].Close()
				tmpfname := fmt.Sprintf("map-tmp-%v-%d-%d",
							workerId,
							reply.TaskInfo.Taskid,
							i)
				ofname := fmt.Sprintf("map-out-%d-%d",
							reply.TaskInfo.Taskid,
							i)
				os.Rename(tmpfname, ofname)
			}
		}
	} ()

	// Create json encoders for each output file.
	for ofi := 0; ofi < reply.NReduce; ofi++ {
		ofilename := fmt.Sprintf("map-tmp-%v-%d-%d",
					 workerId,
					 reply.TaskInfo.Taskid,
					 ofi)
		//log.Printf("Output to file: %v\n", ofilename)
		ofiles[ofi], err = os.Create(ofilename)
		if err != nil {
			log.Printf("cannot create %v", ofilename)
			return false
		}
		oencoders[ofi] = json.NewEncoder(ofiles[ofi])
	}

	// Call "mapf" for each input file and accumulate the results in
	// "intermediate".
	intermediate := []KeyValue{}
	for i := 0; i < len(reply.TaskInfo.Files); i++ {
		filename := reply.TaskInfo.Files[i]
		file, err := os.Open(filename)
		if err != nil {
			log.Printf("cannot open %v", filename)
			return false
		}
		content, err := ioutil.ReadAll(file)
		if err != nil {
			log.Printf("cannot read %v", filename)
			return false
		}
		file.Close()
		kva := mapf(filename, string(content))
		intermediate = append(intermediate, kva...)
		//log.Printf("Processed: %v\n", filename)
	}

	// Sort intermediate KVs to have the same keys appear contiguously.
	sort.Sort(ByKey(intermediate))

	//
	// Map each distinct key in intermediate[] to a reduce bucket,
	// and store the key and list of vaules corresponding to the key to
	// bucket output file, enocded in json.
	//
	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) &&
		    intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		kvl := KeyVlist {
			Key : intermediate[i].Key,
			Vlist : values,
		}
		obucket := ihash(kvl.Key) % reply.NReduce
		kvls[obucket] = append(kvls[obucket], kvl)

		i = j
	}
	for i := 0 ; i < reply.NReduce; i++ {
		oencoders[i].Encode(kvls[i])
	}
	//log.Printf("Handled map task: %v\n", reply.TaskInfo.Taskid)
	return true
}

// Handles a single Reduce task.
// Reads and decodes json encoded data from all output files from different map
// workers targeted to this reduce task, accumulates the list of values for the
// same key from different files into an intermediate slice of KeyVlist, calls
// mr-app's "reducef" with the key and its corresponding value list and writes
// the result to an output file.
func HandleReduce(workerId uint32, reply *TaskRequestReply,
		  reducef func(string, []string) string) bool {
	tmpfname := fmt.Sprintf("reduce-tmp-%v-%d", workerId,
				reply.TaskInfo.Taskid)

	var ofile *os.File
	var err error
	defer func() {
		// Atomic rename from temp file to output file.
		if ofile != nil {
			ofile.Close()
			ofname := fmt.Sprintf("mr-out-%d",
					      reply.TaskInfo.Taskid)
			os.Rename(tmpfname, ofname)
		}
	} ()

	ofile, err = os.Create(tmpfname)
	if err != nil {
		log.Printf("cannot create %v", tmpfname)
		return false
	}

	// Decode the input joson files and accumulate the results in an
	// intermediate slice of KVlist.
	intermediate := []KeyVlist{}
	for i := 0; i < len(reply.TaskInfo.Files); i++ {
		filename := reply.TaskInfo.Files[i]
		file, err := os.Open(filename)
		if err != nil {
			log.Printf("cannot open %v", filename)
			return false
		}
		dec := json.NewDecoder(file)
		for {
			var kvl []KeyVlist
			if err := dec.Decode(&kvl); err != nil {
				break
			}
			intermediate = append(intermediate, kvl...)
		}
		file.Close()
	}

	// Sort the intermedite KVlist slice so that the same keys appear
	// contiguously.
	sort.Sort(ByKvlKey(intermediate))

	//
	// Call mr-app's Reduce on each distinct key in intermediate[],
	// and print the result to the output file.
	//
	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) &&
		    intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Vlist...)
		}
		output := reducef(intermediate[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)

		i = j
	}

	//log.Printf("Handled reduce task: %v\n", reply.TaskInfo.Taskid)
	return true
}

//
// main/mrworker.go calls this function.
//
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
	rand.Seed(time.Now().UnixNano())
	workerId := rand.Uint32()

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()
	dummy := Dummy{}

	// Keep requesting tasks from the coordinator and executing them
	// till the coordinator is unreachable or it responds with a StopTask
	// indicating all tasks are complete.
	for {
		var reply TaskRequestReply
		ok := call("Coordinator.RequestTask", &dummy, &reply)
		if !ok {
			log.Printf("call failed!\n")
			return
		}

		switch reply.TaskInfo.Task {
		case MapTask:
			success := HandleMap(workerId, &reply, mapf)
			notifyTaskCompletion(reply.TaskInfo.Taskid, success)
		case ReduceTask:
			success := HandleReduce(workerId, &reply, reducef)
			notifyTaskCompletion(reply.TaskInfo.Taskid, success)
		case WaitTask:
			//fmt.Println("Waiting ...")
			time.Sleep(500 * time.Millisecond)
		case StopTask:
			//fmt.Println("All Tasks Complete!")
			return
		}
	}
}

//
// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
//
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

//
// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
//
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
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
