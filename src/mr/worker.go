package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// ByKey sorts KeyValue slices by key, needed before grouping in reduce.
type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// pollInterval is how long a worker sleeps before re-polling after a WaitTask.
const pollInterval = 200 * time.Millisecond

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	for {
		reply, ok := callRequestTask()
		if !ok {
			// coordinator is unreachable (likely already exited) - nothing left to do
			return
		}

		switch reply.TaskType {
		case MapTask:
			if err := executeMapTask(reply, mapf); err != nil {
				log.Printf("%d: map task %d failed: %v", os.Getpid(), reply.TaskID, err)
				return
			}
			callReportTask(MapTask, reply.TaskID)
		case ReduceTask:
			if err := executeReduceTask(reply, reducef); err != nil {
				log.Printf("%d: reduce task %d failed: %v", os.Getpid(), reply.TaskID, err)
				return
			}
			callReportTask(ReduceTask, reply.TaskID)
		case WaitTask:
			time.Sleep(pollInterval)
		case ExitTask:
			return
		}
	}
}

func callRequestTask() (*RequestTaskReply, bool) {
	args := RequestTaskArgs{WorkerID: os.Getpid()}
	reply := RequestTaskReply{}
	ok := call("Coordinator.RequestTask", &args, &reply)
	return &reply, ok
}

func callReportTask(taskType TaskType, taskID int) {
	args := ReportTaskArgs{WorkerID: os.Getpid(), TaskType: taskType, TaskID: taskID}
	reply := ReportTaskReply{}
	call("Coordinator.ReportTask", &args, &reply)
}

// executeMapTask reads the task's input file, runs mapf, partitions the
// resulting key/value pairs into NReduce buckets by ihash(key), and writes
// each bucket to its intermediate file.
func executeMapTask(reply *RequestTaskReply, mapf func(string, string) []KeyValue) error {
	content, err := os.ReadFile(reply.InputFile)
	if err != nil {
		return fmt.Errorf("read %s: %w", reply.InputFile, err)
	}

	kva := mapf(reply.InputFile, string(content))

	buckets := make([][]KeyValue, reply.NReduce)
	for _, kv := range kva {
		r := ihash(kv.Key) % reply.NReduce
		buckets[r] = append(buckets[r], kv)
	}

	for r, bucket := range buckets {
		if err := writeIntermediateFile(reply.TaskID, r, bucket); err != nil {
			return err
		}
	}
	return nil
}

// writeIntermediateFile writes kva as JSON lines, via a temp file + atomic
// rename, so a crash mid-write never leaves a reduce task reading a partial file.
func writeIntermediateFile(mapID, reduceID int, kva []KeyValue) error {
	tmp, err := os.CreateTemp(".", "mr-tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	enc := json.NewEncoder(tmp)
	for _, kv := range kva {
		if err := enc.Encode(&kv); err != nil {
			tmp.Close()
			return fmt.Errorf("encode kv: %w", err)
		}
	}
	tmp.Close()
	return os.Rename(tmp.Name(), IntermediateFileName(mapID, reduceID))
}

// executeReduceTask reads this reduce bucket's slice of every map task's
// output, groups by key, runs reducef once per key, and writes mr-out-<i>.
func executeReduceTask(reply *RequestTaskReply, reducef func(string, []string) string) error {
	var kva []KeyValue
	for m := 0; m < reply.NMap; m++ {
		if err := readIntermediateFile(m, reply.TaskID, &kva); err != nil {
			return err
		}
	}

	sort.Sort(ByKey(kva))

	tmp, err := os.CreateTemp(".", "mr-out-tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}

	for i := 0; i < len(kva); {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := make([]string, 0, j-i)
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		fmt.Fprintf(tmp, "%v %v\n", kva[i].Key, reducef(kva[i].Key, values))
		i = j
	}
	tmp.Close()

	return os.Rename(tmp.Name(), OutputFileName(reply.TaskID))
}

func readIntermediateFile(mapID, reduceID int, kva *[]KeyValue) error {
	iname := IntermediateFileName(mapID, reduceID)
	file, err := os.Open(iname)
	if err != nil {
		// map task mapID may have produced an empty bucket - nothing to read
		return nil
	}
	defer file.Close()

	dec := json.NewDecoder(file)
	for {
		var kv KeyValue
		if err := dec.Decode(&kv); err == io.EOF {
			return nil
		} else if err != nil {
			return fmt.Errorf("decode %s: %w", iname, err)
		}
		*kva = append(*kva, kv)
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
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		return false
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	return err == nil
}
