package mr

import "strconv"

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

// TaskType tells a worker what kind of work (if any) it's being handed.
type TaskType int

const (
	MapTask    TaskType = iota
	ReduceTask          // do a reduce task
	WaitTask            // nothing ready yet, but job isn't done - poll again
	ExitTask            // whole job is done, worker should terminate
)

// TaskState is the coordinator's internal view of one task's progress.
// Workers never see this - only TaskType crosses the RPC boundary.
type TaskState int

const (
	Idle TaskState = iota
	InProgress
	Completed
)

// RequestTask: worker asks the coordinator "what should I do next?"
type RequestTaskArgs struct {
	WorkerID int
}

type RequestTaskReply struct {
	TaskType  TaskType
	TaskID    int
	InputFile string // only set for MapTask
	NReduce   int
	NMap      int
}

// ReportTask: worker tells the coordinator "I finished task X"
type ReportTaskArgs struct {
	WorkerID int
	TaskType TaskType
	TaskID   int
}

type ReportTaskReply struct {
}

// IntermediateFileName returns the name of the file a map task writes
// for a given reduce bucket: mr-<mapID>-<reduceID>
func IntermediateFileName(mapID int, reduceID int) string {
	return "mr-" + strconv.Itoa(mapID) + "-" + strconv.Itoa(reduceID)
}

// OutputFileName returns the final output file name for a reduce task.
func OutputFileName(reduceID int) string {
	return "mr-out-" + strconv.Itoa(reduceID)
}

