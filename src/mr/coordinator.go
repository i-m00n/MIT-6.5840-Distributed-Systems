package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

// crashTimeout is how long the coordinator waits for an in-progress task
// before assuming the worker died and handing the task to someone else.
const crashTimeout = 10 * time.Second

type taskMetaData struct {
	state     TaskState
	startTime time.Time
}

type Coordinator struct {
	// Your definitions here.
	mu          sync.Mutex
	files       []string
	nReduce     int
	mapTasks    []taskMetaData
	reduceTasks []taskMetaData
	mapDone     bool
	allDone     bool
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// RequestTask is called by a worker to ask what it should do next.
func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.allDone {
		reply.TaskType = ExitTask
		return nil
	}

	if !c.mapDone {
		if i := assignableTask(c.mapTasks); i >= 0 {
			reply.TaskType = MapTask
			reply.TaskID = i
			reply.InputFile = c.files[i]
			reply.NReduce = c.nReduce
			reply.NMap = len(c.files)
			return nil
		}
		if !allCompleted(c.mapTasks) {
			reply.TaskType = WaitTask
			return nil
		}
		c.mapDone = true
	}

	if i := assignableTask(c.reduceTasks); i >= 0 {
		reply.TaskType = ReduceTask
		reply.TaskID = i
		reply.NReduce = c.nReduce
		reply.NMap = len(c.files)
		return nil
	}

	if !allCompleted(c.reduceTasks) {
		reply.TaskType = WaitTask
		return nil
	}

	c.allDone = true
	reply.TaskType = ExitTask
	return nil
}

// ReportTask is called by a worker when it finishes a task.
func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	tasks := c.mapTasks
	if args.TaskType == ReduceTask {
		tasks = c.reduceTasks
	}
	if args.TaskID >= 0 && args.TaskID < len(tasks) && tasks[args.TaskID].state == InProgress {
		tasks[args.TaskID].state = Completed
	}
	return nil
}

// assignableTask scans tasks for one that's idle, or in-progress but stuck
// past crashTimeout, marks it InProgress with a fresh startTime, and returns
// its index. Returns -1 if nothing is assignable right now. Caller must hold c.mu.
func assignableTask(tasks []taskMetaData) int {
	for i := range tasks {
		if tasks[i].state == Idle || (tasks[i].state == InProgress && time.Since(tasks[i].startTime) > crashTimeout) {
			tasks[i].state = InProgress
			tasks[i].startTime = time.Now()
			return i
		}
	}
	return -1
}

func allCompleted(tasks []taskMetaData) bool {
	for i := range tasks {
		if tasks[i].state != Completed {
			return false
		}
	}
	return true
}


// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.allDone
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{
		files:       files,
		nReduce:     nReduce,
		mapTasks:    make([]taskMetaData, len(files)),
		reduceTasks: make([]taskMetaData, nReduce),
	}

	c.server(sockname)
	return &c
}
