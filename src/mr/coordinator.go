package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"

import "sync"
import "time"

type State int

const (
    Undistributed = iota
    Working
    Done
)

type Coordinator struct {
	// Your definitions here.

	files []string
	nReduce int
	mapStates []State
	reduceStates []State
	mu sync.Mutex
}

// Your code here -- RPC handlers for the worker to call.

func (c *Coordinator) MonitorWorker(taskType string, index int) error {
	time.Sleep(10 * time.Second)
	c.mu.Lock()
	if taskType == "map" && c.mapStates[index] != Done {
		c.mapStates[index] = Undistributed
	}
	if taskType == "reduce" && c.reduceStates[index] != Done {
		c.reduceStates[index] = Undistributed
	}
	c.mu.Unlock()
	return nil
}

func (c *Coordinator) AskTask(args *AskTaskArgs, reply *AskTaskReply) error {
	c.mu.Lock()
	i := 0
	mapDone := true
	reduceDone := true
	for ; i < len(c.files); i++ {
		if c.mapStates[i] == Undistributed {
			c.mapStates[i] = Working
			c.mu.Unlock()

			reply.TaskType = "map"
			reply.MapFile = c.files[i]
			reply.FileId = i
			reply.NReduce = c.nReduce
			
			break
		} else if c.mapStates[i] == Working {
			mapDone = false
		}
	}
	if i < len(c.files) {
		go c.MonitorWorker("map", i)
		return nil
	}

	if mapDone {
		for i = 0; i < c.nReduce; i++ {
			if c.reduceStates[i] == Undistributed {				
				c.reduceStates[i] = Working
				c.mu.Unlock()

				reply.TaskType = "reduce"
				reply.ReduceBucket = i
				reply.FileNum = len(c.files)

				break
			} else if c.reduceStates[i] == Working {
				reduceDone = false
			}
		}
		if i < c.nReduce {
			go c.MonitorWorker("reduce", i)
			return nil
		}
	}

	c.mu.Unlock()
	if mapDone && reduceDone {
		reply.TaskType = "exit"		
	} else {
		reply.TaskType = "waiting"
	}
	return nil
}

func (c *Coordinator) Report(args *ReportArgs, reply *ReportReply) error {
	c.mu.Lock()
	if args.TaskType == "map" {
		c.mapStates[args.Index] = Done
	}
	if args.TaskType == "reduce" {
		c.reduceStates[args.Index] = Done
	}
	c.mu.Unlock()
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

	ret = true
	c.mu.Lock()
	for i := 0; i < c.nReduce; i++ {
		if c.reduceStates[i] != Done {
			ret = false
			break
		}
	}
	c.mu.Unlock()

	return ret
}

//
// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
//
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.

	c.files = files
	c.nReduce = nReduce
	c.mapStates = make([]State, len(files))
	c.reduceStates = make([]State, nReduce)
	c.mu = sync.Mutex{}

	c.server()
	return &c
}
