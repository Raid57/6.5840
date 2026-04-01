package mr

import (
	"fmt"
	"log"
)
import "net"
import "os"
import "net/rpc"
import "net/http"

type Coordinator struct {
	// Your definitions here.
	// channel which hold uncompleted task
	JobChannelMap    chan *Job
	JobChannelReduce chan *Job
	ReducerNum       int
	MapNum           int
	//CoordinatorCondition Condition
	uniqueJobId int
	//jobMetaHolder        JobMetaHolder
}

// Your code here -- RPC handlers for the worker to call.
func (c *Coordinator) Distribute(args *JobArgs, reply *JobReply) error {
	fmt.Println("Coordinator receives a job requesting from worker")
	reply.Job = <-c.JobChannelMap
	fmt.Printf("Coordinator assigned a job:%s", reply.Job.JobId)
	return nil
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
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
	ret := false

	// Your code here.

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.ReducerNum = nReduce
	c.MapNum = len(files)
	// Initialize channels with buffer to prevent blocking
	c.JobChannelMap = make(chan *Job, len(files))
	c.JobChannelReduce = make(chan *Job, nReduce)
	go c.makeMapJobs(files)
	c.server(sockname)
	return &c
}

func (c *Coordinator) generateJobId() int {
	c.uniqueJobId++
	return c.uniqueJobId
}

func (c *Coordinator) makeMapJobs(files []string) {
	for _, v := range files {
		id := c.generateJobId()
		//fmt.Println("making map job :", id)
		job := Job{
			JobType:    MAP,
			InputFile:  []string{v},
			JobId:      id,
			ReducerNum: c.ReducerNum,
		}

		//这下面暂时不需要
		//jobMetaINfo := JobMetaInfo{
		//	condition: JobWaiting,
		//	JobPtr:    &job,
		//}
		//c.jobMetaHolder.putJob(&jobMetaINfo)
		//这上面暂时不需要
		fmt.Printf("making map job: %#v\n", job)
		c.JobChannelMap <- &job
	}

	fmt.Println("successfully make map jobs :", len(files))
	//c.jobMetaHolder.checkJobDone()
}
