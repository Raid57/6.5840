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

type JobArgs struct {
	NeedJob bool
}

type JobReply struct {
	Job *Job
}

// 1. 定义底层类型为 string
type JobType string

func (j JobType) String() string {
	return string(j)
}

const (
	MAP    JobType = "MAP"
	REDUCE JobType = "REDUCE"
)

type Job struct {
	JobType    JobType
	InputFile  []string
	JobId      int
	ReducerNum int
}

// Add your RPC definitions here.
