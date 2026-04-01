package mr

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
)
import "log"
import "net/rpc"
import "hash/fnv"
import "os"

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	// Your worker implementation here.
	job := RequestJob()
	intermediate := []KeyValue{}
	if job != nil {
		if job.JobType == MAP {
			// 收集所有 kv 对
			for _, filename := range job.InputFile {
				openfile, err := os.Open(filename)
				if err != nil {
					log.Fatalf("cannot open %v", filename)
				}
				content, err := io.ReadAll(openfile)
				if err != nil {
					log.Fatalf("cannot read %v", filename)
				}
				kvPairs := mapf(filename, string(content))
				intermediate = append(intermediate, kvPairs...)
			}

			// 按 key 排序
			sort.Slice(intermediate, func(i, j int) bool {
				return intermediate[i].Key < intermediate[j].Key
			})

			// 按 reduce 任务分区，创建文件句柄
			files := make(map[int]*os.File)
			encoders := make(map[int]*json.Encoder)
			for r := 0; r < job.ReducerNum; r++ {
				oname := fmt.Sprintf("mr-%d-%d", job.JobId, r)
				ofile, err := os.Create(oname)
				if err != nil {
					log.Fatalf("cannot create %v: %v", oname, err)
				}
				files[r] = ofile
				encoders[r] = json.NewEncoder(ofile)
			}

			// 将每个 kv 对写入对应的分区文件
			for _, kv := range intermediate {
				r := ihash(kv.Key) % job.ReducerNum
				err := encoders[r].Encode(&kv)
				if err != nil {
					log.Fatalf("cannot encode kv: %v", err)
				}
			}

			// 关闭所有文件
			for _, ofile := range files {
				ofile.Close()
			}

			fmt.Printf("Map worker %d: wrote %d kv pairs to %d partitions\n",
				job.JobId, len(intermediate), job.ReducerNum)
		}
	}

	// uncomment to send the Example RPC to the coordinator.
	//CallExample()

}

func RequestJob() *Job {
	args := JobArgs{}
	args.NeedJob = true
	reply := JobReply{}
	fmt.Println("Worker is requesting job")
	ok := call("Coordinator.Distribute", &args, &reply)
	if ok {
		fmt.Printf("worker get a Job %#v\n", reply.Job)
		return reply.Job
	} else {
		fmt.Printf("call failed!\n")
		return nil
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
//func CallExample() {
//
//	// declare an argument structure.
//	args := ExampleArgs{}
//
//	// fill in the argument(s).
//	args.X = 99
//
//	// declare a reply structure.
//	reply := ExampleReply{}
//
//	// send the RPC request, wait for the reply.
//	// the "Coordinator.Example" tells the
//	// receiving server that we'd like to call
//	// the Example() method of struct Coordinator.
//	ok := call("Coordinator.Example", &args, &reply)
//	if ok {
//		// reply.Y should be 100.
//		fmt.Printf("reply.Y %v\n", reply.Y)
//	} else {
//		fmt.Printf("call failed!\n")
//	}
//}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
