package kvraft

import (
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raft"
	"log"
	"sync"
	"sync/atomic"
	"bytes"
)

const Debug = true

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}


type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
	Type string
	Key string
	Value string

	ClientId int64
	SeqNo int
}

type DuplicateEntry struct {
	SeqNo int
	Result interface{}
}

type KVServer struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    int32 // set by Kill()

	maxraftstate int // snapshot if log grows this big

	// Your definitions here.
	lastApplied int
	data map[string]string
	cond *sync.Cond
	duplicateTable map[int64]*DuplicateEntry
	lastestTerm int

	persister *raft.Persister 
}

type SnapshotData struct {
	Data map[string]string
	DuplicateTable map[int64]*DuplicateEntry
}

func (kv *KVServer) applyInOrder(index int, command interface{}) {
	kv.mu.Lock()
	for kv.lastApplied + 1 < index {
		kv.cond.Wait()
	}
	op := command.(Op)
	_, ok := kv.duplicateTable[op.ClientId]
	if !ok {
		kv.duplicateTable[op.ClientId] = &DuplicateEntry{}
	}
	if op.SeqNo > kv.duplicateTable[op.ClientId].SeqNo {
		kv.duplicateTable[op.ClientId].SeqNo = op.SeqNo
		if op.Type == "Put" {
			kv.data[op.Key] = op.Value
			kv.duplicateTable[op.ClientId].Result = PutAppendReply{}
		} else if op.Type == "Append" {
			_, ok := kv.data[op.Key]
			if !ok {
				kv.data[op.Key] = op.Value
			} else {
				kv.data[op.Key] += op.Value
			}	
			kv.duplicateTable[op.ClientId].Result = PutAppendReply{}
		} else {
			reply := GetReply{}
			value, ok := kv.data[op.Key]
			if !ok {
				reply.Err = "KeyNotExist"
			} else {
				reply.Value = value
			}
			kv.duplicateTable[op.ClientId].Result = reply
		}				
	}

	if kv.maxraftstate != -1 && kv.persister.RaftStateSize() > kv.maxraftstate {
		w := new(bytes.Buffer)
		e := labgob.NewEncoder(w)
		e.Encode(SnapshotData {
			Data: kv.data,
			DuplicateTable: kv.duplicateTable,
		})

		kv.rf.Snapshot(index, w.Bytes())
	}

	kv.lastApplied++
	kv.cond.Broadcast()
	kv.mu.Unlock()
}

func (kv *KVServer) getSnapshotData(snapshot []byte) SnapshotData {
	r := bytes.NewBuffer(snapshot)
	d := labgob.NewDecoder(r)
	var snapshotData SnapshotData
	if d.Decode(&snapshotData) != nil {
		DPrintf("snapshot data invalid\n")
	}
	return snapshotData
}

func (kv *KVServer) consumer() {
	for m := range kv.applyCh {
		kv.mu.Lock()

		if m.SnapshotValid {
			if m.SnapshotTerm > kv.lastestTerm {
				kv.lastestTerm = m.SnapshotTerm
				kv.cond.Broadcast()
			}

			if m.SnapshotIndex <= kv.lastApplied {
				kv.mu.Unlock()
				continue
			}

			snapshotData := kv.getSnapshotData(m.Snapshot)
			kv.data = snapshotData.Data
			kv.duplicateTable = snapshotData.DuplicateTable

			kv.lastApplied = m.SnapshotIndex
			kv.cond.Broadcast()
		} else {
			if m.CommandTerm > kv.lastestTerm {
				kv.lastestTerm = m.CommandTerm
				kv.cond.Broadcast()
			}

			if m.CommandIndex <= kv.lastApplied {
				kv.mu.Unlock()
				continue
			}

			if m.Command != nil { // not term indicator
				go kv.applyInOrder(m.CommandIndex, m.Command)
			}
		}
		kv.mu.Unlock()
	}
}

func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	// Your code here.
	command := Op {
		Type: "Get",
		Key: args.Key,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	kv.mu.Lock()
	_, ok := kv.duplicateTable[args.ClientId]
	if !ok {
		kv.duplicateTable[args.ClientId] = &DuplicateEntry{}
	}
	if args.SeqNo > kv.duplicateTable[args.ClientId].SeqNo {
		kv.mu.Unlock()
		index, term, isLeader := kv.rf.Start(command)
		if !isLeader {
			reply.Err = "NotLeader"
			return
		}
		kv.mu.Lock()
		for kv.lastApplied < index && kv.lastestTerm <= term {
			kv.cond.Wait()
		}
		entry, ok := kv.duplicateTable[args.ClientId]
		if ok && entry.SeqNo == args.SeqNo {
			value, ok := kv.data[args.Key]
			if !ok {
				reply.Err = "KeyNotExist"
			} else {
				reply.Value = value
			}		
		} else {
			reply.Err = "FailToLog"
			kv.mu.Unlock()
			return
		}
	} else {
		*reply = kv.duplicateTable[args.ClientId].Result.(GetReply)
	}
	kv.mu.Unlock()	
}

func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	// Your code here.
	command := Op {
		Type: args.Op,
		Key: args.Key,
		Value: args.Value,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	kv.mu.Lock()
	_, ok := kv.duplicateTable[args.ClientId]
	if !ok {
		kv.duplicateTable[args.ClientId] = &DuplicateEntry{}
	}
	if args.SeqNo > kv.duplicateTable[args.ClientId].SeqNo {
		kv.mu.Unlock()
		index, term, isLeader := kv.rf.Start(command)
		if !isLeader {
			reply.Err = "NotLeader"
			return
		}
		kv.mu.Lock()
		for kv.lastApplied < index && kv.lastestTerm <= term {
			kv.cond.Wait()
		}
		entry, ok := kv.duplicateTable[args.ClientId]
		if ok && entry.SeqNo == args.SeqNo {
		} else {
			reply.Err = "FailToLog"
		}
	} else {
		*reply = kv.duplicateTable[args.ClientId].Result.(PutAppendReply)	
	}
	kv.mu.Unlock()
}

// the tester calls Kill() when a KVServer instance won't
// be needed again. for your convenience, we supply
// code to set rf.dead (without needing a lock),
// and a killed() method to test rf.dead in
// long-running loops. you can also add your own
// code to Kill(). you're not required to do anything
// about this, but it may be convenient (for example)
// to suppress debug output from a Kill()ed instance.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
	// Your code here, if desired.
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
// me is the index of the current server in servers[].
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// the k/v server should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
// StartKVServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int) *KVServer {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(Op{})

	kv := new(KVServer)
	kv.me = me
	kv.maxraftstate = maxraftstate

	// You may need initialization code here.

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)
	kv.persister = persister

	// You may need initialization code here.
	kv.data = make(map[string]string)
	kv.cond = sync.NewCond(&kv.mu)
	kv.duplicateTable = make(map[int64]*DuplicateEntry)

	labgob.Register(GetReply{})
	labgob.Register(PutAppendReply{})
    labgob.Register(&DuplicateEntry{})
    labgob.Register(SnapshotData{})
	
	go kv.consumer()

	return kv
}
