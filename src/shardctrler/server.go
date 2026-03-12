package shardctrler


import "6.5840/raft"
import "6.5840/labrpc"
import "sync"
import "6.5840/labgob"
import "sort"
import "log"

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type Result struct {
	WrongLeader bool
	Err Err
	Config Config
}

type DuplicateEntry struct {
	SeqNo int
	Result Result
}

type ShardCtrler struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg

	// Your data here.

	configs []Config // indexed by config num
	lastApplied int
	cond *sync.Cond
	duplicateTable map[int64]*DuplicateEntry
	lastestTerm int
}


type Op struct {
	// Your data here.
	Type string
	Shard int
	Servers map[int][]string
	ConfigNum int

	ClientId int64
	SeqNo int
}

func (sc *ShardCtrler) balance(config *Config) {
	shardNum := make(map[int]int)
	for GID, _ := range config.Groups {
		shardNum[GID] = 0
	}
	for _, GID := range config.Shards {
		shardNum[GID]++
	}
	
	GIDs := []int{}
    for k := range config.Groups {
        GIDs = append(GIDs, k)
    }
    sort.Slice(GIDs, func(i, j int) bool {
		if shardNum[GIDs[i]] == shardNum[GIDs[j]] {
			return GIDs[i] < GIDs[j]
		}
        return shardNum[GIDs[i]] > shardNum[GIDs[j]]
    })
	GIDs = append([]int{0}, GIDs[:]...)

	moveShards := []int{}
	dstGIDs := []int{}
	for i, GID := range GIDs {
		var projectedNum int
		if GID == 0 {
			projectedNum = 0
		} else {
			projectedNum = NShards / len(config.Groups)
			if i <= NShards % len(config.Groups) {
				projectedNum++
			}
		}
		diff := shardNum[GID] - projectedNum
		if diff > 0 {
			for i, sGID := range config.Shards {
				if sGID == GID {
					moveShards = append(moveShards, i)
					diff--
					if diff == 0 {
						break
					}
				}
			}			
		} else if diff < 0 {
			for i := 0; i < -diff; i++ {
				dstGIDs = append(dstGIDs, GID)
			}
		}
	}

	if len(moveShards) == len(dstGIDs) {
		for _, shard := range moveShards {
			dstGID := dstGIDs[0]
			dstGIDs = dstGIDs[1:]
			config.Shards[shard] = dstGID
		}
	} else if len(config.Groups) > 0 {
		DPrintf("inconsistent moveShards: %v, dstGIDs: %v\n", moveShards, dstGIDs)
	}
}

func (sc *ShardCtrler) applyInOrder(index int, command interface{}) {
	sc.mu.Lock()
	for sc.lastApplied + 1 < index {
		sc.cond.Wait()
	}
	op := command.(Op)
	_, ok := sc.duplicateTable[op.ClientId]
	if !ok {
		sc.duplicateTable[op.ClientId] = &DuplicateEntry{}
	}
	if op.SeqNo > sc.duplicateTable[op.ClientId].SeqNo {
		sc.duplicateTable[op.ClientId].SeqNo = op.SeqNo
		if op.Type == "Join" {
			result := Result{}
			// copy the last config
			newGroups := make(map[int][]string)
			for GID, servers := range sc.configs[len(sc.configs) - 1].Groups {
				newGroups[GID] = servers
			}

			for GID, servers := range op.Servers {
				_, ok = newGroups[GID]
				if ok {
					result.Err = "GroupAlreadyExist"
					break
				} else {
					newGroups[GID] = servers
				}
			}

			if result.Err == "" {
				newConfig := Config {
					Num: len(sc.configs),
					Shards: sc.configs[len(sc.configs) - 1].Shards,
					Groups: newGroups,
				}
				sc.balance(&newConfig)
				sc.configs = append(sc.configs, newConfig)
			}

			sc.duplicateTable[op.ClientId].Result = result
		} else if op.Type == "Leave" {
			result := Result{}
			// copy the last config
			newGroups := make(map[int][]string)
			for GID, servers := range sc.configs[len(sc.configs) - 1].Groups {
				newGroups[GID] = servers
			}

			for GID, _ := range op.Servers {
				_, ok := newGroups[GID]
				if !ok {
					result.Err = "GroupNotExist"
					break
				} else {
					delete(newGroups, GID)
				}
			}
			if result.Err == "" {
				leavedShards := [NShards]int{}
				for i, GID := range sc.configs[len(sc.configs) - 1].Shards {
					_, ok := op.Servers[GID]
					if ok {
						leavedShards[i] = 0
					} else {
						leavedShards[i] = GID
					}
				}
				newConfig := Config {
					Num: len(sc.configs),
					Shards: leavedShards,
					Groups: newGroups,
				}
				sc.balance(&newConfig)
				sc.configs = append(sc.configs, newConfig)
			}

			sc.duplicateTable[op.ClientId].Result = result
		} else if op.Type == "Move" {
			result := Result{}

			if op.Shard < 0 || op.Shard >= NShards {
				result.Err = "InvalidShard"
			}
			var GID int
			for k := range op.Servers {
				GID = k
				break
			}
			_, ok := sc.configs[len(sc.configs) - 1].Groups[GID]
			if !ok {
				result.Err = "GroupNotExist"
			}

			if result.Err == "" {
				newGroups := make(map[int][]string)
				for GID, servers := range sc.configs[len(sc.configs) - 1].Groups {
					newGroups[GID] = servers
				}	
				newShards := sc.configs[len(sc.configs) - 1].Shards
				newShards[op.Shard]	= GID
				newConfig := Config {
					Num: len(sc.configs),
					Shards: newShards,
					Groups: newGroups,
				}
				sc.configs = append(sc.configs, newConfig)
			}

			sc.duplicateTable[op.ClientId].Result = result
		} else if op.Type == "Query" {
			result := Result{}
			if op.ConfigNum == -1 || op.ConfigNum >= len(sc.configs) {
				result.Config = sc.configs[len(sc.configs) - 1]
			} else if op.ConfigNum >= 0 && op.ConfigNum < len(sc.configs) {
				result.Config = sc.configs[op.ConfigNum]
			} else {
				result.Err = "InvalidConfigNum"
			}
			sc.duplicateTable[op.ClientId].Result = result
		} else {
			sc.duplicateTable[op.ClientId].Result = Result{Err: "InvalidOperation"}
		}
		DPrintf("%v: applyInOrder: %v, %v\n", sc.me, op, sc.configs[len(sc.configs) - 1].Shards)
	}

	sc.lastApplied++
	sc.cond.Broadcast()
	sc.mu.Unlock()
}

func (sc *ShardCtrler) consumer() {
	for m := range sc.applyCh {
		sc.mu.Lock()
		if m.CommandTerm > sc.lastestTerm {
			sc.lastestTerm = m.CommandTerm
			sc.cond.Broadcast()
		}

		if m.CommandIndex <= sc.lastApplied {
			sc.mu.Unlock()
			continue
		}

		if m.Command != nil { // not term indicator
			go sc.applyInOrder(m.CommandIndex, m.Command)
		}
		sc.mu.Unlock()
	}
}

func (sc *ShardCtrler) rpcHandler(command Op, clientId int64, seqNo int) Result {
	var result Result
	sc.mu.Lock()
	_, ok := sc.duplicateTable[clientId]
	if !ok {
		sc.duplicateTable[clientId] = &DuplicateEntry{}
	}
	if seqNo > sc.duplicateTable[clientId].SeqNo {
		sc.mu.Unlock()
		index, term, isLeader := sc.rf.Start(command)
		if !isLeader {
			result.WrongLeader = true
			return result
		}
		sc.mu.Lock()
		for sc.lastApplied < index && sc.lastestTerm <= term {
			sc.cond.Wait()
		}
		entry, ok := sc.duplicateTable[clientId]
		if ok && entry.SeqNo == seqNo {	
			if command.Type == "Query" {
				if command.ConfigNum == -1 || command.ConfigNum >= len(sc.configs) {
					result.Config = sc.configs[len(sc.configs) - 1]
				} else if command.ConfigNum >= 0 && command.ConfigNum < len(sc.configs) {
					result.Config = sc.configs[command.ConfigNum]
				} else {
					result.Err = "InvalidConfigNum"
				}
			}
		} else {
			result.Err = "FailToLog"
			sc.mu.Unlock()
			return result
		}
	} else {
		result = sc.duplicateTable[clientId].Result
	}
	sc.mu.Unlock()
	return result
}


func (sc *ShardCtrler) Join(args *JoinArgs, reply *JoinReply) {
	// Your code here.
	command := Op {
		Type: "Join",
		Servers: args.Servers,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	result := sc.rpcHandler(command, args.ClientId, args.SeqNo)
	reply.WrongLeader = result.WrongLeader
	reply.Err = result.Err
}

func (sc *ShardCtrler) Leave(args *LeaveArgs, reply *LeaveReply) {
	// Your code here.
	servers := make(map[int][]string)
	for _, GID := range args.GIDs {
		servers[GID] = []string{}
	}
	command := Op {
		Type: "Leave",
		Servers: servers,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	result := sc.rpcHandler(command, args.ClientId, args.SeqNo)
	reply.WrongLeader = result.WrongLeader
	reply.Err = result.Err
}

func (sc *ShardCtrler) Move(args *MoveArgs, reply *MoveReply) {
	// Your code here.
	servers := make(map[int][]string)
	servers[args.GID] = []string{}
	command := Op {
		Type: "Move",
		Shard: args.Shard,
		Servers: servers,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	result := sc.rpcHandler(command, args.ClientId, args.SeqNo)
	reply.WrongLeader = result.WrongLeader
	reply.Err = result.Err
}

func (sc *ShardCtrler) Query(args *QueryArgs, reply *QueryReply) {
	// Your code here.
	command := Op {
		Type: "Query",
		ConfigNum: args.Num,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	result := sc.rpcHandler(command, args.ClientId, args.SeqNo)
	reply.WrongLeader = result.WrongLeader
	reply.Err = result.Err
	reply.Config = result.Config
}


// the tester calls Kill() when a ShardCtrler instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
func (sc *ShardCtrler) Kill() {
	sc.rf.Kill()
	// Your code here, if desired.
}

// needed by shardkv tester
func (sc *ShardCtrler) Raft() *raft.Raft {
	return sc.rf
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant shardctrler service.
// me is the index of the current server in servers[].
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister) *ShardCtrler {
	sc := new(ShardCtrler)
	sc.me = me

	sc.configs = make([]Config, 1)
	sc.configs[0].Groups = map[int][]string{}

	labgob.Register(Op{})
	sc.applyCh = make(chan raft.ApplyMsg)
	sc.rf = raft.Make(servers, me, persister, sc.applyCh)

	// Your code here.
	sc.cond = sync.NewCond(&sc.mu)
	sc.duplicateTable = make(map[int64]*DuplicateEntry)

	go sc.consumer()

	return sc
}
