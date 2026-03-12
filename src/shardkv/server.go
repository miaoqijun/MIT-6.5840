package shardkv


import "6.5840/labrpc"
import "6.5840/raft"
import "sync"
import "6.5840/labgob"
import "6.5840/shardctrler"
import "time"
import "log"
import "bytes"
import "sync/atomic"

const Debug = false

func (kv *ShardKV) DPrintf(format string, a ...interface{}) (n int, err error) {
	if !kv.killed() && Debug {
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

	Shards []int
	ConfigNum int
	ShardData map[string]string
	NextConfig shardctrler.Config
	DuplicateTable map[int64]DuplicateEntry
}

type DuplicateEntry struct {
	SeqNo int
	Err Err
	Value string
}

type ShardState struct {
	Available bool
	LatestConfigNum int
}

type LogEntry struct {
	ClientId int64
	SeqNo int
	Err Err
	Value string
}

type ShardKV struct {
	mu           sync.Mutex
	me           int
	rf           *raft.Raft
	applyCh      chan raft.ApplyMsg
	make_end     func(string) *labrpc.ClientEnd
	gid          int
	ctrlers      []*labrpc.ClientEnd
	maxraftstate int // snapshot if log grows this big

	// Your definitions here.						
	lastApplied int
	data map[string]string
	shardStates [shardctrler.NShards]ShardState
	shardLocal [shardctrler.NShards]bool
	cond *sync.Cond
	duplicateTable [shardctrler.NShards + 1]map[int64]DuplicateEntry
	lastestTerm int

	persister *raft.Persister

	mck *shardctrler.Clerk
	currentConfig shardctrler.Config
	latestConfigNum int
	peers []string

	clientId int64
	seqNum int

	dead      int32               // set by Kill()
}

type SnapshotData struct {
	Data map[string]string
	DuplicateTable [shardctrler.NShards + 1]map[int64]DuplicateEntry
	CurrentConfig shardctrler.Config
	ShardStates [shardctrler.NShards]ShardState
}

func (kv *ShardKV) applyInOrder(index int, command interface{}) {
	kv.mu.Lock()
	for kv.lastApplied + 1 < index {
		kv.cond.Wait()
	}
	op := command.(Op)
	var keyShard int
	if op.Key == "" { // for update command
		keyShard = shardctrler.NShards
	} else {
		keyShard = key2shard(op.Key)
	}
	shrinkSnapshot := false

	_, ok := kv.duplicateTable[keyShard][op.ClientId]
	if !ok {
		kv.duplicateTable[keyShard][op.ClientId] = DuplicateEntry{}
	}
	if op.SeqNo > kv.duplicateTable[keyShard][op.ClientId].SeqNo || kv.duplicateTable[keyShard][op.ClientId].Err == ErrWrongGroup {
		newEntry := DuplicateEntry {SeqNo: op.SeqNo}
		if op.Type == "Put" {
			if kv.shardStates[keyShard].Available {
				kv.data[op.Key] = op.Value
				newEntry.Err = OK
			} else {
				newEntry.Err = ErrWrongGroup
			}
		} else if op.Type == "Append" {
			if kv.shardStates[keyShard].Available {
				_, ok := kv.data[op.Key]
				if !ok {
					kv.data[op.Key] = op.Value
				} else {
					kv.data[op.Key] += op.Value
				}	
				newEntry.Err = OK
			} else {
				newEntry.Err = ErrWrongGroup
			}
		} else if op.Type == "Get" {
			if kv.shardStates[keyShard].Available {
				value, ok := kv.data[op.Key]
				if !ok {
					newEntry.Err = ErrNoKey
				} else {
					newEntry.Err = OK
					newEntry.Value = value
				}
			} else {
				newEntry.Err = ErrWrongGroup
			}
		} else if op.Type == "Unserve" {
			if op.ConfigNum == kv.currentConfig.Num {
				modified := false
				for _, shard := range op.Shards {
					if kv.shardStates[shard].Available {
						modified = true
						kv.shardStates[shard].Available = false							
					}
				}
				if modified {
					kv.DPrintf("%v-%v: unserve shards %v", kv.gid, kv.me, op.Shards)
				}
				newEntry.Err = OK
			} else {
				newEntry.Err = ErrWrongConfig
			}
		} else if op.Type == "Serve" {
			if op.ConfigNum == kv.currentConfig.Num {
				modified := false
				shard := op.Shards[0]
				if !kv.shardStates[shard].Available {
					modified = true
					kv.shardStates[shard].Available = true
					kv.shardStates[shard].LatestConfigNum = op.ConfigNum
					kv.shardLocal[shard] = true
					for key, value := range op.ShardData {
						kv.data[key] = value
					}
					for key, entry := range op.DuplicateTable {
						kv.duplicateTable[shard][key] = DuplicateEntry {
							SeqNo: entry.SeqNo,
							Err: entry.Err,
							Value: entry.Value,
						}
					}				
				}		
				newEntry.Err = OK					
				if modified {
					kv.DPrintf("%v-%v: serve shards %v", kv.gid, kv.me, op.Shards)
				}
			} else {
				newEntry.Err = ErrWrongConfig
			}
		} else if op.Type == "Update" {
			if op.NextConfig.Num == kv.currentConfig.Num + 1 {
				kv.currentConfig = op.NextConfig
				for i := 0; i < shardctrler.NShards; i++ {
					if kv.shardStates[i].Available {
						kv.shardStates[i].LatestConfigNum = op.NextConfig.Num
					}
				}
				newEntry.Err = OK
			} else {
				newEntry.Err = ErrWrongConfig
			}
		} else { // Unstore
			if op.ConfigNum == kv.currentConfig.Num {
				for key := range kv.data {
					if key2shard(key) == op.Shards[0] {
						delete(kv.data, key)
					}
				}
				kv.duplicateTable[op.Shards[0]] = map[int64]DuplicateEntry{}
				kv.shardLocal[op.Shards[0]] = false

				newEntry.Err = OK
				shrinkSnapshot = true
			} else {
				newEntry.Err = ErrWrongConfig
			}
		}
		kv.duplicateTable[keyShard][op.ClientId] = newEntry			
	}
	if (kv.maxraftstate != -1 && (kv.persister.RaftStateSize() > kv.maxraftstate || shrinkSnapshot)) {
		w := new(bytes.Buffer)
		e := labgob.NewEncoder(w)
		e.Encode(SnapshotData {
			Data: kv.data,
			DuplicateTable: kv.duplicateTable,
			CurrentConfig: kv.currentConfig,
			ShardStates: kv.shardStates,
		})
		kv.rf.Snapshot(index, w.Bytes())
	}

	kv.lastApplied++
	kv.cond.Broadcast()
	kv.mu.Unlock()
}

func (kv *ShardKV) getSnapshotData(snapshot []byte) SnapshotData {
	r := bytes.NewBuffer(snapshot)
	d := labgob.NewDecoder(r)
	var snapshotData SnapshotData
	if d.Decode(&snapshotData) != nil {
		kv.DPrintf("snapshot data invalid\n")
	}
	return snapshotData
}

func (kv *ShardKV) consumer() {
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
			kv.currentConfig = snapshotData.CurrentConfig
			kv.DPrintf("%v-%v: (from snapshot) updated to config %v\n", kv.gid, kv.me, kv.currentConfig)
			kv.shardStates = snapshotData.ShardStates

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

func (kv *ShardKV) logCommand(command Op) Err {
	kv.mu.Lock()
	var keyShard int
	if command.Key == "" {
		keyShard = shardctrler.NShards
	} else {
		keyShard = key2shard(command.Key)
	}
	_, ok := kv.duplicateTable[keyShard][command.ClientId]
	if !ok {
		kv.duplicateTable[keyShard][command.ClientId] = DuplicateEntry{}
	}
	if command.SeqNo > kv.duplicateTable[keyShard][command.ClientId].SeqNo || kv.duplicateTable[keyShard][command.ClientId].Err == ErrWrongGroup {
		kv.mu.Unlock()
		index, term, isLeader := kv.rf.Start(command)
		if !isLeader {
			return ErrWrongLeader
		}
		kv.mu.Lock()
		for kv.lastApplied < index && kv.lastestTerm <= term {
			kv.cond.Wait()
		}
		entry, ok := kv.duplicateTable[keyShard][command.ClientId]
		if ok && entry.SeqNo == command.SeqNo {
			err := kv.duplicateTable[keyShard][command.ClientId].Err
			kv.mu.Unlock()
			return err
		} else {
			kv.mu.Unlock()
			return ErrFailToLog
		}
	} else {
		err := kv.duplicateTable[keyShard][command.ClientId].Err
		kv.mu.Unlock()
		return err
	}
}

func (kv *ShardKV) checkReady(shard int) bool {
	if kv.currentConfig.Num + 1 < kv.latestConfigNum { // only consider the recent one
		return false
	}
	return kv.shardStates[shard].Available
}

func (kv *ShardKV) Get(args *GetArgs, reply *GetReply) {
	// Your code here.
	kv.mu.Lock()
	if kv.currentConfig.Num != kv.latestConfigNum && !kv.checkReady(key2shard(args.Key)) {
		reply.Err = ErrNotReady
		kv.mu.Unlock()
		return
	}
	kv.mu.Unlock()

	command := Op {
		Type: "Get",
		Key: args.Key,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	reply.Err = kv.logCommand(command)
	if reply.Err == OK {
		kv.mu.Lock()
		reply.Value = kv.duplicateTable[key2shard(args.Key)][args.ClientId].Value
		kv.mu.Unlock()		
	}
}

func (kv *ShardKV) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	// Your code here.
	kv.mu.Lock()
	if kv.currentConfig.Num != kv.latestConfigNum && !kv.checkReady(key2shard(args.Key)) {
		reply.Err = ErrNotReady
		kv.mu.Unlock()
		return
	}
	kv.mu.Unlock()

	command := Op {
		Type: args.Op,
		Key: args.Key,
		Value: args.Value,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	reply.Err = kv.logCommand(command)
}

type UnserveArgs struct {
	Shards []int
	ConfigNum int
	ClientId int64
	SeqNo int
}

type ServeArgs struct {
	Shard int
	ConfigNum int
	Data map[string]string
	DuplicateTable map[int64]DuplicateEntry
	ClientId int64
	SeqNo int
}

type UpdateArgs struct {
	NextConfig shardctrler.Config
	ClientId int64
	SeqNo int
}

type PullArgs struct {
	ConfigNum int
	Shard int
}

type AskArgs struct {
	ConfigNum int
	Shard int
}

type UnstoreArgs struct {
	ConfigNum int
	Shard int
	ClientId int64
	SeqNo int
}

type Reply struct {
	Err Err
	Shard int
	Data map[string]string
	DuplicateTable map[int64]DuplicateEntry
}

func (kv *ShardKV) Unserve(args *UnserveArgs, reply *Reply) {
	command := Op {
		Type: "Unserve",
		Shards: args.Shards,
		ConfigNum: args.ConfigNum,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	reply.Err = kv.logCommand(command)
}

func (kv *ShardKV) Serve(args *ServeArgs, reply *Reply) {
	copiedData := map[string]string{}
	copiedTable := map[int64]DuplicateEntry{}
	for key, value := range args.Data {
		copiedData[key] = value
	}		
	for key, entry := range args.DuplicateTable {
		copiedTable[key] = DuplicateEntry {
			SeqNo: entry.SeqNo,
			Err: entry.Err,
			Value: entry.Value,
		}			
	}
	command := Op {
		Type: "Serve",
		Shards: []int{args.Shard},
		ConfigNum: args.ConfigNum,
		ShardData: copiedData,
		DuplicateTable: copiedTable,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	reply.Err = kv.logCommand(command)
}

func (kv *ShardKV) Update(args *UpdateArgs, reply *Reply) {
	command := Op {
		Type: "Update",
		NextConfig: args.NextConfig,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	reply.Err = kv.logCommand(command)
}

func (kv *ShardKV) Unstore(args *UnstoreArgs, reply *Reply) {
	command := Op {
		Type: "Unstore",
		Shards: []int{args.Shard},
		ConfigNum: args.ConfigNum,
		ClientId: args.ClientId,
		SeqNo: args.SeqNo,
	}
	reply.Err = kv.logCommand(command)
}

func (kv *ShardKV) Pull(args *PullArgs, reply *Reply) {
	kv.mu.Lock()
	if args.ConfigNum != kv.shardStates[args.Shard].LatestConfigNum || kv.shardStates[args.Shard].Available {
		//kv.DPrintf("%v-%v: reject a pull, requestConfig %v, latest %v, avail %v\n", kv.gid, kv.me, args.ConfigNum, kv.shardStates[args.Shard].LatestConfigNum, kv.shardStates[args.Shard].Available)
		kv.mu.Unlock()
		reply.Err = ErrNotReady
		return
	}
	//kv.DPrintf("%v-%v: accept a pull, requestConfig %v, latest %v, avail %v\n", kv.gid, kv.me, args.ConfigNum, kv.shardStates[args.Shard].LatestConfigNum, kv.shardStates[args.Shard].Available)
	reply.Err = OK
	reply.Shard = args.Shard
	reply.Data = make(map[string]string)
	reply.DuplicateTable = make(map[int64]DuplicateEntry)
	for key, value := range kv.data {
		if key2shard(key) == args.Shard {
			reply.Data[key] = value
		}
	}
	for key, entry := range kv.duplicateTable[args.Shard] {
		reply.DuplicateTable[key] = DuplicateEntry {
			SeqNo: entry.SeqNo,
			Err: entry.Err,
			Value: entry.Value,
		}
	}
	kv.mu.Unlock()
}

func (kv *ShardKV) Ask(args *AskArgs, reply *Reply) {
	reply.Err = ErrNotReady
	kv.mu.Lock()
	if kv.currentConfig.Num != kv.latestConfigNum || args.ConfigNum != kv.currentConfig.Num {
		kv.mu.Unlock()
		return
	}
	if kv.shardStates[args.Shard].Available {
		reply.Err = OK
	}
	kv.mu.Unlock()
	return
}

func (kv *ShardKV) checkComplete(configNum int, args interface{}, request string) bool {
	if kv.currentConfig.Num != configNum {
		return true
	}
	if request == "ShardKV.Unserve" {
		for _, shard := range args.(*UnserveArgs).Shards {
			if kv.shardStates[shard].Available {
				return false
			}
		}
		return true
	} else if request == "ShardKV.Serve" {
		return kv.shardStates[args.(*ServeArgs).Shard].Available
	} else if request == "ShardKV.Pull" {
		return kv.shardStates[args.(*PullArgs).Shard].Available
	} else if request == "ShardKV.Unstore" {
		return !kv.shardLocal[args.(*UnstoreArgs).Shard]
	} 
	// update
	return false
}

func (kv *ShardKV) keepRequest(configNum int, args interface{}, peers []string, request string) Reply {
	var reply Reply
	for !kv.checkComplete(configNum, args, request) {
		kv.mu.Unlock()
		var reply Reply
		for _, peer := range peers {
			kv.mu.Lock()
			srv := kv.make_end(peer)
			kv.mu.Unlock()
			reply = Reply{}
			ok := srv.Call(request, args, &reply)
			if ok && reply.Err != ErrWrongLeader {
				break
			}
		}
		if reply.Err == OK || reply.Err == ErrWrongConfig {
			kv.mu.Lock()
			return reply
		}
		time.Sleep(50 * time.Millisecond)
		kv.mu.Lock()
	}
	return reply
}

func (kv *ShardKV) unserve(shards []int, configNum int) {
	kv.seqNum++
	args := UnserveArgs {
		Shards: shards,
		ConfigNum: configNum,
		ClientId: kv.clientId,
		SeqNo: kv.seqNum,
	}
	kv.keepRequest(configNum, &args, kv.peers, "ShardKV.Unserve")
}

func (kv *ShardKV) pull(shard int, configNum int, ch chan Reply) {
	args := PullArgs {
		ConfigNum: configNum,
		Shard: shard,
	}
	kv.mu.Lock()
	var reply Reply
	if kv.currentConfig.Shards[shard] == 0 { // first serve
		reply = Reply{Err: OK, Shard: shard, Data: map[string]string{}, DuplicateTable: map[int64]DuplicateEntry{}}
	} else { // need to pull
		dstGID := kv.currentConfig.Shards[shard]
		dstPeers, ok := kv.currentConfig.Groups[dstGID]
		if !ok {
			kv.DPrintf("%v: dstGID %v not found\n", kv.gid, dstGID)
			return
		}
		reply = kv.keepRequest(configNum, &args, dstPeers, "ShardKV.Pull")
		reply.Shard = shard
	}
	kv.mu.Unlock()
	ch <- reply
}

func (kv *ShardKV) serve(shards []int, configNum int) {
	// first pull data
	ch := make(chan Reply)
	replyNum := 0
	for _, shard := range shards {
		if !kv.shardStates[shard].Available { // need to pull
			replyNum += 1
			go kv.pull(shard, configNum, ch)
		}
	}
	kv.DPrintf("%v-%v: need to pull %v shards\n", kv.gid, kv.me, replyNum)

	kv.mu.Unlock()
	for reply := range ch {
		kv.DPrintf("%v-%v: receive %v from channel", kv.gid, kv.me, reply)
	
		kv.mu.Lock()
		if kv.currentConfig.Num == configNum && !kv.shardStates[reply.Shard].Available {
			kv.seqNum++
			args := ServeArgs {
				Shard: reply.Shard,
				ConfigNum: configNum,
				Data: reply.Data,
				DuplicateTable: reply.DuplicateTable,
				ClientId: kv.clientId,
				SeqNo: kv.seqNum,
			}
			kv.keepRequest(configNum, &args, kv.peers, "ShardKV.Serve")
		} else if kv.currentConfig.Num != configNum {
			break
		}

		replyNum -= 1
		if replyNum == 0 {
			break
		}
		kv.mu.Unlock()
	}
}

func (kv *ShardKV) updateMonitor(nextConfig shardctrler.Config, ch chan bool) {
	defer func() { ch <- true }()
	kv.mu.Lock()
	for kv.currentConfig.Num + 1 == nextConfig.Num {
		updated := true
		kv.DPrintf("%v-%v: checking for nextConfig %v, current config %v, current state %v, expected %v\n", kv.gid, kv.me, nextConfig.Num, kv.currentConfig.Num, kv.shardStates, nextConfig.Shards)
		for shard, state := range kv.shardStates {
			if (state.Available && nextConfig.Shards[shard] != kv.gid) || (!state.Available && nextConfig.Shards[shard] == kv.gid) {
				updated = false
				break
			}
		}
		if updated {
			kv.DPrintf("%v-%v: reconfiguration to config %v done, going to update\n", kv.gid, kv.me, nextConfig.Num)
			break
		}
		kv.mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		kv.mu.Lock()
	}
	if kv.currentConfig.Num + 1 == nextConfig.Num {
		kv.seqNum++
		args := UpdateArgs {
			NextConfig: nextConfig,
			ClientId: kv.clientId,
			SeqNo: kv.seqNum,
		}
		kv.keepRequest(kv.currentConfig.Num, &args, kv.peers, "ShardKV.Update")
	}
	kv.mu.Unlock()
}

func (kv *ShardKV) updateConfig() {
	for {
		kv.mu.Lock()
		queryConfigNum := kv.currentConfig.Num + 1
		kv.mu.Unlock()

		nextConfig := kv.mck.Query(queryConfigNum)
		latestConfig := kv.mck.Query(-1)

		kv.mu.Lock()
		kv.latestConfigNum = latestConfig.Num
		if nextConfig.Num == kv.currentConfig.Num + 1 {
			currentPeers, inCurrent := kv.currentConfig.Groups[kv.gid]
			nextPeers, inNext := nextConfig.Groups[kv.gid]
			if inCurrent || inNext {
				kv.DPrintf("%v-%v: new config detected and involved: %v\n", kv.gid, kv.me, nextConfig)
				var peers []string
				if inCurrent {
					peers = currentPeers
				} else {
					peers = nextPeers
				}
				if len(kv.peers) == 0 {
					kv.peers = peers
				}
				
				ch := make(chan bool)
				go kv.updateMonitor(nextConfig, ch)

				unserveShards := []int{}
				for i := 0; i < shardctrler.NShards; i++ {
					if kv.shardStates[i].Available && nextConfig.Shards[i] != kv.gid {
						unserveShards = append(unserveShards, i)
					}
				}
				if len(unserveShards) > 0 {
					kv.DPrintf("%v-%v: try to unserve %v\n", kv.gid, kv.me, unserveShards)
					kv.unserve(unserveShards, kv.currentConfig.Num)	
					kv.DPrintf("%v-%v: unserve %v done\n", kv.gid, kv.me, unserveShards)			
				}

				if nextConfig.Num != kv.currentConfig.Num + 1 {
					kv.mu.Unlock()
					continue
				}

				serveShards := []int{}
				for i := 0; i < shardctrler.NShards; i++ {
					if !kv.shardStates[i].Available && nextConfig.Shards[i] == kv.gid {
						serveShards = append(serveShards, i)
					}
				}
				if len(serveShards) > 0 {
					kv.DPrintf("%v-%v: try to serve %v\n", kv.gid, kv.me, serveShards)
					kv.serve(serveShards, kv.currentConfig.Num)	
					kv.DPrintf("%v-%v: serve %v done\n", kv.gid, kv.me, serveShards)				
				}
				
				kv.mu.Unlock()				
				<-ch
				kv.mu.Lock()
			} else {
				kv.currentConfig = nextConfig
			}
		}
		kv.mu.Unlock()
		time.Sleep(100 * time.Millisecond)
	}
}

func (kv *ShardKV) garbageCollect(shard int) {
	for {
		time.Sleep(100 * time.Millisecond)
		kv.mu.Lock()
		if kv.currentConfig.Num != kv.latestConfigNum { // only detect when stable
			kv.mu.Unlock()
			continue
		}

		if kv.currentConfig.Shards[shard] != kv.gid && kv.shardLocal[shard] && !kv.shardStates[shard].Available {
			dstGID := kv.currentConfig.Shards[shard]
			dstPeers, ok := kv.currentConfig.Groups[dstGID]
			if !ok {
				kv.DPrintf("%v: dstGID %v not found\n", kv.gid, dstGID)
				return
			}
			args := AskArgs {
				ConfigNum: kv.currentConfig.Num,
				Shard: shard,
			}
			var reply Reply
			for _, peer := range dstPeers {
				srv := kv.make_end(peer)
				kv.mu.Unlock()
				reply = Reply{}
				ok := srv.Call("ShardKV.Ask", &args, &reply)
				kv.mu.Lock()
				if ok && reply.Err == OK {
					kv.seqNum++
					args := UnstoreArgs {
						ConfigNum: kv.currentConfig.Num,
						Shard: shard,
						ClientId: kv.clientId,
						SeqNo: kv.seqNum,
					}
					kv.keepRequest(kv.currentConfig.Num, &args, kv.peers, "ShardKV.Unstore")
					break
				}
			}
		}
		kv.mu.Unlock()
	}
}

// the tester calls Kill() when a ShardKV instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
func (kv *ShardKV) Kill() {
	kv.rf.Kill()
	// Your code here, if desired.
	atomic.StoreInt32(&kv.dead, 1)
}

func (kv *ShardKV) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}


// servers[] contains the ports of the servers in this group.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
//
// the k/v server should snapshot when Raft's saved state exceeds
// maxraftstate bytes, in order to allow Raft to garbage-collect its
// log. if maxraftstate is -1, you don't need to snapshot.
//
// gid is this group's GID, for interacting with the shardctrler.
//
// pass ctrlers[] to shardctrler.MakeClerk() so you can send
// RPCs to the shardctrler.
//
// make_end(servername) turns a server name from a
// Config.Groups[gid][i] into a labrpc.ClientEnd on which you can
// send RPCs. You'll need this to send RPCs to other groups.
//
// look at client.go for examples of how to use ctrlers[]
// and make_end() to send RPCs to the group owning a specific shard.
//
// StartServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int, gid int, ctrlers []*labrpc.ClientEnd, make_end func(string) *labrpc.ClientEnd) *ShardKV {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(Op{})

	kv := new(ShardKV)
	kv.me = me
	kv.maxraftstate = maxraftstate
	kv.make_end = make_end
	kv.gid = gid
	kv.ctrlers = ctrlers

	// Your initialization code here.

	// Use something like this to talk to the shardctrler:
	kv.mck = shardctrler.MakeClerk(kv.ctrlers)

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)

	kv.persister = persister
	kv.data = make(map[string]string)
	kv.cond = sync.NewCond(&kv.mu)
	for i := 0; i <= shardctrler.NShards; i++ {
		kv.duplicateTable[i] = make(map[int64]DuplicateEntry)
	}
	kv.currentConfig = shardctrler.Config{}
	kv.currentConfig.Groups = make(map[int][]string)

	kv.clientId = nrand()

	labgob.Register(GetReply{})
	labgob.Register(PutAppendReply{})
	labgob.Register(Reply{})
    labgob.Register(DuplicateEntry{})
    labgob.Register(SnapshotData{})

	go kv.consumer()
	go kv.updateConfig()
	for i := 0; i < shardctrler.NShards; i++ {
		go kv.garbageCollect(i)
	}

	return kv
}
