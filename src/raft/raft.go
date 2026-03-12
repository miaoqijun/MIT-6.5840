package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"

	//"fmt"
)


// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 2D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
	CommandTerm  int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type State int

const (
    Follower   State = iota
    Candidate
    Leader
)

type RaftSnapshot struct {
	data []byte
	lastIncludedIndex int
	lastIncludedTerm int

	lastRealIndex int
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (2A, 2B, 2C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	lastAppend int64
	timeout int64
	state State

	currentTerm int
	votedFor int

	applyCh chan ApplyMsg

	log []map[string]interface{}
	commitIndex int
	
	nextIndex []int
	matchIndex []int

	cond *sync.Cond

	snapshot RaftSnapshot
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (2A).
	rf.mu.Lock()
	term = rf.currentTerm
	isleader = rf.state == Leader
	rf.mu.Unlock()
	return term, isleader
}

func (rf *Raft) getEntryByIndex(index int) map[string]interface{} {
	// need to be with lock
	if index < 0 { // counting reversly
		index = rf.snapshot.lastIncludedIndex + len(rf.log) + index + 1
	}
	if index <= rf.snapshot.lastIncludedIndex {
		entry := map[string]interface{}{
			"term": rf.snapshot.lastIncludedTerm,
		}
		return entry
	} else {
		return rf.log[index - rf.snapshot.lastIncludedIndex - 1]
	}
}

func (rf *Raft) getEntriesByIndices(start int, end int) []map[string]interface{} {
	// need to be with lock
	if start < 0 { // counting reversly
		start = rf.snapshot.lastIncludedIndex + len(rf.log) + start + 1
	}
	if end < 0 {
		end = rf.snapshot.lastIncludedIndex + len(rf.log) + end + 1
	}

	ret := []map[string]interface{}{}
	for i := start; i < end; i++ {

	}
	if start <= rf.snapshot.lastIncludedIndex {
		for i := start; i <= rf.snapshot.lastIncludedIndex; i++ {
			ret = append(ret, rf.getEntryByIndex(i))
		}
		if end > rf.snapshot.lastIncludedIndex {
			ret = append(ret, rf.log[:end - rf.snapshot.lastIncludedIndex]...)
		}		
	} else {
		ret = rf.log[start - rf.snapshot.lastIncludedIndex - 1 : end - rf.snapshot.lastIncludedIndex]
	}

	return ret	
}

func (rf *Raft) getLength() int {
	// need to be with lock
	return rf.snapshot.lastIncludedIndex + len(rf.log)
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (2C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	e.Encode(rf.snapshot.lastIncludedIndex)
	e.Encode(rf.snapshot.lastIncludedTerm)
	e.Encode(rf.snapshot.lastRealIndex)
	raftstate := w.Bytes()
	if rf.snapshot.lastIncludedIndex == 0 { // not yet a snapshot
		rf.persister.Save(raftstate, nil)
	} else {
		rf.persister.Save(raftstate, rf.snapshot.data)		
	}
}


// restore previously persisted state.
func (rf *Raft) readPersist(data []byte, snapshot []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (2C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var log []map[string]interface{}
	var lastIncludedIndex int
	var lastIncludedTerm int
	var lastRealIndex int
	if d.Decode(&currentTerm) != nil ||
	   d.Decode(&votedFor) != nil ||
	   d.Decode(&log) != nil ||
	   d.Decode(&lastIncludedIndex) != nil ||
	   d.Decode(&lastIncludedTerm) != nil ||
	   d.Decode(&lastRealIndex) != nil {
	  	//////////fmt.Printf("data not contain persistent states")
	} else {
	  	rf.currentTerm = currentTerm
	  	rf.votedFor = votedFor
	  	rf.log = log
		rf.snapshot.lastIncludedIndex = lastIncludedIndex
		rf.snapshot.lastIncludedTerm = lastIncludedTerm
		rf.snapshot.lastRealIndex = lastRealIndex
	}

	rf.snapshot.data = snapshot
}

func (rf *Raft) findLastRealIndex(index int) int {
	ret := rf.snapshot.lastRealIndex
	if index - rf.snapshot.lastIncludedIndex > 0 && index - rf.snapshot.lastIncludedIndex <= len(rf.log) {
		ret = rf.log[index - rf.snapshot.lastIncludedIndex - 1]["index"].(int)
	}
	return ret
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (2D).

	rf.mu.Lock()

	if index <= rf.snapshot.lastRealIndex {
		rf.mu.Unlock()
		return
	}
	if index > rf.findLastRealIndex(rf.commitIndex) {
		rf.mu.Unlock()
		return
	}


	var rawIndex int
	for rawIndex = 0; rawIndex < len(rf.log); rawIndex++ {
		if rf.log[rawIndex]["index"].(int) > index {
			break
		}
	}
	rf.snapshot.data = snapshot
	rf.snapshot.lastIncludedTerm = rf.log[rawIndex - 1]["term"].(int)
	rf.log = rf.log[rawIndex :]
	rf.snapshot.lastIncludedIndex += rawIndex
	rf.snapshot.lastRealIndex = index
	rf.persist()

	rf.mu.Unlock()
}


// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	Term int
	CandidateID int
	LastLogIndex int
	LastLogTerm int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (2A).
	Term int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	rf.mu.Lock()
	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term > rf.currentTerm || (args.Term == rf.currentTerm && rf.votedFor == args.CandidateID) {
		if args.Term > rf.currentTerm {
			rf.currentTerm = args.Term
			rf.state = Follower	
		}
		if rf.getLength() == 0 || (rf.getLength() > 0 && 
			(args.LastLogTerm > rf.getEntryByIndex(-1)["term"].(int) || 
			(args.LastLogTerm == rf.getEntryByIndex(-1)["term"] && args.LastLogIndex >= rf.getLength()))) {
			rf.votedFor = args.CandidateID
			reply.VoteGranted = true
			rf.lastAppend = time.Now().UnixNano() / int64(time.Millisecond)
			//////fmtPrintf("%d vote for %d\n", rf.me, args.CandidateID)			
		} 
		rf.persist()
	}
	rf.mu.Unlock()
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

type AppendEntriesArgs struct {
	Term int
	LeaderId int
	PrevLogIndex int
	PrevLogTerm int
	Entries []map[string]interface{}
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term int
	Success bool
	RollbackIndex int
}

func (rf *Raft) apply(prevCommitIndex int) {
	// send newly committed commands to the channel
	if prevCommitIndex >= rf.commitIndex {
		return
	}
	//////fmt.Printf("%v commit %v\n", rf.me, rf.commitIndex)
	msgs := []ApplyMsg{}
	////fmt.Printf("apply, prevCommit %v, lastInclude %v\n", prevCommitIndex, rf.snapshot.lastIncludedIndex)
	if prevCommitIndex + 1 <= rf.snapshot.lastIncludedIndex {
		msg := ApplyMsg {
			CommandValid: false,
			SnapshotValid: true,
			Snapshot: rf.snapshot.data,
			SnapshotTerm: rf.currentTerm,
			SnapshotIndex: rf.snapshot.lastRealIndex,
		}
		msgs = append(msgs, msg)
		prevCommitIndex = rf.snapshot.lastIncludedIndex 
	}
	for i := prevCommitIndex + 1; i <= rf.commitIndex; i++ {
		entry := rf.getEntryByIndex(i)
		msg := ApplyMsg {
			CommandValid: entry["command"] != nil, // not term indicator
			Command: entry["command"],
			CommandIndex: entry["index"].(int),
			CommandTerm: rf.currentTerm,
		}
		//fmt.Printf("%v (isLeader: %v): apply index %v, valid: %v, real index: %v, cmd: %v\n", rf.me, rf.state == Leader, i, msg.CommandValid, msg.CommandIndex, entry["command"])

		msgs = append(msgs, msg)
	}
	go func(msgs []ApplyMsg) {
		for _, msg := range msgs {
			rf.applyCh <- msg
			//fmt.Printf("<in goroutine> %v (isLeader: %v): apply msg %v\n", rf.me, rf.state == Leader, msg)
		}
	}(msgs)		
}

func (rf *Raft) followerUpdate(term int, leaderCommit int, leaderId int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.state = Follower		
	}

	if leaderCommit > rf.commitIndex {
		prevCommitIndex := rf.commitIndex
		if leaderCommit < rf.getLength() {
			rf.commitIndex = leaderCommit
		} else {
			rf.commitIndex = rf.getLength()
		}
		if prevCommitIndex != rf.commitIndex {
			////////fmt.Printf("follower %v newly commit %v\n", rf.me, rf.commitIndex)			
		}
		rf.apply(prevCommitIndex)	
	}
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	
	reply.Term = rf.currentTerm
	reply.Success = !(args.Term < rf.currentTerm || args.PrevLogIndex > rf.getLength() || 
	(args.PrevLogIndex > 0 && args.PrevLogIndex <= rf.getLength() && rf.getEntryByIndex(args.PrevLogIndex)["term"] != args.PrevLogTerm))

	if reply.Success {
		// update log
		i := args.PrevLogIndex + 1
		j := 1
		////////fmt.Printf("%v going to update log from Leader %v, PrevLogIndex:%v\n", rf.me, args.LeaderId, args.PrevLogIndex)
		for i <= rf.getLength() && j <= len(args.Entries) {
			if rf.getEntryByIndex(i)["term"] != args.Entries[j - 1]["term"] {
				rf.log = rf.log[: i - rf.snapshot.lastIncludedIndex - 1]
				if rf.commitIndex >= i {
					////fmt.Printf("follower %v receive a conflict index before commitIndex from leader %v, args.Term: %v, term: %v\n", rf.me, args.LeaderId, args.Term, rf.currentTerm)
				}
				break
			}
			i++
			j++
		}
		if j <= len(args.Entries) {
			rf.log = append(rf.log, args.Entries[j - 1 :]...)
		}
		rf.followerUpdate(args.Term, args.LeaderCommit, args.LeaderId)
		rf.persist()
	} else {
		reply.RollbackIndex = args.PrevLogIndex
		if args.PrevLogIndex > rf.getLength() + 1 {
			reply.RollbackIndex = rf.getLength() + 1
		} else if (args.PrevLogIndex > 0 && args.PrevLogIndex <= rf.getLength() && rf.getEntryByIndex(args.PrevLogIndex)["term"] != args.PrevLogTerm) {
			i := args.PrevLogIndex
			for ; i > 1 && rf.getEntryByIndex(i)["term"] == rf.getEntryByIndex(i - 1)["term"]; i-- {}
			reply.RollbackIndex = i
		}
	}
	rf.lastAppend = time.Now().UnixNano() / int64(time.Millisecond)

	rf.mu.Unlock()
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

type InstallSnapshotArgs struct {
	Term int
	LeaderId int
	LastIncludedIndex int
	LastIncludedTerm int
	LastRealIndex int
	Data []byte
}

type InstallSnapshotReply struct {
	Term int
}

func (rf *Raft) InstallSnapshot (args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	reply.Term = rf.currentTerm
	if args.Term >= rf.currentTerm {
		if args.LastIncludedIndex > rf.snapshot.lastIncludedIndex && args.LastIncludedIndex <= rf.getLength() && 
		rf.getEntryByIndex(args.LastIncludedIndex)["term"] == args.LastIncludedTerm {
			rf.log = rf.log[args.LastIncludedIndex - rf.snapshot.lastIncludedIndex :]
		} else {
			rf.log = []map[string]interface{}{}
		}
		rf.snapshot = RaftSnapshot {
			data: args.Data,
			lastIncludedIndex: args.LastIncludedIndex,
			lastIncludedTerm: args.LastIncludedTerm,
			lastRealIndex: args.LastRealIndex,
		}
		rf.followerUpdate(args.Term, args.LastIncludedIndex, args.LeaderId)
		rf.persist()
	}
	rf.mu.Unlock()
}

func (rf *Raft) sendInstallSnapshot(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	ok := rf.peers[server].Call("Raft.InstallSnapshot", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (2B).


	rf.mu.Lock()
	isLeader = rf.state == Leader
	if rf.state == Leader {
		term = rf.currentTerm
		index = rf.findLastRealIndex(len(rf.log) + rf.snapshot.lastIncludedIndex) + 1
		
		rf.log = append(rf.log, map[string]interface{}{
			"command": command,
			"term": term,
			"index": index,
		})
		////fmt.Printf("%v: start command at index %v, loglength: %v\n", rf.me, index, len(rf.log))
		rf.persist()
		rf.cond.Signal()
		//////fmt.Printf("leader %v start index %v, command: %v, term: %v\n", rf.me, index, command, term)
		rf.mu.Unlock()
	} else {
		rf.mu.Unlock()
	}

	return index, term, isLeader
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) committable(index int) bool {
	agreeNum := 1
	for i, match := range rf.matchIndex {
		if i == rf.me {
			continue
		}
		if match >= index {
			agreeNum++
		}
	}
	return agreeNum > len(rf.peers) / 2
}

func (rf *Raft) updateCommitIndex() {
	rf.mu.Lock()
	if rf.state == Leader && rf.getLength() > rf.commitIndex {
		l := rf.commitIndex + 1
		r := rf.getLength() + 1
		for l < r && rf.getEntryByIndex(l)["term"] != rf.currentTerm {
			l++
		}
		////////fmt.Printf("going to find maximal agreed index from %d to %d\n", l, r)

		for l + 1 < r {
			m := (l + r) / 2
			if rf.committable(m) {
				l = m
			} else {
				r = m
			}
		}
		if l + 1 == r && rf.committable(l){		
			// send newly committed commands to the channel	
			prevCommitIndex := rf.commitIndex
			rf.commitIndex = l	
			rf.apply(prevCommitIndex)	
		}			
	}
	rf.mu.Unlock()
}

func (rf *Raft) sendAppendEntriesThenUpdate(server int) {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	if rf.nextIndex[server] <= rf.snapshot.lastIncludedIndex {
		// send InstallSnapshot
		args := InstallSnapshotArgs{}
		args.Term = rf.currentTerm
		args.LeaderId = rf.me
		args.LastIncludedIndex = rf.snapshot.lastIncludedIndex
		args.LastIncludedTerm = rf.snapshot.lastIncludedTerm
		args.LastRealIndex = rf.snapshot.lastRealIndex
		args.Data = rf.snapshot.data
		reply := InstallSnapshotReply{}
		rf.mu.Unlock()
		ok := rf.sendInstallSnapshot(server, &args, &reply)
		
		if ok {
			rf.mu.Lock()
			if rf.state == Leader {
				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.persist()
					rf.state = Follower				
				} else if args.LastIncludedIndex + 1 > rf.nextIndex[server] {
					rf.nextIndex[server] = args.LastIncludedIndex + 1
					rf.matchIndex[server] = rf.nextIndex[server] - 1
				}		
			}
			rf.mu.Unlock()
		}		
	} else {
		// send AppendEntries
		args := AppendEntriesArgs{}			
		args.Term = rf.currentTerm
		args.LeaderId = rf.me
		args.LeaderCommit = rf.commitIndex
		args.PrevLogIndex = rf.nextIndex[server] - 1
		if args.PrevLogIndex > 0 {
			args.PrevLogTerm = rf.getEntryByIndex(args.PrevLogIndex)["term"].(int)
		}
		args.Entries = rf.getEntriesByIndices(rf.nextIndex[server], -1)
		rf.mu.Unlock()
	
		reply := AppendEntriesReply{}
		ok := rf.sendAppendEntries(server, &args, &reply)
		
		if ok {
			rf.mu.Lock()
			if rf.state == Leader {
				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.persist()
					rf.state = Follower
					////////fmt.Printf("%v become Follower because receiving higher term from %v after sending append\n", rf.me, server)
				} else if reply.Success {
					if args.PrevLogIndex + len(args.Entries) + 1 > rf.nextIndex[server] {
						rf.nextIndex[server] = args.PrevLogIndex + len(args.Entries) + 1
						rf.matchIndex[server] = rf.nextIndex[server] - 1
					}	
					//fmtPrintf("append success for server %d, matchIndex updated to %d\n", server, rf.matchIndex[server])
				} else if reply.RollbackIndex < rf.nextIndex[server] {
					rf.nextIndex[server] = reply.RollbackIndex
				}			
			}
			rf.mu.Unlock()
		}
	}
}

func (rf *Raft) committer() {
	rf.mu.Lock()
	for rf.state == Leader {
		rf.mu.Unlock()
		go rf.updateCommitIndex()
		time.Sleep(time.Duration(10) * time.Millisecond)	
		rf.mu.Lock()
	}
	rf.mu.Unlock()
}

func (rf *Raft) updater() {
	rf.mu.Lock()
	prevLength := rf.getLength()
	for rf.state == Leader {
		for rf.getLength() == prevLength {
			rf.cond.Wait()
		}
		rf.mu.Unlock()
		for i := 0; i < len(rf.peers); i++ {
			if i == rf.me {
				continue
			}
			go rf.sendAppendEntriesThenUpdate(i)
		}
		rf.mu.Lock()
		prevLength = rf.getLength()
	}
	rf.mu.Unlock()
}

func (rf *Raft) heartbeat() {
	rf.mu.Lock()
	for rf.state == Leader {
		rf.mu.Unlock()
		for i := 0; i < len(rf.peers); i++ {
			if i == rf.me {
				continue
			}
			go rf.sendAppendEntriesThenUpdate(i)
		}
		time.Sleep(time.Duration(100) * time.Millisecond)	
		rf.mu.Lock()
	}
	rf.mu.Unlock()
}

func (rf *Raft) leaderInitialize() {
	rf.nextIndex = []int{}
	rf.matchIndex = []int{}
	for i := 0; i < len(rf.peers); i++ {
		rf.nextIndex = append(rf.nextIndex, rf.getLength() + 1)
		rf.matchIndex = append(rf.matchIndex, 0)
	}

	rf.log = append(rf.log, map[string]interface{}{
		"term": rf.currentTerm,
		"index": rf.findLastRealIndex(len(rf.log) + rf.snapshot.lastIncludedIndex),
	}) // term indicator

	go rf.heartbeat()
	go rf.updater()
	go rf.committer()
}

type Response struct {
	voteGranted bool
	peerId int
}

func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here (2A)
		// Check if a leader election should be started.

		rf.mu.Lock()
		if rf.state != Leader && time.Now().UnixNano() / int64(time.Millisecond) - rf.lastAppend > rf.timeout {
			rf.currentTerm++
			rf.state = Candidate
			////////////fmt.Printf("%d become Candidate\n", rf.me)
			args := RequestVoteArgs{}			
			args.Term = rf.currentTerm
			args.CandidateID = rf.me
			args.LastLogIndex = rf.getLength()
			if args.LastLogIndex == 0 {
				args.LastLogTerm = 0
			} else {
				args.LastLogTerm = rf.getEntryByIndex(args.LastLogIndex)["term"].(int)
			}
			rf.votedFor = rf.me
			rf.persist()
			rf.mu.Unlock()
			// send requestvotes to all peers
			resultChan := make(chan Response)
			for i := 0; i < len(rf.peers); i++ {
				if i == rf.me {
					continue
				}
				go func(server int) {
					reply := RequestVoteReply{}
					ok := rf.sendRequestVote(server, &args, &reply)
					rf.mu.Lock()
					if ok && reply.Term > rf.currentTerm {
						rf.currentTerm = reply.Term
						rf.persist()
						rf.state = Follower
						//////////////fmt.Printf("%v become Follower because receiving higher term from %v after requesting vote\n", rf.me, i)
					}
					rf.mu.Unlock()
					resultChan <- Response {
						voteGranted: ok && reply.VoteGranted,
						peerId: server,
					}
				}(i)
			}
			// gather responses
			voteGrantedNum := 1
			timeout := time.After(1 * time.Second)
			supporters := []int{}
			rf.mu.Lock()
			for rf.state == Candidate {
				rf.mu.Unlock()
				timeoutReach := false
				var response Response
				select {
				case response = <-resultChan: {}
				case <-timeout:
					timeoutReach = true
				}
				
				if !timeoutReach && response.voteGranted {
					voteGrantedNum++		
					supporters = append(supporters, response.peerId)
				}
				if timeoutReach || voteGrantedNum > len(rf.peers) / 2 {
					rf.mu.Lock()
					break
				}
				rf.mu.Lock()
			}
			if rf.state == Candidate && voteGrantedNum > len(rf.peers) / 2 {
				//////fmt.Printf("%d become Leader, supporters: %v, lastLogTerm: %v\n", rf.me, supporters, args.LastLogTerm)
				rf.state = Leader
				rf.leaderInitialize()
				rf.mu.Unlock()
			} else {
				rf.lastAppend = time.Now().UnixNano() / int64(time.Millisecond)
				rf.mu.Unlock()
				rf.timeout = 1000 + (rand.Int63() % 1000)
			}
		} else {
			rf.mu.Unlock()
		}

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (2A, 2B, 2C).
	rf.lastAppend = time.Now().UnixNano() / int64(time.Millisecond)
	rf.timeout = 1000 + (rand.Int63() % 1000)
	rf.state = Follower
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.applyCh = applyCh
	rf.commitIndex = 0
	rf.cond = sync.NewCond(&rf.mu)

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState(), persister.ReadSnapshot())

	// start ticker goroutine to start elections
	go rf.ticker()


	return rf
}
