package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"
	"math/rand"
	"sync"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

const (
	// How often the ticker wakes up to check its deadlines. Must be well
	// below heartbeatInterval so a due heartbeat isn't noticed late.
	tickInterval = 20 * time.Millisecond

	// Leaders broadcast at most 10 times per second, as the lab requires.
	heartbeatInterval = 100 * time.Millisecond

	// Election timeouts are drawn uniformly from
	// [electionTimeoutMin, electionTimeoutMin+electionTimeoutSpread).
	// Comfortably larger than heartbeatInterval so a live leader is never
	// mistaken for a dead one, and small enough to elect within the
	// tester's 5s budget.
	electionTimeoutMin    = 300
	electionTimeoutSpread = 300
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	currentTerm   int
	votedFor      int
	state         NodeState
	lastHeartbeat time.Time

	// electionTimeout is drawn fresh each time the election timer is reset,
	// so peers time out at different moments and don't all split the vote.
	electionTimeout time.Duration

	// lastBroadcast is when this leader last sent AppendEntries, used to
	// rate-limit heartbeats.
	lastBroadcast time.Time
}

// resetElectionTimer restarts the election countdown with a fresh random
// timeout. Call it whenever we hear from a legitimate leader, grant a vote,
// or start our own election. Caller must hold rf.mu.
func (rf *Raft) resetElectionTimer() {
	rf.lastHeartbeat = time.Now()
	rf.electionTimeout = time.Duration(electionTimeoutMin+rand.Intn(electionTimeoutSpread)) * time.Millisecond
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	return rf.currentTerm, rf.state == Leader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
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
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	// 3A
	Term        int
	CandidateId int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// §5.1: Reject stale terms.
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	// §5.1: If RPC request contains term T > currentTerm, update term and convert to follower.
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
	}

	if rf.votedFor == -1 || rf.votedFor == args.CandidateId {
		rf.votedFor = args.CandidateId
		rf.resetElectionTimer()
		reply.Term = rf.currentTerm
		reply.VoteGranted = true
		return
	}

	// If we reach here, we have already voted for someone else.

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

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
	Term     int
	LeaderId int
}

// Append Entries RPC reply structure.
type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Rule 1: Reject if term < currentTerm
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	// Valid leader for currentTerm or a newer term: adopt term and become follower.
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	rf.state = Follower
	rf.resetElectionTimer()

	reply.Term = rf.currentTerm
	reply.Success = true

}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// stepDown reverts to follower at a newly discovered higher term.
// Caller must hold rf.mu.
func (rf *Raft) stepDown(term int) {
	rf.currentTerm = term
	rf.state = Follower
	rf.votedFor = -1
	rf.resetElectionTimer()
}

// startElection becomes a candidate for the next term and asks every peer
// for a vote. Caller must hold rf.mu. The RPCs themselves run in their own
// goroutines, so the lock is never held across a Call().
func (rf *Raft) startElection() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimer()

	// Snapshot the term we're campaigning in. Replies that arrive after
	// this term has moved on must be ignored, so we compare against this.
	term := rf.currentTerm
	voteArgs := &RequestVoteArgs{Term: term, CandidateId: rf.me}
	votes := 1 // we always vote for ourselves

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go func(peer int) {
			var reply RequestVoteReply
			if !rf.sendRequestVote(peer, voteArgs, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			// Someone is in a later term than us; we're stale.
			if reply.Term > rf.currentTerm {
				rf.stepDown(reply.Term)
				return
			}

			// We released the lock to make the RPC, so re-validate: this
			// reply is only meaningful if we're still the candidate for the
			// same term we campaigned in.
			if rf.state != Candidate || rf.currentTerm != term {
				return
			}

			if !reply.VoteGranted {
				return
			}

			votes++
			if votes > len(rf.peers)/2 {
				rf.becomeLeader()
			}
		}(peer)
	}
}

// becomeLeader promotes this candidate and immediately asserts leadership so
// followers stop timing out. Caller must hold rf.mu.
//
// This can only run once per term: it sets state to Leader, and every later
// vote reply for this term is dropped by the "still a Candidate" check above.
func (rf *Raft) becomeLeader() {
	rf.state = Leader
	// 3B: initialize nextIndex/matchIndex here.
	rf.broadcastAppendEntries()
}

// broadcastAppendEntries sends a heartbeat to every peer.
// Caller must hold rf.mu.
func (rf *Raft) broadcastAppendEntries() {
	rf.lastBroadcast = time.Now()

	term := rf.currentTerm
	args := &AppendEntriesArgs{Term: term, LeaderId: rf.me}

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go func(peer int) {
			var reply AppendEntriesReply
			if !rf.sendAppendEntries(peer, args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			// A follower in a later term means we're no longer leader.
			if reply.Term > rf.currentTerm {
				rf.stepDown(reply.Term)
			}
		}(peer)
	}
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).

	return index, term, isLeader
}

func (rf *Raft) ticker() {
	for !rf.killed() {
		time.Sleep(tickInterval)

		rf.mu.Lock()
		if rf.state == Leader {
			// Keep followers from timing out, but no faster than the
			// 10-per-second cap the lab imposes.
			if time.Since(rf.lastBroadcast) >= heartbeatInterval {
				rf.broadcastAppendEntries()
			}
		} else if time.Since(rf.lastHeartbeat) >= rf.electionTimeout {
			// No leader has contacted us in a while; run for office.
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) killed() bool {
	return false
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
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (3A, 3B, 3C).
	rf.state = Follower
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.resetElectionTimer()

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()

	return rf
}
