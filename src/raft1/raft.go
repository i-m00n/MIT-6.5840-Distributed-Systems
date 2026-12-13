package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	"bytes"
	"math/rand"
	"sync"
	"time"

	"6.5840/labgob"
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

// LogEntry is one command plus the term in which the leader created it.
// The term is what makes the consistency check in AppendEntries possible.
type LogEntry struct {
	Command interface{}
	Term    int
}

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

	// log holds entries from lastIncludedIndex onward. rf.log[0] is a sentinel
	// standing at absolute index lastIncludedIndex with term lastIncludedTerm -
	// everything at or below it lives in the snapshot instead. Keeping that
	// sentinel means PrevLogIndex always has a verifiable entry below it, so
	// the consistency check needs no special case. Before 3D, lastIncludedIndex
	// was simply always 0.
	log []LogEntry

	// 3D: where the log now starts, and the snapshot covering everything
	// through it. snapshot is held in memory because persister.Save() writes
	// state and snapshot together - passing nil would erase the snapshot on
	// the next ordinary persist.
	lastIncludedIndex int
	lastIncludedTerm  int
	snapshot          []byte

	// pendingSnapshot is a snapshot installed by the leader that the applier
	// still has to hand up to the service.
	pendingSnapshot *raftapi.ApplyMsg

	commitIndex int // highest index known to be committed
	lastApplied int // highest index already delivered to applyCh

	// Leader-only. nextIndex is an optimistic guess, corrected on a failed
	// consistency check; matchIndex is confirmed fact and only ever moves up.
	// Commit decisions use matchIndex, never nextIndex.
	nextIndex  []int
	matchIndex []int

	applyCh   chan raftapi.ApplyMsg
	applyCond *sync.Cond // signaled whenever commitIndex advances
}

// idxToSlice converts an absolute log index into a position within rf.log.
// Caller must hold rf.mu.
func (rf *Raft) idxToSlice(index int) int {
	return index - rf.lastIncludedIndex
}

// termAt returns the term of the entry at an absolute index. The index must be
// at or above lastIncludedIndex - anything lower is only in the snapshot.
// Caller must hold rf.mu.
func (rf *Raft) termAt(index int) int {
	if index == rf.lastIncludedIndex {
		return rf.lastIncludedTerm
	}
	return rf.log[rf.idxToSlice(index)].Term
}

// lastLogIndex returns the absolute index of the final log entry.
// Caller must hold rf.mu.
func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

// lastLogTerm returns the term of the final log entry.
// Caller must hold rf.mu.
func (rf *Raft) lastLogTerm() int {
	return rf.log[len(rf.log)-1].Term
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

// encodeState serializes the Figure 2 persistent state plus the 3D snapshot
// boundary. Caller must hold rf.mu.
func (rf *Raft) encodeState() []byte {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)

	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	e.Encode(rf.lastIncludedIndex)
	e.Encode(rf.lastIncludedTerm)

	return w.Bytes()
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
func (rf *Raft) persist() {
	// Save writes state and snapshot as a pair, so the in-memory snapshot must
	// be handed over every time. Passing nil here would silently discard it.
	rf.persister.Save(rf.encodeState(), rf.snapshot)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if len(data) < 1 { // bootstrap without any state?
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)

	var currentTerm int
	var votedFor int
	var log []LogEntry
	var lastIncludedIndex int
	var lastIncludedTerm int

	if d.Decode(&currentTerm) == nil &&
		d.Decode(&votedFor) == nil &&
		d.Decode(&log) == nil &&
		d.Decode(&lastIncludedIndex) == nil &&
		d.Decode(&lastIncludedTerm) == nil {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.log = log
		rf.lastIncludedIndex = lastIncludedIndex
		rf.lastIncludedTerm = lastIncludedTerm
	}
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
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.lastIncludedIndex || index > rf.lastLogIndex() || index > rf.commitIndex {
		return
	}

	snapSliceIdx := rf.idxToSlice(index)
	snapTerm := rf.log[snapSliceIdx].Term

	// Keep entries strictly after `index`, placing a dummy entry at slice index 0
	// representing `index` with term `snapTerm`.
	//
	// This must copy into a fresh slice rather than reslice: resliced memory
	// keeps the original backing array alive, so the discarded entries would
	// never be collected.
	trimmed := make([]LogEntry, 1+(rf.lastLogIndex()-index))
	trimmed[0] = LogEntry{Term: snapTerm, Command: nil}
	copy(trimmed[1:], rf.log[snapSliceIdx+1:])

	rf.log = trimmed
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = snapTerm
	rf.snapshot = snapshot

	if rf.lastApplied < index {
		rf.lastApplied = index
	}

	raftstate := rf.encodeState()
	rf.persister.Save(raftstate, snapshot)
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	// 3A
	Term        int
	CandidateId int
	// 3B: the candidate's log position, for the election restriction.
	LastLogIndex int
	LastLogTerm  int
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

	// 3C: persist before replying, on whichever path we return from. Registered
	// after the Unlock defer, so it runs first - i.e. while we still hold the
	// lock. Replying "voted for you" and then crashing without having saved it
	// would let us vote twice in one term.
	dirty := false
	defer func() {
		if dirty {
			rf.persist()
		}
	}()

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
		dirty = true
	}

	// §5.4.1 election restriction: only vote for a candidate whose log is at
	// least as up-to-date as ours. Compare term first, then index. This is
	// what guarantees a new leader already holds every committed entry.
	upToDate := args.LastLogTerm > rf.lastLogTerm() ||
		(args.LastLogTerm == rf.lastLogTerm() && args.LastLogIndex >= rf.lastLogIndex())

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		dirty = true
		rf.resetElectionTimer()
		reply.Term = rf.currentTerm
		reply.VoteGranted = true
		return
	}

	// Either we already voted for someone else this term, or the candidate's
	// log is behind ours.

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
	// 3B: PrevLogIndex/PrevLogTerm are the consistency check. By the Log
	// Matching Property, agreeing on this one (index, term) pair proves the
	// entire log prefix below it is identical.
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// Append Entries RPC reply structure.
type AppendEntriesReply struct {
	Term    int
	Success bool

	// 3C fast backup. On rejection these let the leader skip a whole run of
	// conflicting entries in one round trip instead of walking nextIndex back
	// one index per heartbeat.
	//
	// XTerm is the term of our conflicting entry at PrevLogIndex, or -1 if we
	// simply have no entry there. XIndex is the first index of XTerm's run.
	// XLen is one past the last index we hold, used when we're just too short.
	XTerm  int
	XIndex int
	XLen   int
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 3C: persist before replying, on whichever path we return from. Telling the
	// leader Success and then crashing without having saved the entries would
	// let it count us toward a majority for entries we no longer hold.
	dirty := false
	defer func() {
		if dirty {
			rf.persist()
		}
	}()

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
		dirty = true
	}
	rf.state = Follower
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	// Rule 2: reject unless we have an entry at PrevLogIndex with a matching
	// term. A rejection isn't an error - it's how the leader discovers how
	// far back our logs diverge. The XTerm/XIndex/XLen hints tell it how far
	// to jump, so it needn't probe one index at a time.

	// 3D: the leader is probing below our snapshot boundary, where we have
	// nothing left to check against. Point it at where our log now starts.
	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.Success = false
		reply.XTerm = -1
		reply.XLen = rf.lastIncludedIndex + 1
		return
	}
	if args.PrevLogIndex > rf.lastLogIndex() {
		// We're simply too short: there's nothing at PrevLogIndex at all.
		reply.Success = false
		reply.XTerm = -1
		reply.XLen = rf.lastLogIndex() + 1
		return
	}
	if rf.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		// We have an entry there, but from the wrong term. Report that term and
		// the first index of its run, so the leader can skip the whole run.
		conflictTerm := rf.termAt(args.PrevLogIndex)
		first := args.PrevLogIndex
		for first > rf.lastIncludedIndex+1 && rf.termAt(first-1) == conflictTerm {
			first--
		}

		reply.Success = false
		reply.XTerm = conflictTerm
		reply.XIndex = first
		reply.XLen = rf.lastLogIndex() + 1
		return
	}

	// Rules 3 and 4: walk the incoming entries and only truncate at a GENUINE
	// conflict. Never blindly truncate to PrevLogIndex+1 and append - a
	// delayed or duplicated RPC carrying a shorter Entries slice would then
	// erase entries we already hold, including committed ones.
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx <= rf.lastIncludedIndex {
			// Already folded into our snapshot; nothing to check or store.
			continue
		}
		if idx > rf.lastLogIndex() {
			// Past the end of our log: take everything remaining.
			rf.log = append(rf.log, args.Entries[i:]...)
			dirty = true
			break
		}
		if rf.termAt(idx) != entry.Term {
			// Real conflict: drop this entry and all that follow it.
			rf.log = append(rf.log[:rf.idxToSlice(idx)], args.Entries[i:]...)
			dirty = true
			break
		}
		// Same index, same term: we already have this entry. Leave it.
	}

	// Rule 5: adopt the leader's commit point, but never past the last entry
	// this RPC actually told us about.
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, args.PrevLogIndex+len(args.Entries))
		rf.applyCond.Signal()
	}

	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// 3D: InstallSnapshot replaces AppendEntries when a follower needs entries the
// leader has already discarded. The whole snapshot goes in one RPC - the
// paper's offset/chunking scheme is explicitly out of scope for this lab.
type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	rf.state = Follower
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	// A stale or duplicate snapshot must never drag our state backward.
	if args.LastIncludedIndex <= rf.lastIncludedIndex ||
		args.LastIncludedIndex <= rf.commitIndex {
		rf.persist()
		return
	}

	// If we can still prove our log agrees at the snapshot boundary, keep the
	// tail beyond it; otherwise nothing we hold is trustworthy, so start over.
	// Both branches copy into a fresh slice so the old array can be collected.
	if args.LastIncludedIndex < rf.lastLogIndex() &&
		rf.termAt(args.LastIncludedIndex) == args.LastIncludedTerm {
		tail := rf.log[rf.idxToSlice(args.LastIncludedIndex):]
		kept := make([]LogEntry, len(tail))
		copy(kept, tail)
		rf.log = kept
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}
	// Slot 0 is the sentinel standing at the new boundary.
	rf.log[0] = LogEntry{Term: args.LastIncludedTerm, Command: nil}

	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshot = args.Data

	// Everything through the boundary is committed and, as far as the service
	// is concerned, already applied once it ingests the snapshot.
	rf.commitIndex = args.LastIncludedIndex
	rf.lastApplied = args.LastIncludedIndex

	rf.persist()

	// Hand it to the applier rather than sending here: one goroutine owns
	// applyCh, which is what keeps delivery ordered.
	rf.pendingSnapshot = &raftapi.ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Data,
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	rf.applyCond.Signal()
}

// sendSnapshotTo ships our snapshot to a follower that has fallen behind the
// start of our log. Caller must hold rf.mu.
func (rf *Raft) sendSnapshotTo(peer int) {
	args := &InstallSnapshotArgs{
		Term:              rf.currentTerm,
		LeaderId:          rf.me,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Data:              rf.snapshot,
	}

	go func() {
		var reply InstallSnapshotReply
		if !rf.peers[peer].Call("Raft.InstallSnapshot", args, &reply) {
			return
		}

		rf.mu.Lock()
		defer rf.mu.Unlock()

		if reply.Term > rf.currentTerm {
			rf.stepDown(reply.Term)
			return
		}

		// The lock was released across the RPC, so this reply is only
		// meaningful if we're still the leader of the term we sent in.
		if rf.state != Leader || rf.currentTerm != args.Term {
			return
		}

		// The follower now holds everything through the snapshot boundary.
		if match := args.LastIncludedIndex; match > rf.matchIndex[peer] {
			rf.matchIndex[peer] = match
			rf.nextIndex[peer] = match + 1
		}
	}()
}

// stepDown reverts to follower at a newly discovered higher term.
// Caller must hold rf.mu.
func (rf *Raft) stepDown(term int) {
	rf.currentTerm = term
	rf.state = Follower
	rf.votedFor = -1
	rf.resetElectionTimer()
	rf.persist() // 3C: covers every caller - both RPC reply goroutines
}

// startElection becomes a candidate for the next term and asks every peer
// for a vote. Caller must hold rf.mu. The RPCs themselves run in their own
// goroutines, so the lock is never held across a Call().
func (rf *Raft) startElection() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimer()
	rf.persist() // 3C: new term and self-vote must survive a crash

	// Snapshot the term we're campaigning in. Replies that arrive after
	// this term has moved on must be ignored, so we compare against this.
	term := rf.currentTerm
	voteArgs := &RequestVoteArgs{
		Term:         term,
		CandidateId:  rf.me,
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.lastLogTerm(),
	}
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

	// A fresh leader has no idea what followers hold, so assume they're
	// caught up and let the consistency check walk nextIndex back.
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	for peer := range rf.peers {
		rf.nextIndex[peer] = rf.lastLogIndex() + 1
		rf.matchIndex[peer] = 0
	}

	rf.broadcastAppendEntries()
}

// broadcastAppendEntries brings every follower's log closer to ours, sending
// whatever entries that follower is missing (none, for a pure heartbeat).
// Caller must hold rf.mu.
func (rf *Raft) broadcastAppendEntries() {
	rf.lastBroadcast = time.Now()

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}

		// 3D: we've already discarded what this follower needs next, so there
		// is no PrevLogTerm we could send. Ship the snapshot instead; backing
		// up further is impossible, not merely slow.
		if rf.nextIndex[peer] <= rf.lastIncludedIndex {
			rf.sendSnapshotTo(peer)
			continue
		}

		prevLogIndex := rf.nextIndex[peer] - 1
		args := &AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderId:     rf.me,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  rf.termAt(prevLogIndex),
			LeaderCommit: rf.commitIndex,
		}
		// Send only what this follower lacks - re-sending the whole log every
		// heartbeat would blow TestRPCBytes3B. Copy it, since rf.log can be
		// reallocated by an append while this RPC is in flight.
		if n := rf.lastLogIndex() + 1 - rf.nextIndex[peer]; n > 0 {
			args.Entries = make([]LogEntry, n)
			copy(args.Entries, rf.log[rf.idxToSlice(rf.nextIndex[peer]):])
		}

		go func(peer int, args *AppendEntriesArgs) {
			var reply AppendEntriesReply
			if !rf.sendAppendEntries(peer, args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.stepDown(reply.Term)
				return
			}

			// The lock was released across the RPC, so this reply is only
			// meaningful if we're still the leader of the term we sent in.
			if rf.state != Leader || rf.currentTerm != args.Term {
				return
			}

			if reply.Success {
				// Derive match from what we actually SENT, not from the
				// current log length - the log may have grown since.
				if match := args.PrevLogIndex + len(args.Entries); match > rf.matchIndex[peer] {
					rf.matchIndex[peer] = match
					rf.nextIndex[peer] = match + 1
				}
				rf.advanceCommitIndex()
			} else if args.PrevLogIndex == rf.nextIndex[peer]-1 {
				// Consistency check failed: jump nextIndex past the whole
				// conflicting run and retry on the next heartbeat. The guard
				// drops stale rejections - ones answering a probe we've since
				// moved past - which would otherwise undo real progress.
				rf.backUpNextIndex(peer, &reply)
			}
		}(peer, args)
	}
}

// backUpNextIndex handles a rejected AppendEntries by moving nextIndex[peer]
// to where the follower's hints say our logs could still agree, rather than
// one index at a time. Walking back singly costs one heartbeat (100ms) per
// entry, which is far too slow once a follower is hundreds of entries behind.
// Caller must hold rf.mu.
func (rf *Raft) backUpNextIndex(peer int, reply *AppendEntriesReply) {
	next := 1

	switch {
	case reply.XTerm == -1:
		// The follower's log ends before PrevLogIndex, or starts after it.
		// Either way XLen says where to resume.
		next = reply.XLen

	default:
		// The follower has a conflicting entry from term XTerm. If we know that
		// term, our logs may agree up to our last entry of it. If we've never
		// seen it, every follower entry in that run is bogus, so skip the whole
		// run in one step.
		last := -1
		for i := rf.lastLogIndex(); i > rf.lastIncludedIndex; i-- {
			t := rf.termAt(i)
			if t == reply.XTerm {
				last = i
				break
			}
			if t < reply.XTerm {
				break // terms only decrease going back; XTerm isn't here
			}
		}
		if last >= 0 {
			next = last + 1
		} else {
			next = reply.XIndex
		}
	}

	if next < 1 {
		next = 1
	}
	// If this lands at or below our snapshot boundary, the next broadcast
	// sends an InstallSnapshot instead of trying to append.
	rf.nextIndex[peer] = next
}

// advanceCommitIndex moves commitIndex to the highest entry replicated on a
// majority. Caller must hold rf.mu.
func (rf *Raft) advanceCommitIndex() {
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		// Figure 8: a leader must never commit an entry from an earlier term
		// just because it sits on a majority - such an entry can still be
		// overwritten. Earlier-term entries commit implicitly once one of our
		// own term's entries does. Log terms never decrease, so once we see
		// an older term, every lower index is older too.
		if rf.termAt(n) != rf.currentTerm {
			break
		}

		count := 1 // ourselves
		for peer := range rf.peers {
			if peer != rf.me && rf.matchIndex[peer] >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			rf.applyCond.Signal()
			return
		}
	}
}

// applier delivers committed entries to the service in index order, exactly
// once. It is the only sender on applyCh, which is what keeps that order.
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	for !rf.killed() {
		// 3D: an installed snapshot jumps the service straight to the new
		// boundary, so it must go up before any further commands.
		if rf.pendingSnapshot != nil {
			msg := *rf.pendingSnapshot
			rf.pendingSnapshot = nil

			rf.mu.Unlock()
			rf.applyCh <- msg
			rf.mu.Lock()
			continue
		}

		// Nothing below the boundary survives to be applied.
		if rf.lastApplied < rf.lastIncludedIndex {
			rf.lastApplied = rf.lastIncludedIndex
		}

		if rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
			continue
		}

		rf.lastApplied++
		msg := raftapi.ApplyMsg{
			CommandValid: true,
			Command:      rf.log[rf.idxToSlice(rf.lastApplied)].Command,
			CommandIndex: rf.lastApplied,
		}

		// applyCh is unbuffered and its consumer makes an RPC per message, so
		// it can block for a long time. Never hold the lock across the send.
		rf.mu.Unlock()
		rf.applyCh <- msg
		rf.mu.Lock()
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
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader {
		return -1, -1, false
	}

	// Append locally and return the index immediately; replication happens on
	// the next heartbeat, and commitment may never happen at all if we lose
	// leadership. Assigning the index under the lock is what makes concurrent
	// Start() calls get distinct, gapless indices.
	rf.log = append(rf.log, LogEntry{Command: command, Term: rf.currentTerm})
	rf.persist() // 3C: don't hand out an index for an entry we could forget

	return rf.lastLogIndex(), rf.currentTerm, true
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
// save its persisted state, and also initially holds the most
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

	// Sentinel at slice 0 so real entries start at 1 and PrevLogIndex=0 is
	// always valid. 3D moves what this sentinel stands for to
	// lastIncludedIndex; until a snapshot exists that is still 0.
	rf.log = []LogEntry{{Term: 0}}
	rf.lastIncludedIndex = 0
	rf.lastIncludedTerm = 0
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.applyCh = applyCh
	rf.applyCond = sync.NewCond(&rf.mu)

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// 3D: hold the snapshot in memory so later persists re-save rather than
	// erase it, and resume from the boundary - nothing below it exists any
	// more, so applying from 0 would read trimmed entries.
	rf.snapshot = persister.ReadSnapshot()
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex

	// start ticker goroutine to start elections
	go rf.ticker()

	// deliver committed entries to the service
	go rf.applier()

	return rf
}
