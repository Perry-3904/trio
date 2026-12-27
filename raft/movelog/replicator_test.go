package movelog

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/sneera-p/trio/raft/election"
)

type id = election.PlayerID

const step = 50 * time.Millisecond

// packet carries either an election message or a log message.
type packet struct {
	from, to id
	vote     *election.Message
	log      *Message
}

// world runs a real Elector and a Replicator for each player.
type world struct {
	t        *testing.T
	now      time.Time
	ids      []id
	electors map[id]*election.Elector
	reps     map[id]*Replicator
	logs     map[id]*Log
	dead     map[id]bool
	links    map[[2]id]bool
	queue    []packet
	rng      *rand.Rand         // when set, packets are lost, repeated and reordered
	dropLog  func(Message) bool // when set, chooses log messages to lose
	decided  []Entry            // the first entry committed at each index, by anyone
	seen     map[id]uint64      // each player's commit index when last observed
}

func newWorld(t *testing.T, n int) *world {
	t.Helper()
	w := &world{
		t: t, now: time.Unix(1000, 0),
		electors: map[id]*election.Elector{}, reps: map[id]*Replicator{}, logs: map[id]*Log{},
		dead: map[id]bool{}, links: map[[2]id]bool{}, seen: map[id]uint64{},
	}
	for i := range n {
		w.ids = append(w.ids, id(rune('A'+i)))
	}
	for _, p := range w.ids {
		log := &Log{}
		e, err := election.NewElector(election.Config{
			ID: p, Players: w.ids, Leader: "A", Start: w.now,
			LastEntry: log.LastEntry,
		})
		if err != nil {
			t.Fatal(err)
		}
		r, err := NewReplicator(Config{ID: p, Players: w.ids, Log: log, Start: w.now})
		if err != nil {
			t.Fatal(err)
		}
		w.electors[p], w.reps[p], w.logs[p] = e, r, log
		for _, q := range w.ids {
			if p != q {
				w.links[key(p, q)] = true
			}
		}
	}
	for _, p := range w.ids {
		leader, term, _ := w.electors[p].Leader()
		w.send(p, w.reps[p].SetLeader(leader, term))
	}
	return w
}

func key(a, b id) [2]id {
	if a > b {
		a, b = b, a
	}
	return [2]id{a, b}
}

// observe fails the test if p's commit index fell, or if p committed a different
// entry from the one first committed at that index.
func (w *world) observe(p id) {
	w.t.Helper()
	commit := w.logs[p].CommitIndex()
	if commit < w.seen[p] {
		w.t.Fatalf("%s: commit index fell from %d to %d", p, w.seen[p], commit)
	}
	for i := w.seen[p] + 1; i <= commit; i++ {
		e, ok := w.logs[p].EntryAtIndex(i)
		if !ok {
			w.t.Fatalf("%s committed index %d without holding it", p, i)
		}
		if i > uint64(len(w.decided)) {
			w.decided = append(w.decided, e)
		}
	}
	w.wantDecided(p, w.seen[p], commit)
	w.seen[p] = commit
}

// wantDecided checks that p holds the decided entries after index from, up to to.
func (w *world) wantDecided(p id, from, to uint64) {
	w.t.Helper()
	for _, d := range w.decided[from:to] {
		e, ok := w.logs[p].EntryAtIndex(d.Index)
		if !ok || e.Term != d.Term || !bytes.Equal(e.Move, d.Move) {
			w.t.Fatalf("%s has %v at index %d, but %v was committed", p, e, d.Index, d)
		}
	}
}

func (w *world) wantCommit(want uint64, ids ...id) {
	w.t.Helper()
	for _, p := range ids {
		if got := w.logs[p].CommitIndex(); got != want {
			w.t.Errorf("%s has commit index %d, want %d", p, got, want)
		}
	}
}

// send queues what a player's replicator returned, after checking its commits.
func (w *world) send(from id, out []Outbound) {
	w.t.Helper()
	w.observe(from)
	for _, o := range out {
		w.queue = append(w.queue, packet{from: from, to: o.To, log: &o.Msg})
	}
}

func (w *world) handle(p id, out election.Output) {
	for _, o := range out.Messages {
		w.queue = append(w.queue, packet{from: p, to: o.To, vote: &o.Msg})
	}
	for _, ev := range out.Events {
		leader := ev.Leader
		if ev.Type != election.LeaderElected {
			leader = ""
		}
		if leader == p { // a new leader must hold every committed entry
			w.wantDecided(p, 0, uint64(len(w.decided)))
		}
		w.send(p, w.reps[p].SetLeader(leader, ev.Term))
	}
}

func (w *world) link(a, b id) {
	if a == b || w.dead[a] || w.dead[b] || w.links[key(a, b)] {
		return
	}
	w.links[key(a, b)] = true
	for _, e := range [][2]id{{a, b}, {b, a}} {
		w.handle(e[0], w.electors[e[0]].PeerUp(e[1]))
		w.send(e[0], w.reps[e[0]].PeerUp(e[1]))
	}
}

func (w *world) cut(a, b id) {
	if !w.links[key(a, b)] {
		return
	}
	delete(w.links, key(a, b))
	w.queue = slices.DeleteFunc(w.queue, func(p packet) bool { return key(p.from, p.to) == key(a, b) })
	for _, e := range [][2]id{{a, b}, {b, a}} {
		if !w.dead[e[0]] {
			w.reps[e[0]].PeerDown(e[1])
			w.handle(e[0], w.electors[e[0]].PeerDown(e[1]))
		}
	}
}

func (w *world) isolate(p id) {
	for _, q := range w.ids {
		if p != q {
			w.cut(p, q)
		}
	}
}

func (w *world) crash(p id) {
	w.dead[p] = true
	w.isolate(p)
}

func (w *world) linkAll() {
	for i, a := range w.ids {
		for _, b := range w.ids[i+1:] {
			w.link(a, b)
		}
	}
}

func (w *world) deliver() {
	w.t.Helper()
	for n := 0; len(w.queue) > 0; n++ {
		if n > 10000 {
			w.t.Fatal("message storm")
		}
		i := 0
		if w.rng != nil {
			i = w.rng.Intn(len(w.queue))
		}
		p := w.queue[i]
		fate := -1
		if w.rng != nil {
			fate = w.rng.Intn(10)
		}
		if fate != 0 { // fate 0 delivers it but leaves a copy queued
			w.queue = slices.Delete(w.queue, i, i+1)
		}
		if fate == 1 || fate == 2 || (p.log != nil && w.dropLog != nil && w.dropLog(*p.log)) {
			continue
		}
		if p.vote != nil {
			w.handle(p.to, w.electors[p.to].Receive(p.from, *p.vote))
		} else {
			w.send(p.to, w.reps[p.to].Receive(p.from, *p.log))
		}
	}
}

func (w *world) run(d time.Duration) {
	w.t.Helper()
	w.deliver()
	for end := w.now.Add(d); w.now.Before(end); {
		w.now = w.now.Add(step)
		for _, p := range w.ids {
			if !w.dead[p] {
				w.handle(p, w.electors[p].Tick(w.now))
				w.send(p, w.reps[p].Tick(w.now))
			}
		}
		w.deliver()
	}
}

func (w *world) propose(p id, move string) {
	w.t.Helper()
	_, out, err := w.reps[p].ProposeMove([]byte(move))
	if err != nil {
		w.t.Fatalf("%s cannot propose: %v", p, err)
	}
	w.send(p, out)
}

func (w *world) wantLog(want string, ids ...id) {
	w.t.Helper()
	for _, p := range ids {
		if got := moves(w.logs[p]); got != want {
			w.t.Errorf("%s has log %q, want %q", p, got, want)
		}
	}
}

// check tests what must hold at every moment, even during faults.
func (w *world) check() {
	w.t.Helper()
	for i, a := range w.ids {
		w.observe(a)
		w.wantDecided(a, 0, w.logs[a].CommitIndex())
		ea := w.logs[a].entries
		for j, e := range ea {
			if first := j == 0 || ea[j-1].Term != e.Term; first != e.IsNoOp() {
				w.t.Fatalf("%s: index %d breaks one no-op at the start of each term: %v", a, e.Index, ea)
			}
		}
		for _, b := range w.ids[i+1:] {
			eb := w.logs[b].entries
			agreed := false
			for j := min(len(ea), len(eb)) - 1; j >= 0; j-- {
				agreed = agreed || ea[j].Term == eb[j].Term
				if agreed && (ea[j].Term != eb[j].Term || !bytes.Equal(ea[j].Move, eb[j].Move)) {
					w.t.Fatalf("%s and %s differ at index %d, before a matching entry", a, b, j+1)
				}
			}
		}
	}
}

func TestMoveReachesEveryFollower(t *testing.T) {
	for n := 1; n <= 5; n++ {
		t.Run(fmt.Sprint(n, " players"), func(t *testing.T) {
			w := newWorld(t, n)
			w.propose("A", "x")
			w.propose("A", "y")
			w.deliver()
			w.wantLog("-xy", w.ids...)
			w.check()
		})
	}
}

func TestProposeMoveRejects(t *testing.T) {
	w := newWorld(t, 3)
	if _, _, err := w.reps["B"].ProposeMove([]byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Errorf("follower: err = %v", err)
	}
	if _, _, err := w.reps["A"].ProposeMove(nil); !errors.Is(err, ErrEmptyMove) {
		t.Errorf("empty move: err = %v", err)
	}
	w.deliver()
	w.wantLog("-", w.ids...)
}

func TestOneNoOpPerTerm(t *testing.T) {
	w := newWorld(t, 3)
	r := w.reps["A"]
	if out := r.SetLeader("A", 1); out != nil {
		t.Errorf("repeated SetLeader sent %v", out)
	}
	r.SetLeader("", 1)
	r.SetLeader("A", 1)
	w.wantLog("-", "A")
	r.SetLeader("A", 2)
	w.wantLog("--", "A")
}

func TestLostMessagesAreResent(t *testing.T) {
	for _, lost := range []MessageType{AppendEntries, AppendReply} {
		w := newWorld(t, 3)
		w.dropLog = func(m Message) bool { return m.Type == lost }
		w.propose("A", "x")
		w.deliver()
		if p := w.reps["A"].peers["B"]; p.match != 0 {
			t.Fatalf("match = %d with messages lost", p.match)
		}
		w.dropLog = nil
		w.run(time.Second)
		w.wantLog("-x", w.ids...)
		if p := w.reps["A"].peers["B"]; p.match != 2 || p.next != 3 {
			t.Errorf("peer = %+v, want next 3, match 2", *p)
		}
		if out := w.reps["A"].Tick(w.now.Add(time.Minute)); out != nil {
			t.Errorf("still resending when all are up to date: %v", out)
		}
	}
}

func TestFollowerCatchesUpOnReturn(t *testing.T) {
	w := newWorld(t, 3)
	w.deliver()
	w.isolate("C")
	for _, m := range []string{"x", "y", "z"} {
		w.propose("A", m)
	}
	w.run(5 * time.Second)
	w.wantLog("-xyz", "A", "B")
	w.wantLog("-", "C")

	w.linkAll()
	w.deliver()
	w.wantLog("-xyz", w.ids...)
}

func TestNewLeaderContinuesLog(t *testing.T) {
	w := newWorld(t, 4)
	w.propose("A", "x")
	w.deliver()
	w.crash("A")
	w.run(5 * time.Second)
	w.wantLog("-x-", "B", "C", "D")
	w.propose("B", "y")
	w.deliver()
	w.wantLog("-x-y", "B", "C", "D")
	w.check()
}

func TestOldLeadersExtraMovesAreReplaced(t *testing.T) {
	w := newWorld(t, 3)
	w.propose("A", "x")
	w.deliver()
	w.isolate("A")
	w.propose("A", "p")
	w.propose("A", "q")
	w.run(5 * time.Second)
	w.wantLog("-xpq", "A")
	w.wantLog("-x-", "B", "C")

	w.linkAll()
	w.run(time.Second)
	w.wantLog("-x-", w.ids...)
	w.check()
}

func TestLongerOldLogCannotWin(t *testing.T) {
	w := newWorld(t, 3)
	w.propose("A", "x")
	w.deliver()
	w.isolate("A")
	for _, m := range []string{"p", "q", "r"} {
		w.propose("A", m)
	}
	w.run(5 * time.Second)
	w.propose("B", "y")
	w.deliver()
	w.wantLog("-xpqr", "A")
	w.wantLog("-x-y", "B", "C")

	w.crash("B")
	w.link("A", "C")
	w.run(10 * time.Second)
	w.wantLog("-x-y-", "A", "C")
	if leader, _, _ := w.electors["A"].Leader(); leader != "C" {
		t.Errorf("leader = %q, want C, whose log is shorter but newer", leader)
	}
	w.check()
}

func TestFollowerIgnoresWrongSenderOrTerm(t *testing.T) {
	w := newWorld(t, 3)
	w.deliver()
	w.reps["C"].SetLeader("B", 2)
	for _, tc := range []struct {
		from id
		term uint64
	}{{"A", 1}, {"A", 2}, {"B", 1}, {"B", 3}, {"C", 2}, {"Z", 2}} {
		m := Message{Type: AppendEntries, Term: tc.term, PrevIndex: 1, PrevTerm: 1, Entries: []Entry{entry(2, 1, "x")}}
		if out := w.reps["C"].Receive(tc.from, m); out != nil {
			t.Errorf("answered %s in term %d: %v", tc.from, tc.term, out)
		}
	}
	w.wantLog("-", "C")
}

func TestLeaderIgnoresOldReplies(t *testing.T) {
	w := newWorld(t, 3)
	w.propose("A", "x")
	w.propose("A", "y")
	w.deliver()
	r := w.reps["A"]
	want := peer{next: 4, match: 3, commit: 3}
	for _, m := range []Message{
		{OK: true, Term: 1, Index: 1},
		{OK: true, Term: 1, Index: 99},
		{OK: true, Term: 2, Index: 3},
		{Term: 1, PrevIndex: 1, Index: 0},
		{Term: 1, PrevIndex: 3, Index: 0},
	} {
		m.Type = AppendReply
		if out := r.Receive("B", m); out != nil {
			t.Errorf("%+v: sent %v", m, out)
		}
		if got := *r.peers["B"]; got != want {
			t.Errorf("%+v: peer = %+v, want %+v", m, got, want)
		}
	}
}

func TestCommitNeedsMajority(t *testing.T) {
	for n := 1; n <= 5; n++ {
		t.Run(fmt.Sprint(n, " players"), func(t *testing.T) {
			w := newWorld(t, n)
			w.deliver()
			w.wantCommit(1, w.ids...)

			w.propose("A", "x")
			r := w.reps["A"]
			for i, p := range w.ids {
				copies := i + 1
				if p != "A" {
					r.Receive(p, Message{Type: AppendReply, Term: 1, PrevIndex: 1, OK: true, Index: 2})
				}
				want := uint64(1)
				if copies > n/2 {
					want = 2
				}
				if got := w.logs["A"].CommitIndex(); got != want {
					t.Errorf("%d of %d copies: commit index = %d, want %d", copies, n, got, want)
				}
			}
		})
	}
}

// Raft paper, figure 8: a majority holding an old entry does not make it final.
func TestOldTermEntryCommitsOnlyWithCurrentTerm(t *testing.T) {
	log := &Log{}
	if err := log.MergeEntries(0, 0, []Entry{entry(1, 1, ""), entry(2, 2, "x")}); err != nil {
		t.Fatal(err)
	}
	r, err := NewReplicator(Config{ID: "A", Players: []id{"A", "B", "C"}, Log: log, Start: time.Unix(1, 0)})
	if err != nil {
		t.Fatal(err)
	}
	r.SetLeader("A", 4) // adds a no-op at index 3
	for _, tc := range []struct{ held, want uint64 }{{2, 0}, {3, 3}} {
		r.Receive("B", Message{Type: AppendReply, Term: 4, OK: true, Index: tc.held})
		if got := log.CommitIndex(); got != tc.want {
			t.Errorf("majority holds index %d: commit index = %d, want %d", tc.held, got, tc.want)
		}
	}
}

func TestFollowerCommitsOnlyCheckedEntries(t *testing.T) {
	log := &Log{}
	if err := log.MergeEntries(0, 0, []Entry{entry(1, 1, ""), entry(2, 1, "p"), entry(3, 1, "q")}); err != nil {
		t.Fatal(err)
	}
	r, err := NewReplicator(Config{ID: "C", Players: []id{"A", "B", "C"}, Log: log, Start: time.Unix(1, 0)})
	if err != nil {
		t.Fatal(err)
	}
	r.SetLeader("B", 2)
	out := r.Receive("B", Message{Type: AppendEntries, Term: 2, PrevIndex: 1, PrevTerm: 1, Commit: 3})
	if got := log.CommitIndex(); got != 1 {
		t.Errorf("commit index = %d, want 1: p and q were never checked", got)
	}
	if len(out) != 1 || !out[0].Msg.OK || out[0].Msg.Commit != 1 {
		t.Errorf("reply = %+v, want OK with commit index 1", out)
	}
}

func TestLostCommitNoticeIsResent(t *testing.T) {
	w := newWorld(t, 3)
	w.deliver()
	w.dropLog = func(m Message) bool { return m.Type == AppendEntries && m.Commit == 2 }
	w.propose("A", "x")
	w.deliver()
	w.wantLog("-x", w.ids...)
	w.wantCommit(2, "A")
	w.wantCommit(1, "B", "C")

	w.dropLog = nil
	w.run(time.Second)
	w.wantCommit(2, w.ids...)
}

func TestCommittedMoveSurvivesLeaderCrash(t *testing.T) {
	w := newWorld(t, 3)
	w.deliver()
	// Only A learns that x is committed before it crashes.
	w.dropLog = func(m Message) bool { return m.Type == AppendEntries && m.Commit == 2 }
	w.propose("A", "x")
	w.deliver()
	w.crash("A")
	w.dropLog = nil
	w.wantCommit(2, "A")
	w.wantCommit(1, "B", "C")

	w.run(5 * time.Second)
	w.wantLog("-x-", "B", "C")
	w.wantCommit(3, "B", "C")
	w.check()
}

func TestUncommittedMoveIsReplacedAfterLeaderFails(t *testing.T) {
	w := newWorld(t, 3)
	w.deliver()
	w.isolate("A")
	w.propose("A", "x")
	w.run(5 * time.Second)
	w.propose("B", "y")
	w.run(time.Second)
	w.wantLog("-x", "A")
	w.wantCommit(1, "A")
	w.wantCommit(3, "B", "C")

	w.linkAll()
	w.run(time.Second)
	w.wantLog("--y", w.ids...)
	w.wantCommit(3, w.ids...)
	w.check()
}

func TestRemovingPlayerCanCommit(t *testing.T) {
	w := newWorld(t, 4)
	w.deliver()
	w.isolate("D")
	w.cut("A", "C")
	w.propose("A", "x")
	w.deliver()
	w.wantCommit(1, "A") // 2 of 4 copies

	if err := w.reps["A"].SetPlayers([]id{"A", "B", "C"}); err != nil {
		t.Fatal(err)
	}
	w.wantCommit(2, "A") // 2 of 3
	w.send("A", w.reps["A"].Tick(w.now.Add(time.Second)))
	w.deliver()
	w.wantCommit(2, "B")
}

func TestSetPlayers(t *testing.T) {
	w := newWorld(t, 3)
	w.deliver()
	r := w.reps["A"]
	for _, bad := range [][]id{nil, {"A", ""}, {"A", "A"}} {
		if err := r.SetPlayers(bad); err == nil {
			t.Errorf("SetPlayers(%q) succeeded", bad)
		}
	}
	if err := r.SetPlayers([]id{"A", "B"}); err != nil {
		t.Fatal(err)
	}
	if _, out, _ := r.ProposeMove([]byte("x")); len(out) != 1 || out[0].To != "B" {
		t.Errorf("sent %v, want one message to B", out)
	}
	if err := r.SetPlayers([]id{"A", "B", "D"}); err != nil {
		t.Fatal(err)
	}
	if out := r.PeerUp("D"); len(out) != 1 || out[0].To != "D" {
		t.Errorf("PeerUp(D) sent %v", out)
	}
}

func TestNewReplicatorRejectsBadConfig(t *testing.T) {
	now, ab := time.Unix(1, 0), []id{"A", "B"}
	for name, cfg := range map[string]Config{
		"no players":     {ID: "A", Log: &Log{}, Start: now},
		"not a player":   {ID: "Z", Players: ab, Log: &Log{}, Start: now},
		"no log":         {ID: "A", Players: ab, Start: now},
		"no start time":  {ID: "A", Players: ab, Log: &Log{}},
		"negative retry": {ID: "A", Players: ab, Log: &Log{}, Start: now, RetryInterval: -1},
	} {
		if _, err := NewReplicator(cfg); err == nil {
			t.Errorf("%s: NewReplicator succeeded", name)
		}
	}
}

func TestRandomFaults(t *testing.T) {
	replaced := 0
	for seed := range int64(1000) {
		rng := rand.New(rand.NewSource(seed))
		w := newWorld(t, 3+rng.Intn(3))
		w.rng = rng
		for i := range 60 {
			a, b := w.ids[rng.Intn(len(w.ids))], w.ids[rng.Intn(len(w.ids))]
			switch rng.Intn(5) {
			case 0:
				w.isolate(a)
			case 1, 2:
				w.cut(a, b)
			default:
				w.link(a, b)
			}
			for _, p := range w.ids {
				if w.reps[p].leading() {
					w.propose(p, fmt.Sprintf("%s%d ", p, i))
				}
			}
			before := map[id][]Entry{}
			for _, p := range w.ids {
				before[p] = w.logs[p].EntriesFromIndex(1)
			}
			w.run(time.Duration(rng.Intn(1500)) * time.Millisecond)
			w.check()
			for _, p := range w.ids {
				if n := len(before[p]); n > 0 && !w.logs[p].EntryMatches(before[p][n-1].Index, before[p][n-1].Term) {
					replaced++
				}
			}
		}

		w.rng = nil
		w.linkAll()
		w.run(20 * time.Second)
		w.check()
		for _, p := range w.ids[1:] {
			if !reflect.DeepEqual(w.logs[p].entries, w.logs["A"].entries) {
				t.Fatalf("seed %d: %s and A have different logs after healing", seed, p)
			}
		}
		last, _ := w.logs["A"].LastEntry()
		w.wantCommit(last, w.ids...)
		if last == 0 || t.Failed() {
			t.Fatalf("seed %d: not everything is committed after healing", seed)
		}
	}
	if replaced == 0 {
		t.Error("no conflicting entries were ever replaced, so the test proves little")
	}
}
