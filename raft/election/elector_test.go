package election

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"
)

const step = 50 * time.Millisecond

type packet struct {
	from, to PlayerID
	msg      Message
}

// entry is the end of a player's log.
type entry struct{ index, term uint64 }

type world struct {
	t       *testing.T
	now     time.Time
	ids     []PlayerID
	nodes   map[PlayerID]*Elector
	last    map[PlayerID]entry
	dead    map[PlayerID]bool
	links   map[[2]PlayerID]bool
	queue   []packet
	events  map[PlayerID][]Event
	winners map[uint64]PlayerID
	rng     *rand.Rand
}

func newWorld(t *testing.T, n int) *world {
	t.Helper()
	w := &world{
		t: t, now: time.Unix(1000, 0),
		nodes: map[PlayerID]*Elector{}, last: map[PlayerID]entry{},
		dead: map[PlayerID]bool{}, links: map[[2]PlayerID]bool{},
		events: map[PlayerID][]Event{}, winners: map[uint64]PlayerID{1: "A"},
	}
	for i := range n {
		w.ids = append(w.ids, PlayerID(rune('A'+i)))
	}
	for _, id := range w.ids {
		e, err := NewElector(Config{
			ID: id, Players: w.ids, Leader: "A", Start: w.now,
			LastEntry: func() (index, term uint64) { return w.last[id].index, w.last[id].term },
		})
		if err != nil {
			t.Fatal(err)
		}
		w.nodes[id] = e
		for _, other := range w.ids {
			if other != id {
				w.links[key(id, other)] = true
			}
		}
	}
	return w
}

func key(a, b PlayerID) [2]PlayerID {
	if a > b {
		a, b = b, a
	}
	return [2]PlayerID{a, b}
}

func (w *world) handle(id PlayerID, out Output) {
	w.t.Helper()
	for _, m := range out.Messages {
		w.queue = append(w.queue, packet{id, m.To, m.Msg})
	}
	for _, ev := range out.Events {
		w.events[id] = append(w.events[id], ev)
		if ev.Type == LeaderElected {
			if old, ok := w.winners[ev.Term]; ok && old != ev.Leader {
				w.t.Fatalf("two leaders in term %d: %s and %s", ev.Term, old, ev.Leader)
			}
			w.winners[ev.Term] = ev.Leader
		}
	}
}

func (w *world) link(a, b PlayerID) {
	if a == b || w.dead[a] || w.dead[b] || w.links[key(a, b)] {
		return
	}
	w.links[key(a, b)] = true
	w.handle(a, w.nodes[a].PeerUp(b))
	w.handle(b, w.nodes[b].PeerUp(a))
}

func (w *world) cut(a, b PlayerID) {
	if !w.links[key(a, b)] {
		return
	}
	delete(w.links, key(a, b))
	w.queue = slices.DeleteFunc(w.queue, func(p packet) bool { return key(p.from, p.to) == key(a, b) })
	if !w.dead[a] {
		w.handle(a, w.nodes[a].PeerDown(b))
	}
	if !w.dead[b] {
		w.handle(b, w.nodes[b].PeerDown(a))
	}
}

func (w *world) isolate(id PlayerID) {
	for _, p := range w.ids {
		if p != id {
			w.cut(id, p)
		}
	}
}

func (w *world) crash(id PlayerID) {
	w.dead[id] = true
	w.isolate(id)
}

func (w *world) linkAll(ids ...PlayerID) {
	for i, a := range ids {
		for _, b := range ids[i+1:] {
			w.link(a, b)
		}
	}
}

func (w *world) deliver() {
	for n := 0; len(w.queue) > 0; n++ {
		if n > 10000 {
			w.t.Fatal("message storm")
		}
		i := 0
		if w.rng != nil {
			i = w.rng.Intn(len(w.queue))
		}
		p := w.queue[i]
		w.queue = slices.Delete(w.queue, i, i+1)
		if w.rng != nil && w.rng.Intn(5) == 0 {
			continue
		}
		w.handle(p.to, w.nodes[p.to].Receive(p.from, p.msg))
	}
}

func (w *world) run(d time.Duration) {
	w.t.Helper()
	w.deliver()
	for end := w.now.Add(d); w.now.Before(end); {
		w.now = w.now.Add(step)
		for _, id := range w.ids {
			if !w.dead[id] {
				w.handle(id, w.nodes[id].Tick(w.now))
			}
		}
		w.deliver()
	}
}

func (w *world) wantLeader(want PlayerID, term uint64, ids ...PlayerID) {
	w.t.Helper()
	for _, id := range ids {
		got, gotTerm, ok := w.nodes[id].Leader()
		if got != want || gotTerm != term || ok != (want != "") {
			w.t.Errorf("%s sees leader %q in term %d, want %q in term %d", id, got, gotTerm, want, term)
		}
	}
}

func TestLeaderStaysWhileConnected(t *testing.T) {
	w := newWorld(t, 5)
	w.last["C"] = entry{100, 1}
	w.run(time.Minute)
	w.wantLeader("A", 1, w.ids...)
	if len(w.events) != 0 {
		t.Errorf("unexpected events: %v", w.events)
	}
}

func TestLeaderCrashElectsNextInLine(t *testing.T) {
	for n := 3; n <= 5; n++ {
		t.Run(fmt.Sprint(n, " players"), func(t *testing.T) {
			w := newWorld(t, n)
			w.crash("A")
			w.run(5 * time.Second)
			w.wantLeader("B", 2, w.ids[1:]...)
			want := []Event{{LeaderLost, "A", 1}, {LeaderElected, "B", 2}}
			for _, id := range w.ids[1:] {
				if !slices.Equal(w.events[id], want) {
					t.Errorf("%s events = %v, want %v", id, w.events[id], want)
				}
			}
		})
	}
}

func TestTwoPlayersCannotElectAlone(t *testing.T) {
	w := newWorld(t, 2)
	w.crash("A")
	w.run(time.Minute)
	w.wantLeader("", 1, "B")
}

func TestLeaderAndNextInLineCrashTogether(t *testing.T) {
	w := newWorld(t, 5)
	w.crash("A")
	w.crash("B")
	w.run(5 * time.Second)
	w.wantLeader("C", 2, "C", "D", "E")
}

func TestElectionWithBrokenLinkBetweenVoters(t *testing.T) {
	w := newWorld(t, 5)
	w.cut("B", "C")
	w.crash("A")
	w.run(5 * time.Second)
	w.wantLeader("B", 2, "B", "D", "E")
	w.wantLeader("", 2, "C")

	w.link("B", "C")
	w.run(step)
	w.wantLeader("B", 2, "B", "C", "D", "E")
}

func TestStalePlayerCannotWin(t *testing.T) {
	w := newWorld(t, 4)
	w.last = map[PlayerID]entry{"B": {9, 1}, "C": {5, 2}, "D": {5, 2}}
	w.crash("A")
	w.run(5 * time.Second)
	w.wantLeader("C", 2, "B", "C", "D")
}

func TestVoteComparesLastTermThenIndex(t *testing.T) {
	ours := entry{5, 3}
	for _, tc := range []struct {
		name   string
		theirs entry
		want   bool
	}{
		{"newer term, shorter log", entry{2, 4}, true},
		{"older term, longer log", entry{9, 2}, false},
		{"same term, longer log", entry{6, 3}, true},
		{"same term, same length", entry{5, 3}, true},
		{"same term, shorter log", entry{4, 3}, false},
	} {
		for _, typ := range []MessageType{PreVote, VoteRequest} {
			w := newWorld(t, 3)
			w.last["C"] = ours
			w.crash("A")
			out := w.nodes["C"].Receive("B", Message{
				Type: typ, Term: 2, LastIndex: tc.theirs.index, LastTerm: tc.theirs.term,
			})
			if len(out.Messages) != 1 || out.Messages[0].Msg.Granted != tc.want {
				t.Errorf("%s, message type %d: sent %v, want granted = %v", tc.name, typ, out.Messages, tc.want)
			}
		}
	}
}

func TestOneBrokenLinkDoesNotUnseatLeader(t *testing.T) {
	w := newWorld(t, 5)
	w.cut("A", "B")
	w.run(30 * time.Second)
	w.wantLeader("A", 1, "A", "C", "D", "E")
	w.wantLeader("", 1, "B")

	w.link("A", "B")
	w.run(step)
	w.wantLeader("A", 1, w.ids...)
}

func TestLeaderReturnsWithinGrace(t *testing.T) {
	w := newWorld(t, 3)
	w.isolate("A")
	w.run(DefaultReconnectGrace / 2)
	w.link("A", "B")
	w.link("A", "C")
	w.run(10 * time.Second)
	w.wantLeader("A", 1, w.ids...)
}

func TestOldLeaderReturnsAsFollowerAtBackOfLine(t *testing.T) {
	w := newWorld(t, 5)
	w.isolate("A")
	w.run(5 * time.Second)
	w.wantLeader("B", 2, "B", "C", "D", "E")
	w.wantLeader("", 1, "A")
	if want := []Event{{SteppedDown, "A", 1}}; !slices.Equal(w.events["A"], want) {
		t.Errorf("A events = %v, want %v", w.events["A"], want)
	}

	w.linkAll(w.ids...)
	w.run(5 * time.Second)
	w.wantLeader("B", 2, w.ids...)

	w.crash("B")
	w.run(5 * time.Second)
	w.wantLeader("C", 3, "A", "C", "D", "E")
}

func TestLeaderReturnsMidVote(t *testing.T) {
	w := newWorld(t, 3)
	w.isolate("A")
	w.handle("B", w.nodes["B"].Receive("C", Message{Type: VoteRequest, Term: 2}))
	w.crash("C")
	w.link("A", "B")
	w.run(5 * time.Second)

	a, term, ok := w.nodes["A"].Leader()
	if !ok || term < 3 {
		t.Fatalf("A sees leader %q in term %d, want one in term 3 or later", a, term)
	}
	w.wantLeader(a, term, "A", "B")
}

func TestOneVotePerTerm(t *testing.T) {
	w := newWorld(t, 4)
	w.crash("A")
	d := w.nodes["D"]
	vote := func(from PlayerID) bool {
		out := d.Receive(from, Message{Type: VoteRequest, Term: 2})
		return len(out.Messages) == 1 && out.Messages[0].Msg.Granted
	}
	if !vote("B") {
		t.Error("first request refused")
	}
	if vote("C") {
		t.Error("voted twice in one term")
	}
	if !vote("B") {
		t.Error("repeated request from the same candidate refused")
	}
}

func TestSplitVoteResolves(t *testing.T) {
	w := newWorld(t, 5)
	w.crash("A")
	for _, c := range []PlayerID{"B", "C"} {
		e := w.nodes[c]
		e.role, e.term, e.votedFor = candidate, 2, c
		e.votes = map[PlayerID]bool{c: true}
		e.campaignAfter(e.cfg.ElectionTimeout)
	}
	w.handle("D", w.nodes["D"].Receive("B", Message{Type: VoteRequest, Term: 2}))
	w.handle("E", w.nodes["E"].Receive("C", Message{Type: VoteRequest, Term: 2}))
	w.deliver()
	w.wantLeader("", 2, "B", "C", "D", "E")

	w.run(10 * time.Second)
	id, term, ok := w.nodes["B"].Leader()
	if !ok {
		t.Fatal("split vote never resolved")
	}
	w.wantLeader(id, term, "B", "C", "D", "E")
}

func TestGameShrinksWithRoster(t *testing.T) {
	w := newWorld(t, 5)
	alive := slices.Clone(w.ids)
	for len(alive) > 2 {
		w.crash(alive[0])
		alive = alive[1:]
		w.run(5 * time.Second)
		for _, id := range alive {
			out, err := w.nodes[id].SetRoster(alive)
			if err != nil {
				t.Fatal(err)
			}
			w.handle(id, out)
		}
		w.run(5 * time.Second)
		_, term, _ := w.nodes[alive[0]].Leader()
		w.wantLeader(alive[0], term, alive...)
	}
}

func TestSetRosterRejectsBadChanges(t *testing.T) {
	e := newWorld(t, 4).nodes["B"]
	for _, players := range [][]PlayerID{nil, {"A", "B"}, {"A", "B", "C", "C"}, {"A", "B", "C", ""}} {
		if _, err := e.SetRoster(players); err == nil {
			t.Errorf("SetRoster(%q) succeeded", players)
		}
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	now := time.Unix(1, 0)
	ab := []PlayerID{"A", "B"}
	for name, cfg := range map[string]Config{
		"no players":      {ID: "A", Start: now},
		"not in roster":   {ID: "Z", Players: ab, Start: now},
		"unknown leader":  {ID: "A", Players: ab, Leader: "Z", Start: now},
		"duplicate":       {ID: "A", Players: []PlayerID{"A", "A"}, Start: now},
		"no start time":   {ID: "A", Players: ab},
		"negative timing": {ID: "A", Players: ab, Start: now, Stagger: -1},
	} {
		if _, err := NewElector(cfg); err == nil {
			t.Errorf("%s: New succeeded", name)
		}
	}
}

func TestRandomFaults(t *testing.T) {
	for seed := range int64(2000) {
		rng := rand.New(rand.NewSource(seed))
		w := newWorld(t, 3+rng.Intn(3))
		w.rng = rng
		for range 60 {
			a, b := w.ids[rng.Intn(len(w.ids))], w.ids[rng.Intn(len(w.ids))]
			switch rng.Intn(5) {
			case 0:
				w.isolate(a)
			case 1, 2:
				w.cut(a, b)
			default:
				w.link(a, b)
			}
			end := w.last[a]
			end.index += uint64(rng.Intn(2))
			end.term += uint64(rng.Intn(4) / 3)
			w.last[a] = end
			w.run(time.Duration(rng.Intn(1500)) * time.Millisecond)
		}

		w.rng = nil
		w.linkAll(w.ids...)
		w.run(20 * time.Second)
		id, term, ok := w.nodes["A"].Leader()
		if !ok {
			t.Fatalf("seed %d: no leader after healing", seed)
		}
		w.wantLeader(id, term, w.ids...)
		if t.Failed() {
			t.Fatalf("seed %d: players disagree after healing", seed)
		}
	}
}
