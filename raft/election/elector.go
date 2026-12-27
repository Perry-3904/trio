package election

import (
	"errors"
	"fmt"
	"time"
)

const (
	DefaultReconnectGrace = time.Second
	DefaultStagger = 300 * time.Millisecond
	DefaultElectionTimeout = time.Second
)

type Config struct {
	ID PlayerID
	Players []PlayerID
	Leader PlayerID
	Term uint64
	Start time.Time

	LastEntry func() (index, term uint64)

	ReconnectGrace time.Duration
	Stagger time.Duration
	ElectionTimeout time.Duration
}

type role int

const (
	follower role = iota
	preCandidate
	candidate
	leading
)

type Elector struct {
	cfg Config
	roster roster
	now time.Time

	role role
	term uint64
	votedFor PlayerID
	leader PlayerID
	lastLeader PlayerID

	up map[PlayerID]bool
	votes map[PlayerID]bool
	deadline time.Time
	majorityLostAt time.Time
}

func NewElector(cfg Config) (*Elector, error) {
	r, err := newRoster(cfg.Players)
	if err != nil {
		return nil, err
	}
	if !r.has(cfg.ID) {
		return nil, fmt.Errorf("election: player %q is not in the roster", cfg.ID)
	}
	if cfg.Leader != "" && !r.has(cfg.Leader) {
		return nil, fmt.Errorf("election: leader %q is not in the roster", cfg.Leader)
	}
	if cfg.Start.IsZero() {
		return nil, errors.New("election: Start is required")
	}
	if cfg.ReconnectGrace < 0 || cfg.Stagger < 0 || cfg.ElectionTimeout < 0 {
		return nil, errors.New("election: durations must not be negative")
	}
	if cfg.Term == 0 {
		cfg.Term = 1
	}
	if cfg.LastEntry == nil {
		cfg.LastEntry = func() (index, term uint64) { return 0, 0 }
	}
	if cfg.ReconnectGrace == 0 {
		cfg.ReconnectGrace = DefaultReconnectGrace
	}
	if cfg.Stagger == 0 {
		cfg.Stagger = DefaultStagger
	}
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = DefaultElectionTimeout
	}

	e := &Elector{
		cfg: cfg, roster: r, now: cfg.Start,
		term: cfg.Term, votedFor: cfg.Leader,
		leader: cfg.Leader, lastLeader: cfg.Leader,
		up: make(map[PlayerID]bool, len(r)),
	}
	for _, p := range r {
		e.up[p] = true
	}
	switch cfg.Leader {
	case "":
		e.campaignAfter(0)
	case cfg.ID:
		e.role = leading
	}
	return e, nil
}

func (e *Elector) Leader() (id PlayerID, term uint64, ok bool) {
	return e.leader, e.term, e.leader != ""
}

func (e *Elector) PeerUp(id PlayerID) Output {
	var out Output
	if id == e.cfg.ID || !e.roster.has(id) {
		return out
	}
	e.up[id] = true
	switch e.role {
	case leading:
		e.countMajority()
		e.send(&out, id, Message{Type: LeaderAnnounce, Term: e.term})
	case preCandidate, candidate:
		if !e.votes[id] {
			e.send(&out, id, e.request())
		}
	}
	return out
}

func (e *Elector) PeerDown(id PlayerID) Output {
	var out Output
	if id == e.cfg.ID || !e.up[id] {
		return out
	}
	delete(e.up, id)
	if e.role == leading {
		e.countMajority()
	} else if id == e.leader {
		e.forgetLeader(&out, e.cfg.ReconnectGrace)
	}
	return out
}

func (e *Elector) Tick(now time.Time) Output {
	var out Output
	if now.After(e.now) {
		e.now = now
	}
	switch {
	case e.role == leading:
		if !e.majorityLostAt.IsZero() && e.now.Sub(e.majorityLostAt) >= e.cfg.ReconnectGrace {
			e.stepDown(&out)
		}
	case e.leader == "" && e.roster.has(e.cfg.ID) && !e.now.Before(e.deadline):
		e.startPreVote(&out)
	}
	return out
}

// ONLY call if somefucker disconnects or gets kicked. given that we do implement a kicing option
func (e *Elector) SetRoster(players []PlayerID) (Output, error) {
	var out Output
	r, err := newRoster(players)
	if err != nil {
		return out, err
	}
	if e.roster.changes(r) > 1 {
		return out, errors.New("election: change only one player at a time")
	}
	if e.role == leading && !r.has(e.cfg.ID) {
		e.stepDown(&out)
	}
	e.roster = r
	for p := range e.up {
		if p != e.cfg.ID && !r.has(p) {
			delete(e.up, p)
		}
	}
	if e.role == leading {
		e.countMajority()
	} else if e.leader != "" && !r.has(e.leader) {
		e.forgetLeader(&out, 0)
	}
	return out, nil
}

func (e *Elector) Receive(from PlayerID, m Message) Output {
	var out Output
	if from == e.cfg.ID || !e.up[from] || !e.roster.has(from) || !e.roster.has(e.cfg.ID) {
		return out
	}
	switch m.Type {
	case PreVote, VoteRequest:
		e.onRequest(&out, from, m)
	case PreVoteReply:
		e.onReply(&out, from, m, preCandidate, e.term+1)
	case VoteReply:
		e.onReply(&out, from, m, candidate, e.term)
	case LeaderAnnounce:
		e.onAnnounce(&out, from, m)
	case StaleTerm:
		if e.role == leading && m.Term > e.term {
			e.stepDown(&out)
			e.adoptTerm(m.Term)
		}
	case Resign:
		if from == e.leader && m.Term == e.term {
			e.forgetLeader(&out, 0)
		}
	}
	return out
}

func (e *Elector) onRequest(out *Output, from PlayerID, m Message) {
	if from == e.leader && m.Term > e.term {
		e.forgetLeader(out, 0)
	}
	if e.role == leading && e.majorityLostAt.IsZero() {
		e.send(out, from, Message{Type: LeaderAnnounce, Term: e.term})
		return
	}

	free := e.leader == "" || e.role == leading
	current := e.candidateIsUpToDate(m)

	if m.Type == PreVote {
		reply := Message{Type: PreVoteReply, Term: e.term}
		if free && current && m.Term > e.term {
			reply.Granted, reply.Term = true, m.Term
		}
		e.send(out, from, reply)
		return
	}

	if free && m.Term > e.term {
		if e.role == leading {
			e.stepDown(out)
		}
		e.adoptTerm(m.Term)
	}
	granted := free && current && m.Term == e.term && (e.votedFor == "" || e.votedFor == from)
	if granted {
		e.votedFor = from
		e.campaignAfter(e.cfg.ElectionTimeout)
	}
	e.send(out, from, Message{Type: VoteReply, Term: e.term, Granted: granted})
}

// candidateIsUpToDate reports whether the sender's log is at least as new as ours.
func (e *Elector) candidateIsUpToDate(m Message) bool {
	index, term := e.cfg.LastEntry()
	return m.LastTerm > term || (m.LastTerm == term && m.LastIndex >= index)
}

func (e *Elector) onReply(out *Output, from PlayerID, m Message, want role, term uint64) {
	if e.role != want {
		return
	}
	if !m.Granted {
		if m.Term > e.term {
			e.adoptTerm(m.Term)
			e.campaignAfter(0)
		}
		return
	}
	if m.Term == term {
		e.votes[from] = true
		e.countVotes(out)
	}
}

func (e *Elector) onAnnounce(out *Output, from PlayerID, m Message) {
	if m.Term < e.term {
		e.send(out, from, Message{Type: StaleTerm, Term: e.term})
		return
	}
	if m.Term == e.term && e.leader != "" {
		return
	}
	if e.role == leading {
		e.stepDown(out)
	}
	e.adoptTerm(m.Term)
	e.votedFor = from
	e.setLeader(out, from)
}

func (e *Elector) startPreVote(out *Output) {
	e.role = preCandidate
	e.startVoting(out)
}

func (e *Elector) startVoting(out *Output) {
	e.votes = map[PlayerID]bool{e.cfg.ID: true}
	e.campaignAfter(e.cfg.ElectionTimeout)
	e.broadcast(out, e.request())
	e.countVotes(out)
}

func (e *Elector) request() Message {
	index, term := e.cfg.LastEntry()
	if e.role == preCandidate {
		return Message{Type: PreVote, Term: e.term + 1, LastIndex: index, LastTerm: term}
	}
	return Message{Type: VoteRequest, Term: e.term, LastIndex: index, LastTerm: term}
}

func (e *Elector) countVotes(out *Output) {
	if e.roster.count(e.votes) < e.roster.majority() {
		return
	}
	switch e.role {
	case preCandidate:
		e.term++
		e.votedFor = e.cfg.ID
		e.role = candidate
		e.startVoting(out)
	case candidate:
		e.role = leading
		e.majorityLostAt = time.Time{}
		e.countMajority()
		e.setLeader(out, e.cfg.ID)
		e.broadcast(out, Message{Type: LeaderAnnounce, Term: e.term})
	}
}

func (e *Elector) setLeader(out *Output, id PlayerID) {
	e.leader, e.lastLeader = id, id
	out.Events = append(out.Events, Event{LeaderElected, id, e.term})
}

func (e *Elector) forgetLeader(out *Output, wait time.Duration) {
	out.Events = append(out.Events, Event{LeaderLost, e.leader, e.term})
	e.leader = ""
	e.campaignAfter(wait)
}

func (e *Elector) stepDown(out *Output) {
	e.broadcast(out, Message{Type: Resign, Term: e.term})
	out.Events = append(out.Events, Event{SteppedDown, e.cfg.ID, e.term})
	e.role = follower
	e.leader = ""
	e.majorityLostAt = time.Time{}
	e.campaignAfter(0)
}

func (e *Elector) adoptTerm(term uint64) {
	e.role = follower
	if term > e.term {
		e.term = term
		e.votedFor = ""
	}
}

func (e *Elector) campaignAfter(wait time.Duration) {
	if !e.roster.has(e.cfg.ID) {
		return
	}
	place := e.roster.rank(e.cfg.ID, e.lastLeader)
	e.deadline = e.now.Add(wait + time.Duration(place)*e.cfg.Stagger)
}

func (e *Elector) countMajority() {
	if e.roster.count(e.up) >= e.roster.majority() {
		e.majorityLostAt = time.Time{}
	} else if e.majorityLostAt.IsZero() {
		e.majorityLostAt = e.now
	}
}

func (e *Elector) send(out *Output, to PlayerID, m Message) {
	out.Messages = append(out.Messages, Outbound{to, m})
}

func (e *Elector) broadcast(out *Output, m Message) {
	for _, p := range e.roster {
		if p != e.cfg.ID && e.up[p] {
			e.send(out, p, m)
		}
	}
}
