package movelog

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/sneera-p/trio/raft/election"
)

const DefaultRetryInterval = 200 * time.Millisecond

var (
	ErrNotLeader = errors.New("movelog: this player is not the leader")
	ErrEmptyMove = errors.New("movelog: move is empty")
)

type MessageType int

const (
	AppendEntries MessageType = iota + 1
	AppendReply
)

type Message struct {
	Type      MessageType
	Term      uint64
	PrevIndex uint64 // echoed in the reply
	PrevTerm  uint64
	Entries   []Entry
	Commit    uint64 // the sender's commit index
	OK        bool   // reply only
	Index     uint64 // reply only: last matching index if OK, else the follower's last index
}

type Outbound struct {
	To  election.PlayerID
	Msg Message
}

type Config struct {
	ID            election.PlayerID
	Players       []election.PlayerID
	Log           *Log
	Start         time.Time
	RetryInterval time.Duration
}

// peer is what the leader knows about one follower's log.
type peer struct {
	next   uint64 // next index to send
	match  uint64 // highest index known to agree with ours
	commit uint64 // highest commit index it has reported
}

type Replicator struct {
	cfg     Config
	players []election.PlayerID
	now     time.Time
	retryAt time.Time

	leader election.PlayerID
	term   uint64

	up    map[election.PlayerID]bool
	peers map[election.PlayerID]*peer // leader only
}

func NewReplicator(cfg Config) (*Replicator, error) {
	if err := checkPlayers(cfg.Players); err != nil {
		return nil, err
	}
	if !slices.Contains(cfg.Players, cfg.ID) {
		return nil, fmt.Errorf("movelog: player %q is not in the player list", cfg.ID)
	}
	if cfg.Log == nil {
		return nil, errors.New("movelog: Log is required")
	}
	if cfg.Start.IsZero() {
		return nil, errors.New("movelog: Start is required")
	}
	if cfg.RetryInterval < 0 {
		return nil, errors.New("movelog: RetryInterval must not be negative")
	}
	if cfg.RetryInterval == 0 {
		cfg.RetryInterval = DefaultRetryInterval
	}
	r := &Replicator{
		cfg: cfg, players: slices.Clone(cfg.Players),
		now: cfg.Start, retryAt: cfg.Start.Add(cfg.RetryInterval),
		up: make(map[election.PlayerID]bool, len(cfg.Players)),
	}
	for _, p := range r.players {
		r.up[p] = true
	}
	return r, nil
}

func checkPlayers(players []election.PlayerID) error {
	if len(players) == 0 {
		return errors.New("movelog: player list is empty")
	}
	for i, p := range players {
		if p == "" {
			return errors.New("movelog: empty player ID")
		}
		if slices.Contains(players[:i], p) {
			return fmt.Errorf("movelog: duplicate player %q", p)
		}
	}
	return nil
}

// SetLeader passes on the election result; an empty leader means there is none.
// Call it once at the start with Elector.Leader, then on every election event.
// A new leader opens its term with a no-op entry.
func (r *Replicator) SetLeader(leader election.PlayerID, term uint64) []Outbound {
	if term < r.term || (leader == r.leader && term == r.term) {
		return nil
	}
	r.leader, r.term, r.peers = leader, term, nil
	if leader != r.cfg.ID {
		return nil
	}

	last, lastTerm := r.cfg.Log.LastEntry()
	if lastTerm != term {
		if _, err := r.cfg.Log.AppendMove(term, nil); err != nil {
			// The log is ahead of the election, so leading would be unsafe.
			r.leader = ""
			return nil
		}
	}
	r.peers = make(map[election.PlayerID]*peer, len(r.players))
	for _, p := range r.players {
		if p != r.cfg.ID {
			r.peers[p] = &peer{next: last + 1}
		}
	}
	r.advanceCommit()
	return r.sendAll()
}

// ProposeMove appends a move to the leader's log and sends it to the followers.
// The move is not final until Log.CommitIndex reaches its index. If this player
// loses the lead first, another move may take its place.
func (r *Replicator) ProposeMove(move []byte) (Entry, []Outbound, error) {
	if !r.leading() {
		return Entry{}, nil, ErrNotLeader
	}
	if len(move) == 0 {
		return Entry{}, nil, ErrEmptyMove
	}
	e, err := r.cfg.Log.AppendMove(r.term, move)
	if err != nil {
		return Entry{}, nil, err
	}
	r.advanceCommit()
	return e, r.sendAll(), nil
}

func (r *Replicator) Receive(from election.PlayerID, m Message) []Outbound {
	if from == r.cfg.ID || !r.up[from] || m.Term != r.term {
		return nil
	}
	switch m.Type {
	case AppendEntries:
		if from == r.leader {
			return r.onAppend(from, m)
		}
	case AppendReply:
		if r.leading() {
			return r.onReply(from, m)
		}
	}
	return nil
}

func (r *Replicator) onAppend(from election.PlayerID, m Message) []Outbound {
	reply := Message{Type: AppendReply, Term: r.term, PrevIndex: m.PrevIndex}
	switch err := r.cfg.Log.MergeEntries(m.PrevIndex, m.PrevTerm, m.Entries); {
	case err == nil:
		reply.OK, reply.Index = true, m.PrevIndex+uint64(len(m.Entries))
		// Entries past reply.Index have not been checked against the leader's.
		r.cfg.Log.commitTo(min(m.Commit, reply.Index))
		reply.Commit = r.cfg.Log.CommitIndex()
	case errors.Is(err, ErrMismatch):
		reply.Index, _ = r.cfg.Log.LastEntry()
	default:
		return nil // malformed, or contradicts a committed entry
	}
	return []Outbound{{from, reply}}
}

func (r *Replicator) onReply(from election.PlayerID, m Message) []Outbound {
	p := r.peers[from]
	if p == nil {
		return nil
	}
	if m.OK {
		if last, _ := r.cfg.Log.LastEntry(); m.Index <= last {
			p.match = max(p.match, m.Index)
			p.next = max(p.next, p.match+1)
			p.commit = max(p.commit, m.Commit)
			if r.advanceCommit() {
				return r.sendAll()
			}
		}
		return nil
	}
	// Ignore refusals of an older attempt, or of a point already agreed on.
	if m.PrevIndex != p.next-1 || m.PrevIndex <= p.match {
		return nil
	}
	p.next = max(min(m.PrevIndex, m.Index+1), p.match+1)
	return []Outbound{r.entriesFor(from)}
}

// Raft figure 8 rule whatever whatever fucking bullshit
// advanceCommit commits the highest entry that a majority holds, and with it all
// earlier ones. Copies count only for an entry of the current term: a newer
// leader could still replace an older entry, even one that a majority holds.
func (r *Replicator) advanceCommit() bool {
	held := make([]uint64, len(r.players))
	for i, id := range r.players {
		if id == r.cfg.ID {
			held[i], _ = r.cfg.Log.LastEntry()
		} else if p := r.peers[id]; p != nil {
			held[i] = p.match
		}
	}
	slices.Sort(held)
	majority := len(held)/2 + 1
	index := held[len(held)-majority]
	if index <= r.cfg.Log.CommitIndex() || !r.cfg.Log.EntryMatches(index, r.term) {
		return false
	}
	r.cfg.Log.commitTo(index)
	return true
}

// Tick resends to followers that lack entries or the latest commit index, in
// case messages were lost.
func (r *Replicator) Tick(now time.Time) []Outbound {
	if now.After(r.now) {
		r.now = now
	}
	if !r.leading() || r.now.Before(r.retryAt) {
		return nil
	}
	r.retryAt = r.now.Add(r.cfg.RetryInterval)

	var out []Outbound
	last, _ := r.cfg.Log.LastEntry()
	for _, id := range r.players {
		if p := r.peers[id]; p != nil && r.up[id] && (p.match < last || p.commit < r.cfg.Log.CommitIndex()) {
			out = append(out, r.entriesFor(id))
		}
	}
	return out
}

func (r *Replicator) PeerUp(id election.PlayerID) []Outbound {
	if id == r.cfg.ID || !slices.Contains(r.players, id) {
		return nil
	}
	r.up[id] = true
	if !r.leading() {
		return nil
	}
	last, _ := r.cfg.Log.LastEntry()
	r.peers[id] = &peer{next: last + 1}
	return []Outbound{r.entriesFor(id)}
}

func (r *Replicator) PeerDown(id election.PlayerID) {
	if id != r.cfg.ID {
		delete(r.up, id)
	}
}

// SetPlayers follows Elector.SetRoster. An added player gets entries after PeerUp.
func (r *Replicator) SetPlayers(players []election.PlayerID) error {
	if err := checkPlayers(players); err != nil {
		return err
	}
	for _, p := range r.players {
		if p != r.cfg.ID && !slices.Contains(players, p) {
			delete(r.up, p)
			delete(r.peers, p)
		}
	}
	r.players = slices.Clone(players)
	if r.leading() {
		r.advanceCommit() // fewer players may need fewer copies; Tick tells the rest
	}
	return nil
}

func (r *Replicator) leading() bool { return r.leader == r.cfg.ID }

func (r *Replicator) sendAll() []Outbound {
	var out []Outbound
	for _, id := range r.players {
		if r.peers[id] != nil && r.up[id] {
			out = append(out, r.entriesFor(id))
		}
	}
	return out
}

func (r *Replicator) entriesFor(id election.PlayerID) Outbound {
	next := r.peers[id].next
	prev, _ := r.cfg.Log.EntryAtIndex(next - 1)
	return Outbound{id, Message{
		Type: AppendEntries, Term: r.term,
		PrevIndex: prev.Index, PrevTerm: prev.Term,
		Entries: r.cfg.Log.EntriesFromIndex(next),
		Commit:  r.cfg.Log.CommitIndex(),
	}}
}
