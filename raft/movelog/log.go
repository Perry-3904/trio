// Package movelog keeps the ordered log of game moves and copies it from the
// leader to the followers. It does no I/O, locking or clock reads: the caller
// serialises calls and sends the returned messages.
package movelog

import (
	"bytes"
	"errors"
	"fmt"
)

var (
	// ErrMismatch means the log does not hold the entry that a batch follows.
	ErrMismatch = errors.New("movelog: previous entry does not match")
	// ErrCommitted means a batch would replace an entry that is already final.
	ErrCommitted = errors.New("movelog: cannot replace a committed entry")
)

// Entry is one move in the log. Indexes start at 1. An empty Move is a no-op.
type Entry struct {
	Index uint64
	Term  uint64
	Move  []byte
}

func (e Entry) IsNoOp() bool { return len(e.Move) == 0 }

func (e Entry) clone() Entry {
	e.Move = bytes.Clone(e.Move)
	return e
}

// Log is an in-memory move log. The zero value is an empty log.
type Log struct {
	entries []Entry
	commit  uint64
}

// CommitIndex returns the last committed index, or 0 if there is none. Entries
// up to it are final and safe to apply; later ones may still be replaced.
func (l *Log) CommitIndex() uint64 { return l.commit }

// commitTo never moves the commit index back, or past the last entry.
func (l *Log) commitTo(index uint64) {
	l.commit = max(l.commit, min(index, uint64(len(l.entries))))
}

// AppendMove adds a move at the next index. Only the leader of term may call it.
func (l *Log) AppendMove(term uint64, move []byte) (Entry, error) {
	last, lastTerm := l.LastEntry()
	if term == 0 || term < lastTerm {
		return Entry{}, fmt.Errorf("movelog: cannot append term %d after term %d", term, lastTerm)
	}
	e := Entry{Index: last + 1, Term: term, Move: move}
	l.entries = append(l.entries, e.clone())
	return e.clone(), nil
}

// LastEntry returns the last index and term, or 0, 0 when the log is empty.
func (l *Log) LastEntry() (index, term uint64) {
	if len(l.entries) == 0 {
		return 0, 0
	}
	e := l.entries[len(l.entries)-1]
	return e.Index, e.Term
}

func (l *Log) EntryAtIndex(index uint64) (Entry, bool) {
	if index == 0 || index > uint64(len(l.entries)) {
		return Entry{}, false
	}
	return l.entries[index-1].clone(), true
}

// EntriesFromIndex returns copies of the entries from index to the end.
func (l *Log) EntriesFromIndex(index uint64) []Entry {
	index = max(index, 1)
	if index > uint64(len(l.entries)) {
		return nil
	}
	out := make([]Entry, 0, uint64(len(l.entries))-index+1)
	for _, e := range l.entries[index-1:] {
		out = append(out, e.clone())
	}
	return out
}

// EntryMatches reports whether the entry at index has the given term.
// Index 0 with term 0, the point before the first entry, always matches.
func (l *Log) EntryMatches(index, term uint64) bool {
	if index == 0 {
		return term == 0
	}
	return index <= uint64(len(l.entries)) && l.entries[index-1].Term == term
}

// MergeEntries adds the leader's entries that follow prevIndex. Entries already
// held are kept; from the first one whose term differs, the leader's replace
// ours, unless ours is committed. On error the log is unchanged.
func (l *Log) MergeEntries(prevIndex, prevTerm uint64, entries []Entry) error {
	term := prevTerm
	for i, e := range entries {
		if want := prevIndex + uint64(i) + 1; e.Index != want {
			return fmt.Errorf("movelog: got index %d, want %d", e.Index, want)
		}
		if e.Term == 0 || e.Term < term {
			return fmt.Errorf("movelog: term %d at index %d follows term %d", e.Term, e.Index, term)
		}
		term = e.Term
	}
	if !l.EntryMatches(prevIndex, prevTerm) {
		return ErrMismatch
	}

	held := 0
	for _, e := range entries {
		if !l.EntryMatches(e.Index, e.Term) {
			break
		}
		if !bytes.Equal(l.entries[e.Index-1].Move, e.Move) {
			return fmt.Errorf("movelog: two different moves at index %d in term %d", e.Index, e.Term)
		}
		held++
	}
	if held == len(entries) {
		return nil
	}
	keep := prevIndex + uint64(held)
	if keep < l.commit {
		return ErrCommitted
	}
	l.entries = l.entries[:keep]
	for _, e := range entries[held:] {
		l.entries = append(l.entries, e.clone())
	}
	return nil
}
