package election

import (
	"errors"
	"fmt"
	"slices"
)

type roster []PlayerID

func newRoster(players []PlayerID) (roster, error) {
	if len(players) == 0 {
		return nil, errors.New("election: roster is empty")
	}
	seen := make(map[PlayerID]bool, len(players))
	for _, p := range players {
		if p == "" {
			return nil, errors.New("election: empty player ID")
		}
		if seen[p] {
			return nil, fmt.Errorf("election: duplicate player %q", p)
		}
		seen[p] = true
	}
	return slices.Clone(roster(players)), nil
}

func (r roster) has(id PlayerID) bool { return slices.Contains(r, id) }

func (r roster) majority() int { return len(r)/2 + 1 }

func (r roster) count(set map[PlayerID]bool) int {
	n := 0
	for _, p := range r {
		if set[p] {
			n++
		}
	}
	return n
}

func (r roster) rank(id, lastLeader PlayerID) int {
	me, last := slices.Index(r, id), slices.Index(r, lastLeader)
	return (me - last - 1 + len(r)) % len(r)
}

func (r roster) changes(other roster) int {
	n := 0
	for _, p := range r {
		if !other.has(p) {
			n++
		}
	}
	for _, p := range other {
		if !r.has(p) {
			n++
		}
	}
	return n
}
