package election

import (
	"errors"
	"fmt"
	"slices"
)

type roster []NodeID

func newRoster(nodes []NodeID) (roster, error) {
	if len(nodes) == 0 {
		return nil, errors.New("election: roster is empty")
	}
	seen := make(map[NodeID]bool, len(nodes))
	for _, p := range nodes {
		if p == "" {
			return nil, errors.New("election: empty node ID")
		}
		if seen[p] {
			return nil, fmt.Errorf("election: duplicate node %q", p)
		}
		seen[p] = true
	}
	return slices.Clone(roster(nodes)), nil
}

func (r roster) has(id NodeID) bool { return slices.Contains(r, id) }

func (r roster) majority() int { return len(r)/2 + 1 }

func (r roster) count(set map[NodeID]bool) int {
	n := 0
	for _, p := range r {
		if set[p] {
			n++
		}
	}
	return n
}

func (r roster) rank(id, lastLeader NodeID) int {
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
