package movelog

import (
	"errors"
	"reflect"
	"testing"
)

func entry(index, term uint64, move string) Entry {
	return Entry{Index: index, Term: term, Move: []byte(move)}
}

// sample holds a(1) b(1) c(2).
func sample(t *testing.T) *Log {
	t.Helper()
	l := &Log{}
	if err := l.MergeEntries(0, 0, []Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "c")}); err != nil {
		t.Fatal(err)
	}
	return l
}

func moves(l *Log) string {
	s := ""
	for _, e := range l.EntriesFromIndex(1) {
		if e.IsNoOp() {
			s += "-"
		}
		s += string(e.Move)
	}
	return s
}

func TestEmptyLog(t *testing.T) {
	var l Log
	if i, term := l.LastEntry(); i != 0 || term != 0 {
		t.Errorf("LastEntry = %d, %d", i, term)
	}
	if _, ok := l.EntryAtIndex(0); ok {
		t.Error("found an entry at index 0")
	}
	if _, ok := l.EntryAtIndex(1); ok {
		t.Error("found an entry at index 1")
	}
	if got := l.EntriesFromIndex(1); len(got) != 0 {
		t.Errorf("EntriesFromIndex = %v", got)
	}
	if !l.EntryMatches(0, 0) || l.EntryMatches(0, 1) || l.EntryMatches(1, 0) {
		t.Error("only index 0, term 0 should match")
	}
}

func TestAppendAndLookUp(t *testing.T) {
	var l Log
	for i, term := range []uint64{1, 1, 3} {
		e, err := l.AppendMove(term, []byte{byte('a' + i)})
		if err != nil || e.Index != uint64(i+1) || e.Term != term {
			t.Fatalf("AppendMove = %v, %v", e, err)
		}
	}
	if i, term := l.LastEntry(); i != 3 || term != 3 {
		t.Errorf("LastEntry = %d, %d", i, term)
	}
	if e, ok := l.EntryAtIndex(2); !ok || !reflect.DeepEqual(e, entry(2, 1, "b")) {
		t.Errorf("EntryAtIndex(2) = %v, %v", e, ok)
	}
	if _, ok := l.EntryAtIndex(4); ok {
		t.Error("found an entry past the end")
	}
	for from, want := range map[uint64]int{0: 3, 1: 3, 3: 1, 4: 0, 9: 0} {
		if got := len(l.EntriesFromIndex(from)); got != want {
			t.Errorf("EntriesFromIndex(%d) has %d entries, want %d", from, got, want)
		}
	}
	for _, term := range []uint64{0, 2} {
		if _, err := l.AppendMove(term, []byte("x")); err == nil {
			t.Errorf("appended term %d after term 3", term)
		}
	}
	if got := moves(&l); got != "abc" {
		t.Errorf("log = %q", got)
	}
}

func TestMergeEntries(t *testing.T) {
	for name, tc := range map[string]struct {
		prev, prevTerm uint64
		entries        []Entry
		want           string
	}{
		"nothing":             {3, 2, nil, "abc"},
		"extend":              {3, 2, []Entry{entry(4, 2, "d"), entry(5, 4, "e")}, "abcde"},
		"overlap and extend":  {1, 1, []Entry{entry(2, 1, "b"), entry(3, 2, "c"), entry(4, 2, "d")}, "abcd"},
		"repeat":              {0, 0, []Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "c")}, "abc"},
		"stale shorter":       {0, 0, []Entry{entry(1, 1, "a")}, "abc"},
		"replace last":        {2, 1, []Entry{entry(3, 3, "x")}, "abx"},
		"replace from middle": {1, 1, []Entry{entry(2, 3, "")}, "a-"},
	} {
		t.Run(name, func(t *testing.T) {
			l := sample(t)
			if err := l.MergeEntries(tc.prev, tc.prevTerm, tc.entries); err != nil {
				t.Fatal(err)
			}
			if got := moves(l); got != tc.want {
				t.Errorf("log = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestMergeEntriesRejects(t *testing.T) {
	for name, tc := range map[string]struct {
		prev, prevTerm uint64
		entries        []Entry
		mismatch       bool
	}{
		"missing previous":     {4, 2, []Entry{entry(5, 2, "e")}, true},
		"wrong previous term":  {3, 1, []Entry{entry(4, 2, "d")}, true},
		"term at index 0":      {0, 1, []Entry{entry(1, 1, "a")}, true},
		"gap after previous":   {3, 2, []Entry{entry(5, 2, "e")}, false},
		"gap in batch":         {3, 2, []Entry{entry(4, 2, "d"), entry(6, 2, "f")}, false},
		"term zero":            {0, 0, []Entry{entry(1, 0, "a")}, false},
		"falling term":         {3, 2, []Entry{entry(4, 1, "d")}, false},
		"falling term inside":  {3, 2, []Entry{entry(4, 3, "d"), entry(5, 2, "e")}, false},
		"different move":       {1, 1, []Entry{entry(2, 1, "z"), entry(3, 3, "x")}, false},
		"different later move": {1, 1, []Entry{entry(2, 1, "b"), entry(3, 2, "z")}, false},
	} {
		t.Run(name, func(t *testing.T) {
			l := sample(t)
			err := l.MergeEntries(tc.prev, tc.prevTerm, tc.entries)
			if err == nil || errors.Is(err, ErrMismatch) != tc.mismatch {
				t.Errorf("err = %v, want mismatch %v", err, tc.mismatch)
			}
			if !reflect.DeepEqual(l, sample(t)) {
				t.Errorf("log changed to %v", l.entries)
			}
		})
	}
}

func TestCommitToStaysInRange(t *testing.T) {
	l := sample(t)
	for _, tc := range []struct{ to, want uint64 }{{0, 0}, {2, 2}, {1, 2}, {9, 3}, {0, 3}} {
		l.commitTo(tc.to)
		if got := l.CommitIndex(); got != tc.want {
			t.Errorf("after commitTo(%d): CommitIndex = %d, want %d", tc.to, got, tc.want)
		}
	}
}

func TestCommittedEntriesAreNotReplaced(t *testing.T) {
	committed := func() *Log {
		l := sample(t)
		l.commitTo(2)
		return l
	}
	for name, entries := range map[string][]Entry{
		"last committed":  {entry(1, 1, "a"), entry(2, 3, "x")},
		"first committed": {entry(1, 3, "x")},
	} {
		l := committed()
		if err := l.MergeEntries(0, 0, entries); !errors.Is(err, ErrCommitted) {
			t.Errorf("%s: err = %v, want ErrCommitted", name, err)
		}
		if !reflect.DeepEqual(l, committed()) {
			t.Errorf("%s: log changed to %v", name, l.entries)
		}
	}

	l := committed()
	if err := l.MergeEntries(0, 0, []Entry{entry(1, 1, "a")}); err != nil {
		t.Errorf("repeat of a committed entry: %v", err)
	}
	if err := l.MergeEntries(2, 1, []Entry{entry(3, 3, "x")}); err != nil {
		t.Errorf("replacing an uncommitted entry: %v", err)
	}
	if got := moves(l); got != "abx" {
		t.Errorf("log = %q, want %q", got, "abx")
	}
}

func TestNilAndEmptyMovesAreEqual(t *testing.T) {
	var l Log
	if _, err := l.AppendMove(1, nil); err != nil {
		t.Fatal(err)
	}
	if err := l.MergeEntries(0, 0, []Entry{{Index: 1, Term: 1, Move: []byte{}}}); err != nil {
		t.Error(err)
	}
}

func TestStoredMovesCannotBeAltered(t *testing.T) {
	var l Log
	in := []byte("a")
	returned, _ := l.AppendMove(1, in)
	batch := []Entry{entry(2, 1, "b")}
	if err := l.MergeEntries(1, 1, batch); err != nil {
		t.Fatal(err)
	}
	at, _ := l.EntryAtIndex(1)
	from := l.EntriesFromIndex(1)
	for _, b := range [][]byte{in, returned.Move, batch[0].Move, at.Move, from[0].Move, from[1].Move} {
		b[0] = 'X'
	}
	if got := moves(&l); got != "ab" {
		t.Errorf("log = %q, want %q", got, "ab")
	}
}
