// Package innodb_test — tests/innodb_test.go
//
// InnoDB's compatibility matrix as a table test, and the isolation mapping
// (plan doc 09 §3.3, §6).
package innodb_test

import (
	"testing"

	core "github.com/virtual-db/vdb-core"

	. "github.com/virtual-db/vdb-mysql-engine/internal/innodb"
	"github.com/virtual-db/vdb-mysql-engine/internal/lock"
	"github.com/virtual-db/vdb-mysql-engine/protocol"
)

func TestMatrix(t *testing.T) {
	m := Modes()
	cases := []struct {
		held, wanted lock.Mode
		conflict     bool
	}{
		{RecordS, RecordS, false},
		{RecordS, RecordX, true},
		{RecordX, RecordS, true},
		{Gap, Gap, false},
		{Gap, RecordX, false},
		{RecordX, Gap, false},
		{Gap, InsertIntention, true},
		{IntervalS, InsertIntention, true},
		{IntervalX, InsertIntention, true},
		{RecordX, InsertIntention, false},
		{IntervalS, RecordS, false},
		{IntervalS, RecordX, true},
		{IntervalX, IntervalS, true},
		// A row inside the reader's own interval waits like a record lock.
		{RecordS, RecordWaitS, false},
		{RecordX, RecordWaitS, true},
		{RecordS, RecordWaitX, true},
		// Entry probes wait for other transactions' intervals only.
		{IntervalS, EntryWaitS, false},
		{IntervalX, EntryWaitS, true},
		{IntervalS, EntryWaitX, true},
		{IntervalX, EntryWaitX, true},
		{Gap, EntryWaitX, false},
		{RecordX, EntryWaitX, false},
	}
	for i, c := range cases {
		if got := m.Conflicts(c.held, c.wanted, lock.Resource{}, lock.Resource{}); got != c.conflict {
			t.Errorf("case %d (%s held, %s wanted): conflict = %v, want %v", i, m.Names[c.held], m.Names[c.wanted], got, c.conflict)
		}
	}
	for _, mode := range []lock.Mode{InsertIntention, RecordWaitS, RecordWaitX, EntryWaitS, EntryWaitX} {
		if !m.WaitOnly(mode) {
			t.Errorf("%s must be wait-only", m.Names[mode])
		}
	}
	for _, mode := range []lock.Mode{RecordS, RecordX, Gap, IntervalS, IntervalX} {
		if m.WaitOnly(mode) {
			t.Errorf("%s must be kept", m.Names[mode])
		}
	}
	if Wait(RecordX) != RecordWaitX || Wait(RecordS) != RecordWaitS || EntryWait(RecordX) != EntryWaitX || EntryWait(RecordS) != EntryWaitS {
		t.Error("Wait and EntryWait map record modes to their wait-only modes")
	}
	if !m.Covers(RecordX, RecordS) || m.Covers(RecordS, RecordX) {
		t.Error("an exclusive record lock covers a shared one, not the reverse")
	}
}

func TestIsolation(t *testing.T) {
	cases := []struct {
		level protocol.Isolation
		scope core.SnapshotScope
		view  core.ReadView
		gaps  bool
		// unmatched: handler::unlock_row releases a row the WHERE rejected
		// (InnoDB: READ COMMITTED and READ UNCOMMITTED only).
		unmatched bool
	}{
		{protocol.Isolation_READ_UNCOMMITTED, core.PerStatement, core.ViewUncommitted, false, true},
		{protocol.Isolation_READ_COMMITTED, core.PerStatement, core.ViewSnapshot, false, true},
		{protocol.Isolation_REPEATABLE_READ, core.PerTransaction, core.ViewSnapshot, true, false},
		{protocol.Isolation_SERIALIZABLE, core.PerTransaction, core.ViewSnapshot, true, false},
	}
	for _, c := range cases {
		i := Isolation{Level: c.level}
		if i.Scope() != c.scope || i.View() != c.view || i.Gaps() != c.gaps || i.ReleaseOnStatementRollback() == c.gaps ||
			i.ReleasesUnmatched() != c.unmatched {
			t.Errorf("%v: scope %v view %v gaps %v releases unmatched %v", c.level, i.Scope(), i.View(), i.Gaps(), i.ReleasesUnmatched())
		}
	}
}
