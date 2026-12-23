// Package lock_test — tests/transaction_test.go
//
// The lock table with vdb-core's transactions, wired as internal/server wires
// it: a wait times out, a kill ends it, a deadlock rolls back the younger
// transaction, and every way a transaction ends drops its locks.
package lock_test

import (
	"errors"
	"testing"
	"time"

	core "github.com/virtual-db/vdb-core"
	. "github.com/virtual-db/vdb-mysql-engine/internal/lock"
)

type env struct {
	t     *testing.T
	api   core.DriverAPI
	locks *Manager
	fail  bool // refuse the next commit
	table core.TableID
}

func newEnv(t *testing.T) *env {
	t.Helper()
	app := core.New(core.Config{})
	e := &env{t: t, api: app.DriverAPI()}
	app.Attach("vdb.transaction.commit.apply", 1, func(c, p any) (any, any, error) {
		if e.fail {
			return c, p, errors.New("refused")
		}
		return c, p, nil
	})
	e.locks = newM(e.api)
	e.api.OnTransactionEnd(e.locks.ReleaseAll)
	if err := e.api.Catalog().Load([]core.TableDef{{Namespace: []string{"s"}, Name: "l", Kind: core.Local, Columns: []core.ColumnDef{{Name: "id"}},
		Indexes: []core.IndexDef{{Name: "PRIMARY", Primary: true, Unique: true, Columns: []uint16{0}, OrderProven: true, EqualityProven: true}}}}, nil); err != nil {
		t.Fatal(err)
	}
	d, _ := e.api.Catalog().TableByName([]string{"s"}, "l")
	e.table = d.ID
	return e
}

func (e *env) session(conn uint64) core.Session {
	e.t.Helper()
	s, err := e.api.OpenSession(core.SessionInfo{ConnID: conn})
	if err != nil {
		e.t.Fatal(err)
	}
	if err := s.StmtBegin(core.StmtContext{}); err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *env) lock(s core.Session, key string) error {
	tx, killed, err := s.Transaction()
	if err != nil {
		return err
	}
	return e.locks.Acquire(Waiter{Tx: tx, Conn: s.Info().ConnID, Timeout: 200 * time.Millisecond, Killed: killed}, pt(key), X)
}

func (e *env) want(what string, err error, c core.ErrorCode) {
	e.t.Helper()
	if code(err) != c || (c == core.ErrNone && err != nil) {
		e.t.Fatalf("%s: got %v, want code %v", what, err, c)
	}
}

func TestTransactionEndDropsLocks(t *testing.T) {
	ends := map[string]func(*env, core.Session){
		"commit": func(e *env, s core.Session) { e.want("commit", s.Commit(), core.ErrNone) },
		"commit with a write": func(e *env, s core.Session) {
			_, err := s.Insert(e.table, []core.Row{{{B: []byte("1")}}}, [][]core.KeyImage{{core.KeyImage("1")}})
			e.want("insert", err, core.ErrNone)
			e.want("commit", s.Commit(), core.ErrNone)
		},
		"refused commit": func(e *env, s core.Session) {
			_, err := s.Insert(e.table, []core.Row{{{B: []byte("1")}}}, [][]core.KeyImage{{core.KeyImage("1")}})
			e.want("insert", err, core.ErrNone)
			e.fail = true
			if s.Commit() == nil {
				e.t.Fatal("the commit was not refused")
			}
		},
		"rollback":              func(e *env, s core.Session) { e.want("rollback", s.Rollback(), core.ErrNone) },
		"end of the connection": func(e *env, s core.Session) { e.want("end", s.End(), core.ErrNone) },
		"connection id reused":  func(e *env, s core.Session) { e.session(s.Info().ConnID) },
	}
	for name, end := range ends {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			a, b := e.session(1), e.session(2)
			e.want("a's lock", e.lock(a, "k"), core.ErrNone)
			e.want("b waits", e.lock(b, "k"), core.ErrLockWaitTimeout)
			end(e, a)
			if n := e.locks.Stats().Entries; n != 0 {
				t.Fatalf("%d locks left", n)
			}
			e.want("b's lock", e.lock(b, "k"), core.ErrNone)
		})
	}
}

func TestKillEndsTheWait(t *testing.T) {
	e := newEnv(t)
	a, b := e.session(1), e.session(2)
	e.want("a's lock", e.lock(a, "k"), core.ErrNone)
	done := make(chan error, 1)
	go func() { done <- e.lock(b, "k") }()
	for e.locks.Stats().Waits == 0 {
		time.Sleep(time.Millisecond)
	}
	e.api.Kill(2)
	e.want("the killed wait", <-done, core.ErrKilled)
}

func TestDeadlockPicksTheYoungerTransaction(t *testing.T) {
	e := newEnv(t)
	a, b := e.session(1), e.session(2)
	e.want("a's lock", e.lock(a, "1"), core.ErrNone)
	e.want("b's lock", e.lock(b, "2"), core.ErrNone)
	done := make(chan error, 1)
	go func() { done <- e.lock(a, "2") }()
	for e.locks.Stats().Waits == 0 {
		time.Sleep(time.Millisecond)
	}
	e.want("b closes the cycle", e.lock(b, "1"), core.ErrDeadlock)
	e.want("rollback", b.Rollback(), core.ErrNone)
	e.want("a's wait", <-done, core.ErrNone)
}
