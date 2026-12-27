// Package engine is the data-channel handler (implementation plan doc 09 §3):
// one conn per mysqld session with its core.Session and open scans, and one
// method per message of doc 07 §3.2. InnoDB's lock and foreign-key rules
// around each core call are in writes.go. It also serves the kill connection.
package engine

import (
	"context"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/virtual-db/vdb-mysql-engine/internal/lock"
	"github.com/virtual-db/vdb-mysql-engine/internal/logx"
	"github.com/virtual-db/vdb-mysql-engine/internal/mysqldef"

	core "github.com/virtual-db/vdb-core"
	"google.golang.org/protobuf/proto"

	"github.com/virtual-db/vdb-mysql-engine/internal/autoinc"
	"github.com/virtual-db/vdb-mysql-engine/internal/collations"
	"github.com/virtual-db/vdb-mysql-engine/internal/innodb"
	"github.com/virtual-db/vdb-mysql-engine/internal/stats"
	"github.com/virtual-db/vdb-mysql-engine/protocol"
)

var log = logx.Pkg("engine")

// Config holds the batch limits and the auto-increment gap.
type Config struct {
	BatchRows        int
	BatchBytes       int
	InsertBatch      int
	WriteBatch       int // rows per UpdateBatch/DeleteBatch; 0: vdb.so sends rows one at a time
	AutoIncrementGap uint64
	// StatementStarted, when set, is told each statement's start (the Source
	// adapter checks the snapshot's age only between statements, SD-2);
	// ConnectionEnded, when the connection ends.
	StatementStarted func(conn uint64)
	ConnectionEnded  func(conn uint64)
}

// SessionStats are one session's counters for vdb.sessions.
type SessionStats struct {
	ConnID          uint64
	Account         string
	StatementsNoBKA int64
	Since           time.Time
}

// Handler implements protocol.DataHandler and protocol.KillHandler.
type Handler struct {
	api    core.DriverAPI
	stats  *stats.Stats
	proven *collations.Proven
	cfg    Config
	auto   *autoinc.Counters
	locks  *lock.Manager

	mu    sync.Mutex
	conns map[uint64]*conn
}

// New returns a Handler.
func New(api core.DriverAPI, locks *lock.Manager, st *stats.Stats, proven *collations.Proven, cfg Config) *Handler {
	if cfg.BatchRows <= 0 {
		cfg.BatchRows = 4096
	}
	if cfg.BatchBytes <= 0 {
		cfg.BatchBytes = 512 * 1024
	}
	return &Handler{api: api, locks: locks, stats: st, proven: proven, cfg: cfg, auto: autoinc.New(api, cfg.AutoIncrementGap), conns: map[uint64]*conn{}}
}

// Hello accepts data and kill connections.
func (h *Handler) Hello(*protocol.Hello) (*protocol.HelloReply, error) {
	return &protocol.HelloReply{}, nil
}

// Sessions returns the counters of every open data connection.
func (h *Handler) Sessions() []SessionStats {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]SessionStats, 0, len(h.conns))
	for _, c := range h.conns {
		out = append(out, SessionStats{ConnID: c.id, Account: c.account, StatementsNoBKA: c.noBKA.Load(), Since: c.since})
	}
	return out
}

// DropAllConnections ends every data connection's session (mysqld crashed).
func (h *Handler) DropAllConnections() {
	h.mu.Lock()
	conns := make([]*conn, 0, len(h.conns))
	for _, c := range h.conns {
		conns = append(conns, c)
	}
	h.mu.Unlock()
	for _, c := range conns {
		c.pc.Close()
	}
}

// Serve serves a data or kill connection.
func (h *Handler) Serve(pc *protocol.Conn, hello *protocol.Hello) {
	if hello.Kind == protocol.ConnKind_CONN_KILL {
		h.serveKill(pc)
		return
	}
	c := &conn{h: h, pc: pc, id: hello.ConnId, scans: map[uint32]*scan{}, seen: map[core.TableID]uint64{}, since: time.Now()}
	h.mu.Lock()
	if old := h.conns[c.id]; old != nil {
		old.pc.Close()
	}
	h.conns[c.id] = c
	h.mu.Unlock()
	defer func() {
		c.end()
		if h.cfg.ConnectionEnded != nil {
			h.cfg.ConnectionEnded(c.id)
		}
		h.mu.Lock()
		if h.conns[c.id] == c {
			delete(h.conns, c.id)
		}
		h.mu.Unlock()
	}()
	for {
		op, body, err := pc.ReadRequest()
		if err != nil {
			return
		}
		if op == protocol.OpSessionEnd {
			c.end()
			_ = pc.Reply(op, &protocol.Empty{})
			return
		}
		clear(c.newLocks)
		reply, err := c.handle(op, body)
		if err != nil {
			if pe, ok := err.(*protoErr); ok {
				_ = pc.Fail(&protocol.Error{Code: protocol.CodeProtocol, Message: pe.msg})
				return
			}
			if werr := pc.Fail(toError(err)); werr != nil {
				return
			}
			continue
		}
		if f, ok := reply.(*framed); ok {
			frame, err := f.frame(op)
			if err != nil {
				return
			}
			if err := pc.Frame(frame); err != nil {
				return
			}
			continue
		}
		if err := pc.Reply(op, reply.(proto.Message)); err != nil {
			return
		}
	}
}

func (h *Handler) serveKill(pc *protocol.Conn) {
	for {
		op, body, err := pc.ReadRequest()
		if err != nil {
			return
		}
		if op != protocol.OpKill {
			_ = pc.Fail(&protocol.Error{Code: protocol.CodeProtocol, Message: "only Kill is accepted on the kill connection"})
			return
		}
		var k protocol.Kill
		if err := protocol.Decode(body, &k); err != nil {
			return
		}
		h.api.Kill(k.ConnId)
		_ = pc.Reply(op, &protocol.Empty{})
	}
}

type protoErr struct{ msg string }

func (e *protoErr) Error() string { return e.msg }

// conn is one data connection.
type conn struct {
	h        *Handler
	pc       *protocol.Conn
	id       uint64
	account  string
	control  bool
	sess     core.Session
	scans    map[uint32]*scan
	nextID   uint32
	seen     map[core.TableID]uint64
	lookups  map[string]*lookupState // open lookup cursors by continuation
	lookupN  uint64
	noBKA    atomic.Int64
	since    time.Time
	ctx      core.StmtContext
	iso      innodb.Isolation
	fkChecks bool
	stmtMark lock.Mark
	lockWait time.Duration // the statement's innodb_lock_wait_timeout
	waited   bool
	// newLocks holds, for the current request, the rows whose record lock a
	// locking read newly created, by lock key, with the read's mode; the
	// replies mark those refs (RowRef.new_lock) so vdb.so sends Unlock only
	// for them (readlock.go).
	newLocks map[string]protocol.LockMode
}

type scan struct {
	h     core.ScanHandle
	done  [3]bool // merged, source, delta
	table core.TableID
}

func (c *conn) end() {
	for id, s := range c.scans {
		_ = s.h.Close()
		delete(c.scans, id)
	}
	if c.sess != nil {
		_ = c.sess.End()
		c.sess = nil
	}
}

func (c *conn) session() (core.Session, error) {
	if c.sess == nil {
		s, err := c.h.api.OpenSession(core.SessionInfo{ConnID: c.id, Account: c.account, Control: c.control})
		if err != nil {
			return nil, err
		}
		c.sess = s
	}
	c.waited = false
	return c.sess, nil
}

// onWait writes the Waiting frame once per request (doc 07 §1).
func (c *conn) onWait(holder uint64) {
	if c.waited {
		return
	}
	c.waited = true
	_ = c.pc.Waiting(holder)
}

// onImages asks vdb.so for the sort images of rows a cascade writes (D-86).
func (c *conn) onImages(t core.TableID, rows []core.Row) ([][]core.KeyImage, error) {
	req := &protocol.ImagesNeeded{Table: uint32(t)}
	if d, ok := c.h.api.Catalog().Table(t); ok {
		req.Database, req.Name = mysqldef.DB(&d), d.Name
	}
	for _, r := range rows {
		req.Rows = append(req.Rows, fromRow(r))
	}
	rep, err := c.pc.AskImages(req)
	if err != nil {
		return nil, err
	}
	if rep.Error != nil {
		return nil, &core.Error{Code: core.ErrInternal, Table: t, Msg: rep.Error.Message}
	}
	out := make([][]core.KeyImage, len(rep.Rows))
	for i, im := range rep.Rows {
		out[i] = toImages(im)
	}
	return out, nil
}

func decode[T any, P interface {
	*T
	proto.Message
}](body []byte) (P, error) {
	m := P(new(T))
	if err := protocol.Decode(body, m); err != nil {
		return nil, &protoErr{msg: err.Error()}
	}
	return m, nil
}

// warnings returns a warning when a table changed since this session last saw it.
func (c *conn) warnings(t core.TableID, version uint64) []*protocol.Warning {
	d, ok := c.h.api.Catalog().Table(t)
	if !ok {
		return nil
	}
	last, seen := c.seen[t]
	c.seen[t] = d.Version
	if (seen && last != d.Version) || (version != 0 && version < d.Version && !seen) {
		return []*protocol.Warning{{Code: 1105, Text: "table " + mysqldef.DB(&d) + "." + d.Name + " changed on the Source: see vdb.schema_changes"}}
	}
	return nil
}

// handle answers one request: a proto.Message, or a *framed reply that
// carries rows.
func (c *conn) handle(op protocol.Op, body []byte) (any, error) {
	switch op {
	case protocol.OpTableOpen:
		m, err := decode[protocol.TableOpen](body)
		if err != nil {
			return nil, err
		}
		return c.tableOpen(m)
	case protocol.OpStmtBegin:
		m, err := decode[protocol.StmtBegin](body)
		if err != nil {
			return nil, err
		}
		c.account, c.control = m.Account, m.Control
		if !m.Bka {
			c.noBKA.Add(1)
		}
		c.iso = innodb.Isolation{Level: m.Isolation, Autocommit: m.Autocommit}
		c.fkChecks = m.ForeignKeyChecks
		c.ctx = toStmtContext(m, c.iso)
		c.lockWait = time.Duration(m.LockWaitMs) * time.Millisecond
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		if c.h.cfg.StatementStarted != nil {
			c.h.cfg.StatementStarted(c.id)
		}
		if err := s.StmtBegin(c.ctx); err != nil {
			return nil, err
		}
		c.stmtMark = c.h.locks.Mark(s.TxID())
		// Tell vdb.so whether this statement's Unlocks would release
		// anything, so it sends none when they would not (one round trip
		// per row a locking scan rejects).
		return &protocol.StmtBeginReply{KeepUnmatchedLocks: !c.iso.ReleasesUnmatched()}, nil
	case protocol.OpStmtEnd, protocol.OpStmtRollback, protocol.OpCommit, protocol.OpRollback, protocol.OpSnapshot:
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		switch op {
		case protocol.OpStmtEnd:
			c.closeScans()
			err = s.StmtEnd()
		case protocol.OpStmtRollback:
			c.closeScans()
			err = s.StmtRollback()
			if c.iso.ReleaseOnStatementRollback() {
				if tx := s.TxID(); tx != 0 {
					c.h.locks.ReleaseSince(tx, c.stmtMark)
				}
			}
		case protocol.OpCommit:
			c.closeScans()
			err = s.Commit()
		case protocol.OpRollback:
			c.closeScans()
			err = s.Rollback()
		case protocol.OpSnapshot:
			err = s.Snapshot()
		}
		return &protocol.Empty{}, err
	case protocol.OpSavepoint, protocol.OpRollbackTo, protocol.OpRelease:
		m, err := decode[protocol.Savepoint](body)
		if err != nil {
			return nil, err
		}
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		switch op {
		case protocol.OpSavepoint:
			err = s.Savepoint(m.Name)
		case protocol.OpRollbackTo:
			err = s.RollbackTo(m.Name)
		default:
			err = s.Release(m.Name)
		}
		return &protocol.Empty{}, err
	case protocol.OpScanOpen:
		m, err := decode[protocol.ScanOpen](body)
		if err != nil {
			return nil, err
		}
		return c.scanOpen(m)
	case protocol.OpScanNext:
		m, err := decode[protocol.ScanNext](body)
		if err != nil {
			return nil, err
		}
		return c.scanNext(m)
	case protocol.OpScanClose:
		m, err := decode[protocol.ScanClose](body)
		if err != nil {
			return nil, err
		}
		if s := c.scans[m.Scan]; s != nil {
			_ = s.h.Close()
			delete(c.scans, m.Scan)
		}
		return &protocol.Empty{}, nil
	case protocol.OpUnlock:
		m, err := decode[protocol.Unlock](body)
		if err != nil {
			return nil, err
		}
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		c.unlockRow(s, core.TableID(m.Table), toRef(m.Ref), m.GetRef().GetNewLock())
		return &protocol.Empty{}, nil
	case protocol.OpLookup:
		m, err := decode[protocol.Lookup](body)
		if err != nil {
			return nil, err
		}
		return c.lookup(m)
	case protocol.OpLookupNext:
		m, err := decode[protocol.LookupNext](body)
		if err != nil {
			return nil, err
		}
		return c.lookupNext(m)
	case protocol.OpCount:
		m, err := decode[protocol.Count](body)
		if err != nil {
			return nil, err
		}
		if c.iso.ReadLock(m.Facts) != protocol.LockMode_LOCK_NONE {
			// A locking read: InnoDB's records() scans and locks every row
			// (row_scan_index_for_mysql), and the scan reads the newest
			// committed rows. Decline, so mysqld counts through ScanOpen.
			return &protocol.CountReply{Declined: true}, nil
		}
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		n, declined, err := s.Count(core.TableID(m.Table))
		return &protocol.CountReply{Count: n, Declined: declined}, err
	case protocol.OpStats:
		m, err := decode[protocol.Stats](body)
		if err != nil {
			return nil, err
		}
		return c.statsReply(m)
	case protocol.OpInsert:
		m, err := decode[protocol.Insert](body)
		if err != nil {
			return nil, err
		}
		return c.insert(m.Table, []*protocol.Row{m.Row}, []*protocol.Images{m.Images})
	case protocol.OpInsertBatch:
		m, err := decode[protocol.InsertBatch](body)
		if err != nil {
			return nil, err
		}
		return c.insert(m.Table, m.Rows, m.Images)
	case protocol.OpUpdate:
		m, err := decode[protocol.Update](body)
		if err != nil {
			return nil, err
		}
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		old := toRef(m.Old)
		return &protocol.Empty{}, c.UpdateRow(s, core.TableID(m.Table), old, old.Whole, toRow(m.Row), toImages(m.Images), 0, "")
	case protocol.OpDelete:
		m, err := decode[protocol.Delete](body)
		if err != nil {
			return nil, err
		}
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		old := toRef(m.Old)
		return &protocol.Empty{}, c.DeleteRow(s, core.TableID(m.Table), old, old.Whole, 0)
	case protocol.OpUpdateBatch:
		m, err := decode[protocol.UpdateBatch](body)
		if err != nil {
			return nil, err
		}
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		return c.applyBatch(len(m.Rows), func(i int) error {
			u := m.Rows[i]
			old := toRef(u.Old)
			return c.UpdateRow(s, core.TableID(m.Table), old, old.Whole, toRow(u.Row), toImages(u.Images), 0, "")
		})
	case protocol.OpDeleteBatch:
		m, err := decode[protocol.DeleteBatch](body)
		if err != nil {
			return nil, err
		}
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		return c.applyBatch(len(m.Rows), func(i int) error {
			old := toRef(m.Rows[i].Old)
			return c.DeleteRow(s, core.TableID(m.Table), old, old.Whole, 0)
		})
	case protocol.OpAutoIncrement:
		m, err := decode[protocol.AutoIncrement](body)
		if err != nil {
			return nil, err
		}
		first, granted, err := c.h.auto.Next(core.TableID(m.Table), m.Count, 1, 1)
		return &protocol.AutoIncrementReply{First: first, Granted: granted}, err
	case protocol.OpTruncate:
		m, err := decode[protocol.Truncate](body)
		if err != nil {
			return nil, err
		}
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		return &protocol.Empty{}, s.Truncate(core.TableID(m.Table))
	case protocol.OpDeleteAll:
		m, err := decode[protocol.DeleteAll](body)
		if err != nil {
			return nil, err
		}
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		return c.deleteAll(s, core.TableID(m.Table))
	case protocol.OpCatalog:
		m, err := decode[protocol.Catalog](body)
		if err != nil {
			return nil, err
		}
		return c.catalog(m)
	case protocol.OpAlter:
		m, err := decode[protocol.Alter](body)
		if err != nil {
			return nil, err
		}
		return c.alter(m)
	case protocol.OpAlterRows:
		m, err := decode[protocol.AlterRows](body)
		if err != nil {
			return nil, err
		}
		return c.alterRows(m)
	case protocol.OpAlterPut:
		m, err := decode[protocol.AlterPut](body)
		if err != nil {
			return nil, err
		}
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		rows := make([]core.Row, len(m.Rows))
		ims := make([][]core.KeyImage, len(m.Rows))
		for i, r := range m.Rows {
			rows[i] = toRow(r)
			if i < len(m.Images) {
				ims[i] = toImages(m.Images[i])
			}
		}
		return &protocol.Empty{}, s.AlterPut(core.TableID(m.Table), rows, ims)
	}
	return nil, &protoErr{msg: "unknown op " + op.String()}
}

func (c *conn) closeScans() {
	for id, s := range c.scans {
		_ = s.h.Close()
		delete(c.scans, id)
	}
	c.closeLookups()
}

func (c *conn) tableOpen(m *protocol.TableOpen) (proto.Message, error) {
	// The session's view: CREATE TABLE ... SELECT opens its own new table.
	s, err := c.session()
	if err != nil {
		return nil, err
	}
	d, ok := s.TableByName(mysqldef.NS(m.Database), m.Table)
	if !ok {
		return nil, &core.Error{Code: core.ErrRefused, Msg: "table " + m.Database + "." + m.Table + " is not in VDB's catalog of record"}
	}
	rep := &protocol.TableOpenReply{Table: uint32(d.ID), Version: d.Version, Kind: kindOf(d.Kind),
		ShadowCheck: d.Kind == core.Mirrored, Identity: uint32(d.Identity)}
	for _, ix := range d.Indexes {
		rep.Indexes = append(rep.Indexes, &protocol.IndexFlags{Id: uint32(ix.ID), Name: ix.Name, Ordered: ix.OrderProven, EqualityProven: ix.EqualityProven})
	}
	for _, col := range d.Columns {
		rep.Fetch = append(rep.Fetch, fetchOf(col.Fetch))
	}
	if c.h.cfg.WriteBatch > 0 {
		rep.BatchRows = uint32(c.h.cfg.WriteBatch)
		rep.BatchUpdate, rep.BatchDelete = c.batchable(&d)
	}
	c.seen[d.ID] = d.Version
	return rep, nil
}

// batchable reports whether a statement's updates and deletes of d may be
// sent in batches: not while a foreign key references d with an action that
// changes other rows (CASCADE, SET NULL, SET DEFAULT), because the statement
// could read those rows before a batch is applied. RESTRICT and NO ACTION
// only check, and their errors stop the batch at the row where they occur.
func (c *conn) batchable(d *core.TableDef) (update, del bool) {
	update, del = true, true
	acts := func(a mysqldef.FKAction) bool { return a != mysqldef.FKRestrict && a != mysqldef.FKNoAction }
	for _, t := range c.h.api.Catalog().Tables() {
		for _, f := range mysqldef.Tab(&t).ForeignKeys {
			if !strings.EqualFold(f.ParentDB, mysqldef.DB(d)) || !strings.EqualFold(f.ParentTable, d.Name) {
				continue
			}
			if acts(f.OnUpdate) {
				update = false
			}
			if acts(f.OnDelete) {
				del = false
			}
		}
	}
	return update, del
}

func (c *conn) next(cur core.Cursor, max int) (core.Batch, bool, error) {
	b, err := cur.Next(max, c.h.cfg.BatchBytes)
	if err == io.EOF {
		return b, true, nil
	}
	return b, false, err
}

func (c *conn) scanOpen(m *protocol.ScanOpen) (*framed, error) {
	s, err := c.session()
	if err != nil {
		return nil, err
	}
	lock := c.iso.ReadLock(m.Facts)
	req := core.ScanRequest{Table: core.TableID(m.Table), Index: core.IndexID(m.Index), Ordered: m.Kind != protocol.ScanKind_SCAN_UNORDERED,
		Columns: toCols(m.Columns), Pushed: m.Pushed, Locks: c.readLocks(s, lock, core.TableID(m.Table), core.IndexID(m.Index), toCols(m.Columns), c.iso.Gaps())}
	if m.Backward {
		req.Dir = core.Backward
	}
	for _, r := range m.Ranges {
		req.Ranges = append(req.Ranges, toRange(r))
	}
	if err := c.intervalLocks(s, req, lock); err != nil {
		return nil, err
	}
	start := time.Now()
	sh, err := s.Scan(req)
	if err != nil {
		return nil, err
	}
	max := int(m.MaxRows)
	if max <= 0 || max > c.h.cfg.BatchRows {
		max = c.h.cfg.BatchRows
	}
	c.nextID++
	id := c.nextID
	sc := &scan{h: sh, table: req.Table}
	// ScanOpenReply: scan (1), then the batches (2-4), then shadow_images
	// (5) and warnings (6).
	rep := &framed{head: &protocol.ScanOpenReply{Scan: id}}
	tail := &protocol.ScanOpenReply{Warnings: c.warnings(req.Table, m.Version)}
	for _, img := range sh.ShadowImages() {
		tail.ShadowImages = append(tail.ShadowImages, img)
	}
	rep.tail = tail
	if !req.Ordered {
		b, end, err := c.next(sh.Merged(), max)
		if err != nil {
			_ = sh.Close()
			return nil, err
		}
		sc.done[0] = end
		rep.batches = append(rep.batches, c.wire(2, b, end))
		c.observe(req.Table, b, start)
	} else {
		b, end, err := c.next(sh.Source(), max)
		if err != nil {
			_ = sh.Close()
			return nil, err
		}
		sc.done[1] = end
		rep.batches = append(rep.batches, c.wire(3, b, end))
		db, dend, err := c.next(sh.Delta(), max)
		if err != nil {
			_ = sh.Close()
			return nil, err
		}
		sc.done[2] = dend
		rep.batches = append(rep.batches, c.wire(4, db, dend))
		c.observe(req.Table, b, start)
	}
	c.scans[id] = sc
	return rep, nil
}

func (c *conn) observe(t core.TableID, b core.Batch, start time.Time) {
	if c.h.stats == nil || len(b.Rows) == 0 {
		return
	}
	n := 0
	for _, r := range b.Rows {
		n += core.RowSize(r)
	}
	c.h.stats.Observe(t, len(b.Rows), n, time.Since(start))
}

func (c *conn) scanNext(m *protocol.ScanNext) (any, error) {
	sc := c.scans[m.Scan]
	if sc == nil {
		return nil, &core.Error{Code: core.ErrInternal, Msg: "unknown scan " + strconv.Itoa(int(m.Scan))}
	}
	if _, err := c.session(); err != nil {
		return nil, err
	}
	var cur core.Cursor
	idx := 0
	switch m.Cursor {
	case protocol.CursorKind_CURSOR_SOURCE:
		cur, idx = sc.h.Source(), 1
	case protocol.CursorKind_CURSOR_DELTA:
		cur, idx = sc.h.Delta(), 2
	default:
		cur = sc.h.Merged()
	}
	if cur == nil || sc.done[idx] {
		return &protocol.ScanNextReply{Batch: &protocol.Batch{End: true}}, nil
	}
	max := int(m.MaxRows)
	if max <= 0 || max > c.h.cfg.BatchRows {
		max = c.h.cfg.BatchRows
	}
	start := time.Now()
	b, end, err := c.next(cur, max)
	if err != nil {
		return nil, err
	}
	sc.done[idx] = end
	c.observe(sc.table, b, start)
	return &framed{batches: []*wireBatch{c.wire(1, b, end)}}, nil // ScanNextReply.batch
}

// lookup answers keys; a reply larger than the byte cap is cut and continued.
func (c *conn) lookup(m *protocol.Lookup) (*framed, error) {
	s, err := c.session()
	if err != nil {
		return nil, err
	}
	keys := make([]core.Key, len(m.Keys))
	for i, k := range m.Keys {
		keys[i] = toKey(k)
	}
	cur, err := s.Lookup(core.TableID(m.Table), core.IndexID(m.Index), keys, toCols(m.Columns), c.readLocks(s, c.iso.ReadLock(m.Facts), core.TableID(m.Table), core.IndexID(m.Index), toCols(m.Columns), false))
	if err != nil {
		return nil, err
	}
	rep := &protocol.LookupReply{Warnings: c.warnings(core.TableID(m.Table), m.Version)}
	for _, img := range cur.Shadows() {
		rep.ShadowImages = append(rep.ShadowImages, img)
	}
	st := &lookupState{cur: cur}
	b, err := c.fillLookup(st)
	if err != nil {
		_ = cur.Close()
		return nil, err
	}
	if !st.done {
		c.keepLookup(st)
		rep.Continuation = st.key
	}
	return c.lookupReply(b, st.done, rep), nil
}

// lookupState is a lookup whose rows did not fit one reply: vdb.so reads the
// rest with LookupNext and the continuation key.
type lookupState struct {
	cur  core.LookupCursor
	key  []byte
	done bool
}

// maxOpenLookups bounds the lookups a connection keeps open for LookupNext;
// a nested-loop join leaves one per handler, so past this many the oldest is
// one vdb.so has abandoned.
const maxOpenLookups = 64

func (c *conn) keepLookup(st *lookupState) {
	if c.lookups == nil {
		c.lookups = map[string]*lookupState{}
	}
	if len(c.lookups) >= maxOpenLookups {
		var oldest string
		var at uint64
		for k := range c.lookups {
			if n, _ := strconv.ParseUint(k, 36, 64); oldest == "" || n < at {
				oldest, at = k, n
			}
		}
		_ = c.lookups[oldest].cur.Close()
		delete(c.lookups, oldest)
	}
	c.lookupN++
	st.key = []byte(strconv.FormatUint(c.lookupN, 36))
	c.lookups[string(st.key)] = st
}

func (c *conn) closeLookups() {
	for k, st := range c.lookups {
		_ = st.cur.Close()
		delete(c.lookups, k)
	}
}

// lookupReply is a LookupReply: the batch (1), then rest's continuation
// (2), shadow_images (3) and warnings (4).
func (c *conn) lookupReply(b core.Batch, end bool, rest *protocol.LookupReply) *framed {
	return &framed{batches: []*wireBatch{c.wire(1, b, end)}, tail: rest}
}

// fillLookup reads the cursor into one reply: up to VDB_BATCH_ROWS rows and
// VDB_BATCH_BYTES, or to its end. Reading on to the end when it is near keeps
// a lookup of a few rows to one request and no open cursor.
func (c *conn) fillLookup(st *lookupState) (core.Batch, error) {
	var all core.Batch
	size := 0
	for len(all.Rows) < c.h.cfg.BatchRows && size < c.h.cfg.BatchBytes {
		b, err := st.cur.Next(c.h.cfg.BatchRows-len(all.Rows), c.h.cfg.BatchBytes-size)
		all.Rows = append(all.Rows, b.Rows...)
		all.Refs = append(all.Refs, b.Refs...)
		all.KeyIdx = append(all.KeyIdx, b.KeyIdx...)
		for _, r := range b.Rows {
			size += core.RowSize(r)
		}
		if err == io.EOF {
			st.done = true
			_ = st.cur.Close()
			break
		}
		if err != nil {
			return core.Batch{}, err
		}
	}
	return all, nil
}

func (c *conn) lookupNext(m *protocol.LookupNext) (any, error) {
	st := c.lookups[string(m.Continuation)]
	if st == nil {
		return &protocol.LookupReply{Batch: &protocol.Batch{End: true}}, nil
	}
	rep := &protocol.LookupReply{}
	b, err := c.fillLookup(st)
	if err != nil {
		_ = st.cur.Close()
		delete(c.lookups, string(m.Continuation))
		return nil, err
	}
	if st.done {
		delete(c.lookups, string(m.Continuation))
	} else {
		rep.Continuation = st.key
	}
	return c.lookupReply(b, st.done, rep), nil
}

func (c *conn) statsReply(m *protocol.Stats) (proto.Message, error) {
	d, ok := c.h.api.Catalog().Table(core.TableID(m.Table))
	if !ok {
		return nil, &core.Error{Code: core.ErrRefused, Msg: "unknown table"}
	}
	var r *core.KeyRange
	if m.Range != nil {
		kr := toRange(m.Range)
		r = &kr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st := c.h.stats.For(ctx, &d, core.IndexID(m.Index), r)
	rep := &protocol.StatsReply{Records: st.Records, MeanRecLength: st.MeanRecLength, MrrLengthPerRec: st.MrrLengthPerRec,
		RecordsInRange: st.RecordsInRange, BatchCost: st.BatchCost, Estimated: true, DataFileLength: st.DataFileLength}
	for _, ix := range d.Indexes {
		rep.Indexes = append(rep.Indexes, &protocol.IndexStats{Index: uint32(ix.ID), RecPerKey: st.RecPerKey[ix.ID]})
	}
	if m.WholeTableDelete {
		// mysqld reads records right before delete_all_rows and reports it
		// as the statement's affected rows (SD-1), so it must be exact.
		s, err := c.session()
		if err != nil {
			return nil, err
		}
		n, declined, err := s.Count(d.ID)
		if err != nil {
			return nil, err
		}
		if !declined {
			rep.Records, rep.Estimated = n, false
		}
	}
	return rep, nil
}

func (c *conn) insert(t uint32, prows []*protocol.Row, pims []*protocol.Images) (proto.Message, error) {
	s, err := c.session()
	if err != nil {
		return nil, err
	}
	rows := make([]core.Row, len(prows))
	ims := make([][]core.KeyImage, len(prows))
	for i, r := range prows {
		rows[i] = toRow(r)
		if i < len(pims) {
			ims[i] = toImages(pims[i])
		}
	}
	res, err := c.insertRows(s, core.TableID(t), rows, ims)
	if err != nil {
		return nil, err
	}
	rep := &protocol.InsertReply{}
	for _, e := range res {
		if e != nil {
			rep.Results = append(rep.Results, &protocol.WriteResult{Error: toError(e)})
		} else {
			rep.Results = append(rep.Results, &protocol.WriteResult{Ok: true})
		}
	}
	for len(rep.Results) < len(rows) {
		rep.Results = append(rep.Results, &protocol.WriteResult{Ok: true})
	}
	return rep, nil
}

// applyBatch applies n rows in order, as n single requests would, and stops
// at the first error. A row's error is its result (the last one), so vdb.so
// reports it at that row; an error that ends the whole call (a lock wait
// timeout, a deadlock, a kill) is the reply's error, as it would be for the
// single request.
func (c *conn) applyBatch(n int, apply func(i int) error) (proto.Message, error) {
	rep := &protocol.InsertReply{Results: make([]*protocol.WriteResult, 0, n)}
	for i := 0; i < n; i++ {
		if err := apply(i); err != nil {
			if !perRow(err) && !isRowError(err) {
				return nil, err
			}
			rep.Results = append(rep.Results, &protocol.WriteResult{Error: toError(err)})
			return rep, nil
		}
		rep.Results = append(rep.Results, &protocol.WriteResult{Ok: true})
	}
	return rep, nil
}

func (c *conn) alterRows(m *protocol.AlterRows) (any, error) {
	s, err := c.session()
	if err != nil {
		return nil, err
	}
	cur := s.AlterRows(core.TableID(m.Table))
	var all core.Batch
	for {
		b, err := cur.Next(c.h.cfg.BatchRows, 0)
		all.Rows = append(all.Rows, b.Rows...)
		all.Refs = append(all.Refs, b.Refs...)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	return &framed{batches: []*wireBatch{newWireBatch(1, all, true)}}, nil // ScanNextReply.batch
}

func lower(s string) string { return strings.ToLower(s) }

// isRowError reports whether err belongs to the row being written (a
// duplicate key) rather than the whole call.
func isRowError(err error) bool {
	ce, ok := err.(*core.Error)
	return ok && ce.Code == core.ErrDuplicateKey
}
