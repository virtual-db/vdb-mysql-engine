// Package source — ahead.go
//
// Read-ahead: while the caller works on one batch of Source rows, the next
// request is already on its way to the Source. Without it a scan alternates
// between the Source and VDB: the Source idles while VDB, mysqld and the
// client use a page, and VDB idles while the Source reads the next one, so a
// statement takes the sum of both. With it the two overlap.
//
// What is read does not change: the next request is the one the cursor would
// send anyway (the same keyset position, the same limit), on the same
// snapshot connection, inside the same consistent snapshot. Only when it is
// sent changes.
package source

import (
	core "github.com/virtual-db/vdb-core"
)

// readAheadFrom is the number of batches a cursor returns before it starts
// reading ahead. A statement that stops early (LIMIT, EXISTS, a point lookup
// answered by the first page) never sends a request it would not have sent;
// a statement that asks for a second batch is reading many rows.
const readAheadFrom = 2

type aheadResult struct {
	rows core.SourceRows
	err  error
}

// aheadCursor reads one batch ahead of its caller.
type aheadCursor struct {
	inner   core.SourceCursor
	served  int
	pending chan aheadResult
	left    core.SourceRows // rows of a batch beyond a smaller maxRows
	leftErr error
}

func newAheadCursor(inner core.SourceCursor) *aheadCursor { return &aheadCursor{inner: inner} }

func (c *aheadCursor) Next(maxRows int) (core.SourceRows, error) {
	var out core.SourceRows
	var err error
	switch {
	case len(c.left.Rows) > 0:
		out, err = c.left, c.leftErr
		c.left, c.leftErr = core.SourceRows{}, nil
	case c.pending != nil:
		r := <-c.pending
		c.pending = nil
		out, err = r.rows, r.err
	default:
		out, err = c.inner.Next(maxRows)
	}
	// A batch read ahead under a larger maxRows is handed out in parts.
	if maxRows > 0 && len(out.Rows) > maxRows {
		out, c.left = splitRows(out, maxRows)
		c.leftErr, err = err, nil
		return out, nil
	}
	c.served++
	if err == nil && c.served >= readAheadFrom {
		ch := make(chan aheadResult, 1)
		c.pending = ch
		go func() {
			rows, err := c.inner.Next(maxRows)
			ch <- aheadResult{rows, err}
		}()
	}
	return out, err
}

// Close waits for a request in flight, so the snapshot's connection is free
// for the statement's next request, then closes the cursor.
func (c *aheadCursor) Close() error {
	if c.pending != nil {
		<-c.pending
		c.pending = nil
	}
	return c.inner.Close()
}

// splitRows cuts a batch after n rows. Both parts share the batch's
// allocation; each part is a batch of its own for the caller.
func splitRows(b core.SourceRows, n int) (head, tail core.SourceRows) {
	cut := func(xs []core.Row) ([]core.Row, []core.Row) {
		if len(xs) <= n {
			return xs, nil
		}
		return xs[:n:n], xs[n:]
	}
	head.Rows, tail.Rows = cut(b.Rows)
	if len(b.Keys) > n {
		head.Keys, tail.Keys = b.Keys[:n:n], b.Keys[n:]
	} else {
		head.Keys = b.Keys
	}
	if len(b.Images) > n {
		head.Images, tail.Images = b.Images[:n:n], b.Images[n:]
	} else {
		head.Images = b.Images
	}
	if len(b.KeyIdx) > n {
		head.KeyIdx, tail.KeyIdx = b.KeyIdx[:n:n], b.KeyIdx[n:]
	} else {
		head.KeyIdx = b.KeyIdx
	}
	return head, tail
}

// ReadAhead wraps a cursor as VDB_SOURCE_READ_AHEAD does (tests).
func ReadAhead(c core.SourceCursor) core.SourceCursor { return newAheadCursor(c) }
