// Package source_test — tests/ahead_test.go
//
// Read-ahead: the cursor's batches, their order and their end are the same
// with and without it; it never sends a request before the second batch is
// asked for; Close waits for a request in flight.
package source_test

import (
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/virtual-db/vdb-core"

	. "github.com/virtual-db/vdb-mysql-engine/internal/source"
)

// fakeCursor returns batches of n rows numbered from 0, then io.EOF.
type fakeCursor struct {
	mu       sync.Mutex
	batches  int
	n        int
	calls    atomic.Int32
	inFlight atomic.Int32
	maxSeen  int32
	closed   bool
	delay    time.Duration
}

func (f *fakeCursor) Next(maxRows int) (core.SourceRows, error) {
	if v := f.inFlight.Add(1); v > 1 {
		panic("two requests at once")
	}
	defer f.inFlight.Add(-1)
	i := int(f.calls.Add(1)) - 1
	time.Sleep(f.delay)
	if i >= f.batches {
		return core.SourceRows{}, io.EOF
	}
	var out core.SourceRows
	for j := 0; j < f.n; j++ {
		out.Rows = append(out.Rows, core.Row{{B: []byte(strconv.Itoa(i*f.n + j))}})
		out.Keys = append(out.Keys, core.SourceKey(strconv.Itoa(i*f.n+j)))
	}
	return out, nil
}

func (f *fakeCursor) Close() error { f.mu.Lock(); f.closed = true; f.mu.Unlock(); return nil }

func drain(t *testing.T, c core.SourceCursor, maxRows int) []string {
	t.Helper()
	var got []string
	for {
		b, err := c.Next(maxRows)
		for _, r := range b.Rows {
			got = append(got, string(r[0].B))
		}
		if len(b.Keys) != len(b.Rows) {
			t.Fatalf("keys %d, rows %d", len(b.Keys), len(b.Rows))
		}
		if err == io.EOF {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestReadAheadSameRows(t *testing.T) {
	plain := drain(t, &fakeCursor{batches: 7, n: 5}, 0)
	ahead := drain(t, ReadAhead(&fakeCursor{batches: 7, n: 5, delay: time.Millisecond}), 0)
	if len(plain) != 35 || len(ahead) != len(plain) {
		t.Fatalf("plain %d rows, ahead %d", len(plain), len(ahead))
	}
	for i := range plain {
		if plain[i] != ahead[i] {
			t.Fatalf("row %d: %s vs %s", i, plain[i], ahead[i])
		}
	}
}

func TestReadAheadNotBeforeSecondBatch(t *testing.T) {
	f := &fakeCursor{batches: 10, n: 3}
	c := ReadAhead(f)
	if _, err := c.Next(0); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if n := f.calls.Load(); n != 1 {
		t.Fatalf("after one batch the Source got %d requests, want 1", n)
	}
	if _, err := c.Next(0); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if n := f.calls.Load(); n != 3 {
		t.Fatalf("after two batches the Source got %d requests, want 3 (one ahead)", n)
	}
	if err := c.Close(); err != nil || !f.closed {
		t.Fatalf("close: %v %v", err, f.closed)
	}
}

func TestReadAheadCloseWaits(t *testing.T) {
	f := &fakeCursor{batches: 10, n: 3, delay: 30 * time.Millisecond}
	c := ReadAhead(f)
	c.Next(0)
	c.Next(0) // starts the third request
	c.Close()
	if f.inFlight.Load() != 0 {
		t.Fatal("Close returned with a request in flight")
	}
}

func TestReadAheadSmallerMaxRows(t *testing.T) {
	// Batches of 10 read ahead, then asked for with maxRows 4: every row once, in order.
	f := &fakeCursor{batches: 5, n: 10}
	c := ReadAhead(f)
	var got []string
	for i := 0; ; i++ {
		m := 0
		if i >= 2 {
			m = 4
		}
		b, err := c.Next(m)
		if m > 0 && len(b.Rows) > m {
			t.Fatalf("batch of %d rows for maxRows %d", len(b.Rows), m)
		}
		for _, r := range b.Rows {
			got = append(got, string(r[0].B))
		}
		if err == io.EOF {
			break
		}
	}
	if len(got) != 50 {
		t.Fatalf("%d rows", len(got))
	}
	for i, g := range got {
		if g != strconv.Itoa(i) {
			t.Fatalf("row %d is %s", i, g)
		}
	}
}
