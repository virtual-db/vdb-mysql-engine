package lock

import (
	"bytes"

	core "github.com/virtual-db/vdb-core"
)

// Mode is a lock mode, defined by Modes.
type Mode uint8

// Resource is what a lock covers: one key image (Point), one range of images
// (Range), or a whole index (Whole), within (Table, Index).
type Resource struct {
	Table core.TableID
	Index core.IndexID
	Point core.KeyImage
	Range *core.ImageRange
	Whole bool
}

// Modes defines the lock modes. Conflicts is asked only about overlapping
// resources held by other transactions. Covers reports whether a held lock on
// the same resource makes a wanted one unnecessary (nil: only the same mode).
// WaitOnly modes are waited for but not kept.
type Modes struct {
	Names     []string
	Conflicts func(held, wanted Mode, heldRes, wantedRes Resource) bool
	Covers    func(held, wanted Mode) bool
	WaitOnly  func(m Mode) bool
}

// Mark is a position in a transaction's list of held locks.
type Mark uint64

// WaitFunc is told the connection id of a lock holder before a call blocks.
type WaitFunc func(holder uint64)

// Stats are the lock table's counters.
type Stats struct {
	Entries   uint64
	Bytes     uint64
	Waits     uint64
	Deadlocks uint64
	Timeouts  uint64
}

// Bounds compare as prefixes, as the core's ranges do: a bound on fewer key
// parts covers every longer key.

// InLow reports whether img is at or after the range's low bound.
func InLow(img core.KeyImage, r core.ImageRange) bool {
	if len(r.Low) == 0 {
		return true
	}
	c := bytes.Compare(img[:min(len(img), len(r.Low))], r.Low)
	return c > 0 || (c == 0 && r.LowIncl)
}

// InHigh reports whether img is at or before the range's high bound.
func InHigh(img core.KeyImage, r core.ImageRange) bool {
	if len(r.High) == 0 {
		return true
	}
	c := bytes.Compare(img[:min(len(img), len(r.High))], r.High)
	return c < 0 || (c == 0 && r.HighIncl)
}

// InRange reports whether img lies within r.
func InRange(img core.KeyImage, r core.ImageRange) bool { return InLow(img, r) && InHigh(img, r) }
