// Package protocol — version.go
package protocol

// Version is the plug-in protocol version, raised on any incompatible change.
const Version = 3

// MinVersion is the oldest version vdb-mysql accepts: the current and the
// previous one (product doc 04 §1). A version 2 vdb.so reports a login as an
// Event after the client is in (OpConnect came with version 3), so a plugin
// cannot refuse it. Version 1 sends no ReadLockFacts, so every read would
// silently lock.
const MinVersion = 2

// Accepts reports whether v is an accepted protocol version.
func Accepts(v uint32) bool { return v >= MinVersion && v <= Version && v > 0 }
