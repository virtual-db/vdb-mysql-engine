// Package engine_test checks MySQL's lists (vdb-mysql#23, vdb-tests#16).
package engine_test

import (
	"testing"

	engine "github.com/virtual-db/vdb-mysql-engine"
)

func TestCollationsProven(t *testing.T) {
	if !engine.CollationsProven("8.4.13") {
		t.Fatal("8.4.13 is listed")
	}
	for _, release := range []string{"8.4.12", "9.1.0", "0.0.0-none", ""} {
		if engine.CollationsProven(release) {
			t.Fatalf("CollationsProven(%q) = true; proven.yaml has no entry for it", release)
		}
	}
}
