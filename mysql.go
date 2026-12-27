// Package engine — mysql.go: MySQL's answers to the storage library.
package engine

import (
	_ "embed"
	"encoding/json"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"

	storage "github.com/virtual-db/vdb-mysql-storage"
)

type mysql struct{ release string }

var _ storage.Dialect = mysql{}

// SessionParams bounds each Source statement's run time.
func (mysql) SessionParams(s storage.SourceSettings) map[string]string {
	return map[string]string{"max_execution_time": strconv.FormatInt(s.RequestTimeout.Milliseconds(), 10)}
}

// ExplainRows returns the first rows_examined_per_scan in an EXPLAIN document.
func (mysql) ExplainRows(doc []byte) (uint64, error) {
	var v any
	if err := json.Unmarshal(doc, &v); err != nil {
		return 0, err
	}
	return findRows(v), nil
}

func findRows(v any) uint64 {
	switch x := v.(type) {
	case map[string]any:
		if n, ok := x["rows_examined_per_scan"].(float64); ok {
			return uint64(n)
		}
		for _, y := range x {
			if n := findRows(y); n > 0 {
				return n
			}
		}
	case []any:
		for _, y := range x {
			if n := findRows(y); n > 0 {
				return n
			}
		}
	}
	return 0
}

// LockRules: MySQL's InnoDB rules are the library's defaults.
func (mysql) LockRules() storage.LockRules { return storage.LockRules{} }

// ForeignKeyAction writes the words as InnoDB's error messages do.
func (mysql) ForeignKeyAction(a storage.FKAction) string {
	switch a {
	case storage.FKCascade:
		return "CASCADE"
	case storage.FKSetNull:
		return "SET NULL"
	case storage.FKNoAction:
		return ""
	}
	return "RESTRICT"
}

//go:embed proven.yaml
var provenYAML []byte

//go:embed pushdown.yaml
var pushdownYAML []byte

type release struct {
	Order    []string `yaml:"order"`
	Equality []string `yaml:"equality"`
}

// longest returns the listed prefix of v that is longest, or "".
func longest[T any](m map[string]T, v string) string {
	best := ""
	for r := range m {
		if strings.HasPrefix(v, r) && len(r) > len(best) {
			best = r
		}
	}
	return best
}

func proven() map[string]release {
	var f struct {
		Releases map[string]release `yaml:"releases"`
	}
	if err := yaml.Unmarshal(provenYAML, &f); err != nil {
		return nil
	}
	return f.Releases
}

// CollationsProven reports whether the collation proof suite's results
// (proven.yaml) cover a mysqld release. vdb-mysql's image build runs it and
// fails without them (vdb-mysql#23): on an unproven release every
// non-binary string index would read whole tables.
func CollationsProven(release string) bool { return longest(proven(), release) != "" }

// ProvenCollations returns the release's lists.
func (m mysql) ProvenCollations() (order, equality []string) {
	p := proven()
	r := p[longest(p, m.release)]
	return r.Order, r.Equality
}

// PushdownConditions reads the pushdown certification suite's allowlist.
func (mysql) PushdownConditions(sourceVersion string) (operators, functions []string) {
	var f struct {
		Versions map[string]struct {
			Operators []string `yaml:"operators"`
			Functions []string `yaml:"functions"`
		} `yaml:"versions"`
	}
	if err := yaml.Unmarshal(pushdownYAML, &f); err != nil {
		return nil, nil
	}
	e := f.Versions[longest(f.Versions, sourceVersion)]
	return e.Operators, e.Functions
}
