// Package config — classes.go
//
// Environment classes (doc 13 §3.3): one preset per class name. The values
// are starting points until spike S10 measures footprints (product doc 18
// §3); any single value can be set with its own variable, and any other
// mysqld option with a file in VDB_MYSQLD_CONF_DIR.
//
// TmpTableSize and TemptableMaxRAM: VDB's mysqld builds its temporary tables
// from Source rows (semijoin weedout, GROUP BY, derived tables), so they are
// sized for that rather than MySQL's stock 16M tmp_table_size. A weedout over
// 2M Source rows took 33.6 s with 16M/64M (its table went to disk) and 8.1 s
// with 1G/1G (vdb-planning experiments/2026-12-09-bottlenecks, runs e0 and
// e2). Both are caps: memory is used only by a statement that needs it.
package config

// Class is one environment class's sizes.
type Class struct {
	SortBuffer           string
	JoinBuffer           string
	TmpTableSize         string
	TemptableMaxRAM      string
	MaxConnections       int
	SourceMaxConnections int
}

// Classes are the known presets.
var Classes = map[string]Class{
	"small":  {SortBuffer: "256K", JoinBuffer: "256K", TmpTableSize: "256M", TemptableMaxRAM: "1G", MaxConnections: 50, SourceMaxConnections: 8},
	"medium": {SortBuffer: "1M", JoinBuffer: "1M", TmpTableSize: "512M", TemptableMaxRAM: "2G", MaxConnections: 150, SourceMaxConnections: 24},
	"large":  {SortBuffer: "2M", JoinBuffer: "2M", TmpTableSize: "1G", TemptableMaxRAM: "4G", MaxConnections: 500, SourceMaxConnections: 64},
}
