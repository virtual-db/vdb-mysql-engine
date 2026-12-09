// Package config — classes.go
//
// Environment classes (doc 13 §3.3): one preset per class name. The values
// are starting points until spike S10 measures footprints (product doc 18
// §3); any single value can be set with its own variable.
//
// BufferPool: mysqld keeps its on-disk internal temporary tables in InnoDB,
// so a statement whose temporary table outgrows tmp_table_size reads it back
// through this pool. At 32M a semijoin weedout over 2M Source rows did 261,001
// pool reads and took 33.6 s; at 256M it did none and took 10.5 s
// (vdb-planning experiments/2026-12-09-bottlenecks, runs e0 and e3). The pool
// is a fixed cap: it does not grow with the Source.
package config

// Class is one environment class's sizes.
type Class struct {
	SortBuffer           string
	JoinBuffer           string
	TmpTableSize         string
	TemptableMaxRAM      string
	BufferPool           string // innodb_buffer_pool_size: holds mysqld's on-disk internal temporary tables
	MaxConnections       int
	SourceMaxConnections int
}

// Classes are the known presets.
var Classes = map[string]Class{
	"small":  {SortBuffer: "256K", JoinBuffer: "256K", TmpTableSize: "16M", TemptableMaxRAM: "64M", BufferPool: "256M", MaxConnections: 50, SourceMaxConnections: 8},
	"medium": {SortBuffer: "1M", JoinBuffer: "1M", TmpTableSize: "64M", TemptableMaxRAM: "256M", BufferPool: "512M", MaxConnections: 150, SourceMaxConnections: 24},
	"large":  {SortBuffer: "2M", JoinBuffer: "2M", TmpTableSize: "256M", TemptableMaxRAM: "1G", BufferPool: "1G", MaxConnections: 500, SourceMaxConnections: 64},
}
