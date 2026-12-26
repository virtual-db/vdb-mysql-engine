// Package engine is VDB's storage engine for MySQL: the storage library with
// MySQL's answers, behind the interface through which vdb-mysql reaches
// storage. It starts nothing and imports nothing of VDB but the storage
// library.
//
//	eng, err := engine.New(settings, host)
//	err = eng.Connect(ctx)
//	// hand eng.Serve and eng.ServeKill to the socket, eng.Source to vdb-core
package engine

import (
	"github.com/virtual-db/vdb-mysql-engine/host"
	storage "github.com/virtual-db/vdb-mysql-storage"
)

// The names in the engine's interface. They are the storage library's.
type (
	SourceSettings = storage.SourceSettings
	Range          = storage.Range
	Source         = storage.Source
	TableInfo      = storage.TableInfo
	ColumnInfo     = storage.ColumnInfo
	IndexInfo      = storage.IndexInfo
	ForeignKeyInfo = storage.ForeignKeyInfo
	TableText      = storage.TableText
	ObjectText     = storage.ObjectText
	Figures        = storage.Figures
	Product        = storage.Product
	Rows           = storage.Rows
	FKAction       = storage.FKAction
)

// The referential actions, object kinds and the vdb schema's NULL.
const (
	FKRestrict = storage.FKRestrict
	FKNoAction = storage.FKNoAction
	FKCascade  = storage.FKCascade
	FKSetNull  = storage.FKSetNull

	View      = storage.View
	Procedure = storage.Procedure
	Function  = storage.Function
	Trigger   = storage.Trigger

	NULL = storage.NULL
)

// Helpers of the vdb schema and the catalog.
var (
	Time      = storage.Time
	Namespace = storage.Namespace
)

// Settings are what the engine is built from.
type Settings struct {
	Source SourceSettings
	// Release is the mysqld release the image runs; it picks the proven
	// collations.
	Release string
	// CollationsUnderTest are treated as proven; for the proof suite only.
	CollationsUnderTest []string
	InsertBatch         int
	WriteBatch          int // rows per batched UPDATE/DELETE request; 0: off
	AutoIncrementGap    uint64
}

// Engine is MySQL's storage.
type Engine struct{ *storage.Storage }

// New builds storage with MySQL's answers. h is what storage needs from
// vdb-core.
func New(s Settings, h host.DriverAPI) (*Engine, error) {
	st, err := storage.New(storage.Settings{Source: s.Source, CollationsUnderTest: s.CollationsUnderTest,
		InsertBatch: s.InsertBatch, WriteBatch: s.WriteBatch, AutoIncrementGap: s.AutoIncrementGap}, h, mysql{release: s.Release})
	if err != nil {
		return nil, err
	}
	return &Engine{st}, nil
}

// SchemaTables returns the CREATE TABLE statements of the vdb schema.
func SchemaTables() []string { return storage.SchemaTables("vdb_mysql_storage") }
