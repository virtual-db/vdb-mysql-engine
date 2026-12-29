// statements.go: MySQL's answers about a client's DDL and lookups.
package engine

import (
	storage "github.com/virtual-db/vdb-mysql-storage"

	"github.com/virtual-db/vdb-mysql-engine/host"
)

// BeforeDDL allows every change: mysqld checks foreign keys in DDL itself.
func (mysql) BeforeDDL(storage.DDL, storage.Tables) error { return nil }

// Lookup reads an index by its own columns, with the statement's lock.
func (mysql) Lookup(_ *host.TableDef, _ host.IndexID, lock storage.LockMode) storage.LookupPlan {
	return storage.LookupPlan{Lock: lock}
}

// TableData tells vdb.so nothing more about a table: mysqld reads foreign keys
// from its own dictionary.
func (mysql) TableData(*host.TableDef) []byte { return nil }
