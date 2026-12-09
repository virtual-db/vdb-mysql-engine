package fk

import (
	"strings"

	core "github.com/virtual-db/vdb-core"

	"github.com/virtual-db/vdb-mysql-engine/internal/mysqldef"
)

// Detail is the text InnoDB puts in the parentheses of ER_NO_REFERENCED_ROW_2
// and ER_ROW_IS_REFERENCED_2 (row_ins_set_detailed and
// dict_print_info_on_foreign_key_in_create_format in MySQL 8.4): the child
// table, then the constraint as SHOW CREATE TABLE prints it, with RESTRICT
// written out and NO ACTION left out. For example:
//
//	`db`.`child`, CONSTRAINT `fk_c` FOREIGN KEY (`pid`) REFERENCES `parent` (`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
func Detail(child *core.TableDef, f mysqldef.ForeignKey) string {
	var b strings.Builder
	db := mysqldef.DB(child)
	b.WriteString(quote(db) + "." + quote(child.Name))
	b.WriteString(", CONSTRAINT " + quote(f.Name) + " FOREIGN KEY (")
	for i, col := range f.Columns {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quote(columnName(child, col)))
	}
	b.WriteString(") REFERENCES ")
	if f.ParentDB != db { // dict_tables_have_same_db compares bytes
		b.WriteString(quote(f.ParentDB) + ".")
	}
	b.WriteString(quote(f.ParentTable) + " (")
	for i, c := range f.ParentColumns {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quote(c))
	}
	b.WriteString(")")
	b.WriteString(actionText(" ON DELETE ", f.OnDelete))
	b.WriteString(actionText(" ON UPDATE ", f.OnUpdate))
	return b.String()
}

func actionText(prefix string, a mysqldef.FKAction) string {
	switch a {
	case mysqldef.FKCascade:
		return prefix + "CASCADE"
	case mysqldef.FKSetNull:
		return prefix + "SET NULL"
	case mysqldef.FKNoAction:
		return ""
	}
	return prefix + "RESTRICT"
}

func columnName(d *core.TableDef, pos uint16) string {
	for _, c := range d.Columns {
		if c.Pos == pos {
			return c.Name
		}
	}
	if int(pos) < len(d.Columns) {
		return d.Columns[pos].Name
	}
	return ""
}

// quote is InnoDB's innobase_quote_identifier with sql_quote_show_create on:
// backticks, a backtick inside doubled.
func quote(id string) string {
	return "`" + strings.ReplaceAll(id, "`", "``") + "`"
}
