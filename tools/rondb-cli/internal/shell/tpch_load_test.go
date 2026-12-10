/*
   Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is designed to work with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have either included with
   the program or referenced in the documentation.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

package shell

// .load_tpch through the MySQL server (the shell without RDRS), into InnoDB
// tables (--engine innodb), and on a classical MySQL server, one without
// NDB.

import (
	"strings"
	"testing"

	"github.com/logicalclocks/rondb/tools/rondb-cli/internal/dsl"
)

// The statement .load_tpch sends to the MySQL server when the shell runs
// without RDRS.
func TestTPCHReplaceSQL(t *testing.T) {
	ops := []dsl.BatchWriteOperation{
		tpchWriteOp("lineitem", "lineitem_4_1",
			[]dsl.Filter{{Column: "l_orderkey", Value: int64(4)}, {Column: "l_linenumber", Value: 1}},
			[]dsl.WriteColumn{{Column: "l_quantity", Value: "17.00"}, {Column: "l_shipdate", Value: "1996-03-13"}}),
		tpchWriteOp("lineitem", "lineitem_4_2",
			[]dsl.Filter{{Column: "l_orderkey", Value: int64(4)}, {Column: "l_linenumber", Value: 2}},
			[]dsl.WriteColumn{{Column: "l_quantity", Value: "36.00"}, {Column: "l_shipdate", Value: "1996-04-12"}}),
	}
	want := "REPLACE INTO tpch.lineitem (l_orderkey, l_linenumber, l_quantity, l_shipdate) VALUES " +
		"(4, 1, '17.00', '1996-03-13'), (4, 2, '36.00', '1996-04-12')"
	if got := tpchReplaceSQL("lineitem", ops); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

func TestTPCHSQLLiteral(t *testing.T) {
	for _, c := range []struct {
		value interface{}
		want  string
	}{
		{7, "7"},
		{int64(6000000000), "6000000000"},
		{"Supplier#000000001", "'Supplier#000000001'"},
		{`it's a \ here`, `'it''s a \\ here'`},
	} {
		if got := tpchSQLLiteral(c.value); got != c.want {
			t.Errorf("tpchSQLLiteral(%v) = %s, want %s", c.value, got, c.want)
		}
	}
}

// tpchReplaceSQL takes the column list of a statement from its first row,
// so every row a generator builds must name the same columns, and they must
// be columns of the table.
func TestTPCHGeneratedRowsNameTheSameColumns(t *testing.T) {
	columns := func(op dsl.BatchWriteOperation) []string {
		var names []string
		for _, f := range op.Body.Filters {
			names = append(names, f.Column)
		}
		for _, c := range op.Body.WriteColumns {
			names = append(names, c.Column)
		}
		return names
	}
	for _, table := range GetTPCHTables() {
		ddl, ok := tpchTableDDL[table.Name]
		if !ok {
			t.Errorf("%s: no DDL", table.Name)
			continue
		}
		ops := table.Generator(0.01, 0, 5)
		if len(ops) == 0 {
			t.Errorf("%s: no rows generated", table.Name)
			continue
		}
		first := strings.Join(columns(ops[0]), ", ")
		for i, op := range ops {
			if got := strings.Join(columns(op), ", "); got != first {
				t.Errorf("%s row %d: columns %s, the first row has %s", table.Name, i, got, first)
			}
		}
		for _, name := range columns(ops[0]) {
			if !strings.Contains(ddl, "\t"+name+" ") {
				t.Errorf("%s: %s is not a column of the table", table.Name, name)
			}
		}
		if sql := tpchReplaceSQL(table.Name, ops); !strings.HasPrefix(sql, "REPLACE INTO tpch."+table.Name+" ("+first+") VALUES (") {
			t.Errorf("%s: unexpected statement %s", table.Name, sql)
		}
	}
}

// A table that is not an NDB table has nothing of what only NDB takes: the
// partitioning, the fanout comment.  A classical MySQL server gets it
// without an ENGINE clause, --engine innodb as an InnoDB table.
func TestTPCHClassicTableSQL(t *testing.T) {
	for table := range tpchTableDDL {
		classic, ok := tpchClassicTableSQL(table, "")
		if !ok {
			t.Errorf("%s: no DDL for a classical MySQL server", table)
			continue
		}
		for _, word := range []string{"ENGINE", "PARTITION", "NDB"} {
			if strings.Contains(strings.ToUpper(classic), word) {
				t.Errorf("%s: the DDL for a classical MySQL server has %s: %s", table, word, classic)
			}
		}
		if !strings.HasSuffix(classic, ")") {
			t.Errorf("%s: the DDL for a classical MySQL server does not end with the column list: %s", table, classic)
		}
		if ndb, _ := tpchCreateTableSQL(table, 1); !strings.HasPrefix(ndb, classic+" ENGINE=NDB") {
			t.Errorf("%s: the NDB table is not the classical one with an ENGINE clause", table)
		}
		if innodb, _ := tpchClassicTableSQL(table, tpchEngineInnoDB); innodb != classic+" ENGINE=InnoDB" {
			t.Errorf("%s: the InnoDB table is not the classical one with ENGINE=InnoDB: %s", table, innodb)
		}
	}
	if _, ok := tpchClassicTableSQL("nosuch", tpchEngineInnoDB); ok {
		t.Error("DDL for a table that is none of TPC-H")
	}
}

// .load_tpch takes --engine E anywhere among its arguments, and leaves the
// others, --fanout among them, to tpchLoadArgs.
func TestTPCHEngineArg(t *testing.T) {
	for _, c := range []struct {
		args   []string
		rest   string
		engine string
		err    bool
	}{
		{nil, "", "", false},
		{[]string{"0.2", "8", "200"}, "0.2 8 200", "", false},
		{[]string{"0.2", "--engine", "innodb"}, "0.2", tpchEngineInnoDB, false},
		{[]string{"--engine=InnoDB", "1", "8"}, "1 8", tpchEngineInnoDB, false},
		{[]string{"0.2", "--ENGINE", "ndb", "4"}, "0.2 4", tpchEngineNDB, false},
		{[]string{"--engine=ndbcluster", "--fanout", "4"}, "--fanout 4", tpchEngineNDB, false},
		{[]string{"0.2", "--engine"}, "", "", true},
		{[]string{"0.2", "--engine", "myisam"}, "", "", true},
		{[]string{"--engine="}, "", "", true},
	} {
		rest, engine, err := tpchEngineArg(c.args)
		if (err != nil) != c.err {
			t.Errorf("%v: error %v, want an error: %v", c.args, err, c.err)
			continue
		}
		if c.err {
			continue
		}
		if got := strings.Join(rest, " "); got != c.rest || engine != c.engine {
			t.Errorf("%v: %q and engine %q, want %q and %q", c.args, got, engine, c.rest, c.engine)
		}
	}
}

// information_schema names NDB ndbcluster.
func TestTPCHEngineName(t *testing.T) {
	for engine, want := range map[string]string{
		"ndbcluster": tpchEngineNDB, "NDB": tpchEngineNDB, "InnoDB": tpchEngineInnoDB, "innodb": tpchEngineInnoDB,
		"MyISAM": "MyISAM",
	} {
		if got := tpchEngineName(engine); got != want {
			t.Errorf("tpchEngineName(%q) = %q, want %q", engine, got, want)
		}
	}
}

// What the MySQL server said about NDB is kept, and a shell that cannot ask
// is not taken for one on a classical MySQL server.
func TestMySQLIsClassical(t *testing.T) {
	if (&Shell{}).mysqlIsClassical() {
		t.Error("a shell without a MySQL connection is on a classical MySQL server")
	}
	for _, ndb := range []bool{true, false} {
		has := ndb
		s := &Shell{mysqlNDB: &has}
		if got, err := s.mysqlHasNDB(); err != nil || got != ndb {
			t.Errorf("mysqlHasNDB() = %v, %v, want %v", got, err, ndb)
		}
		if s.mysqlIsClassical() == ndb {
			t.Errorf("a MySQL server with NDB = %v: mysqlIsClassical() = %v", ndb, s.mysqlIsClassical())
		}
	}
}
