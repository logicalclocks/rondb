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

// The benchmarks on tables that are not NDB tables: the baseline of
// classical MySQL.
//
// The MySQL server of a RonDB cluster has the NDB storage engine, and
// InnoDB as well: .load_tpch --engine innodb makes the tpch tables InnoDB
// tables there.  A classical MySQL server has no NDB.  The shell reaches
// one with --no-rdrs (there is no RDRS to connect to), and .load_sql and
// .load_tpch create their tables in its default storage engine.
//
// Tables that are not NDB tables are loaded through the MySQL server, RDRS
// and RonSQL do not reach them: .bench_tpch runs its MySQL side only, and
// what is about NDB only is left out, the partitioning and the fanout
// tables of .load_tpch and the DBSPJ counters of a run.

import (
	"fmt"
	"strings"

	"github.com/logicalclocks/rondb/tools/rondb-cli/internal/ui"
)

// The storage engines .load_tpch --engine names, as the shell prints them.
const (
	tpchEngineNDB    = "NDB"
	tpchEngineInnoDB = "InnoDB"
)

// tpchEngineName returns the name of a storage engine as the shell prints
// it: NDB for the ndbcluster of information_schema.
func tpchEngineName(engine string) string {
	switch strings.ToLower(engine) {
	case "ndb", "ndbcluster":
		return tpchEngineNDB
	case "innodb":
		return tpchEngineInnoDB
	}
	return engine
}

// tpchTableEngines returns the storage engine of each table of the tpch
// database (tpchEngineName), by table name.
func (s *Shell) tpchTableEngines() (map[string]string, error) {
	_, rows, _, err := s.mysqlClient.Query("SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES " +
		"WHERE TABLE_SCHEMA = '" + tpchDatabase + "' AND TABLE_TYPE = 'BASE TABLE'")
	if err != nil {
		return nil, err
	}
	engines := map[string]string{}
	for _, row := range rows {
		if len(row) < 2 {
			continue
		}
		engines[strings.ToLower(tpchCellString(row[0]))] = tpchEngineName(tpchCellString(row[1]))
	}
	return engines, nil
}

// tpchOtherEngine returns the storage engine of the TPC-H tables when it is
// not NDB: InnoDB after .load_tpch --engine innodb, the default engine of a
// classical MySQL server.  It is "" for NDB tables, and also when the
// tables are not there or cannot be read: a run then goes on as on NDB
// tables and fails for its own reasons.
func (s *Shell) tpchOtherEngine() string {
	if s.mysqlClient == nil {
		return ""
	}
	engines, err := s.tpchTableEngines()
	if err != nil {
		return ""
	}
	for _, table := range GetTPCHTables() {
		if engine, exists := engines[table.Name]; exists && engine != tpchEngineNDB {
			return engine
		}
	}
	return ""
}

// mysqlHasNDB reports whether the MySQL server of the shell has the NDB
// storage engine, which a classical MySQL server has not, or has disabled.
// The server is asked once.
func (s *Shell) mysqlHasNDB() (bool, error) {
	if s.mysqlNDB != nil {
		return *s.mysqlNDB, nil
	}
	if s.mysqlClient == nil {
		return false, fmt.Errorf("MySQL not connected")
	}
	_, rows, _, err := s.mysqlClient.Query(
		"SELECT SUPPORT FROM information_schema.ENGINES WHERE ENGINE = 'ndbcluster'")
	if err != nil {
		return false, fmt.Errorf("failed to read the storage engines of the MySQL server: %w", err)
	}
	has := false
	if len(rows) > 0 && len(rows[0]) > 0 {
		switch strings.ToUpper(tpchCellString(rows[0][0])) {
		case "YES", "DEFAULT":
			has = true
		}
	}
	s.mysqlNDB = &has
	return has, nil
}

// mysqlIsClassical reports whether the MySQL server is known to have no
// NDB storage engine: false also when the server cannot be asked.  It is
// for what a run leaves out on a classical MySQL server and never fails for.
func (s *Shell) mysqlIsClassical() bool {
	ndb, err := s.mysqlHasNDB()
	return err == nil && !ndb
}

// mysqlDefaultEngine names the default storage engine of the MySQL server,
// "default" when it cannot be read.
func (s *Shell) mysqlDefaultEngine() string {
	_, rows, _, err := s.mysqlClient.Query("SELECT @@default_storage_engine")
	if err != nil || len(rows) == 0 || len(rows[0]) == 0 {
		return "default"
	}
	return tpchCellString(rows[0][0])
}

// benchEngineClause returns the ENGINE clause of a table that a benchmark
// creates through the MySQL server: " ENGINE=NDB" on the MySQL server of a
// RonDB cluster.  On a classical MySQL server it is empty, so the table is
// created in the default storage engine of that server, and a line says
// which one that is.
func (s *Shell) benchEngineClause() (string, error) {
	ndb, err := s.mysqlHasNDB()
	if err != nil {
		return "", err
	}
	if ndb {
		return " ENGINE=NDB", nil
	}
	fmt.Println(ui.Info(fmt.Sprintf(
		"The MySQL server has no NDB storage engine: creating tables in its %s storage engine", s.mysqlDefaultEngine())))
	return "", nil
}
