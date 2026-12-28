/*
 * Copyright (C) 2026, 2026 Hopsworks AB
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301,
 * USA.
 */

package batchwrite

import (
	"fmt"
	"net/http"
	"testing"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

// A YEAR takes one byte: storing it leaves the other columns of the row and
// the key as they were sent, whatever the order of the columns.
func TestBatchWriteYearLeavesOtherColumns(t *testing.T) {
	createStored(t, "stored_year", "id INT NOT NULL PRIMARY KEY, y YEAR NOT NULL, "+
		"a TINYINT UNSIGNED NOT NULL, b TINYINT UNSIGNED NOT NULL, n INT NOT NULL, y2 YEAR NOT NULL, m INT NOT NULL")
	createStored(t, "stored_year_first", "y YEAR NOT NULL, id INT NOT NULL PRIMARY KEY, n INT NOT NULL")
	createStored(t, "stored_year_key", "y YEAR NOT NULL, id INT NOT NULL, n INT NOT NULL, PRIMARY KEY (y, id)")
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()
	count := func(table, where string) int {
		t.Helper()
		var rows int
		if err := mysql.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s.%s WHERE %s", testdbs.DB004, table, where)).
			Scan(&rows); err != nil {
			t.Fatal(err)
		}
		return rows
	}

	const n = 0x12345678
	columns := [][2]any{{"y", 2026}, {"a", 201}, {"b", 202}, {"n", n}, {"y2", 1901}, {"m", n}}
	reversed := [][2]any{}
	for i := len(columns) - 1; i >= 0; i-- {
		reversed = append(reversed, columns[i])
	}
	for id, order := range [][][2]any{columns, reversed} {
		mustStore(t, storedOp{"stored_year", config.PK_INSERT_OPERATION, map[string]any{"id": id}, order})
		if count("stored_year", fmt.Sprintf(
			"id = %d AND y = 2026 AND a = 201 AND b = 202 AND n = %[2]d AND y2 = 1901 AND m = %[2]d", id, n)) != 1 {
			t.Errorf("row %d does not hold the values that were sent", id)
		}
	}

	mustStore(t, storedOp{"stored_year_first", config.PK_INSERT_OPERATION, map[string]any{"id": 77}, [][2]any{{"y", 2155}, {"n", n}}})
	if count("stored_year_first", fmt.Sprintf("id = 77 AND y = 2155 AND n = %d", n)) != 1 {
		t.Errorf("the row with key 77 is not stored under its key")
	}

	// a map has no order: repeat, so that both orders of the key are sent
	for id := n; id < n+20; id++ {
		mustStore(t, storedOp{"stored_year_key", config.PK_INSERT_OPERATION, map[string]any{"y": 2000, "id": id}, [][2]any{{"n", id}}})
	}
	if rows := count("stored_year_key", fmt.Sprintf("y = 2000 AND id = n AND id >= %d", n)); rows != 20 {
		t.Errorf("%d of 20 rows are stored under the key that was sent", rows)
	}
}

// A TIME out of range is refused. Changed to the nearest limit, it would be
// the key of the row at the limit.
func TestBatchWriteTimeOutOfRange(t *testing.T) {
	const table = "stored_time"
	createStored(t, table, "k TIME NOT NULL PRIMARY KEY, v TIME")
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()
	limits := []string{"838:59:59", "-838:59:59"}
	for _, k := range limits {
		mustStore(t, storedOp{table, config.PK_INSERT_OPERATION, map[string]any{"k": k}, [][2]any{{"v", k}}})
	}
	for _, k := range []string{"839:00:00", "-839:00:00", "2000:00:00"} {
		if codes := sendStoredOps(t, config.BATCH_DELETE_HTTP_VERB, testutils.NewBatchDeleteURL(),
			storedOp{table, config.PK_DELETE_OPERATION, map[string]any{"k": k}, nil}); codes[0] != http.StatusBadRequest {
			t.Errorf("a delete of the key %s is answered with %d, want 400", k, codes[0])
		}
		if codes := sendStoredOps(t, config.PK_HTTP_VERB, testutils.NewBatchWriteURL(),
			storedOp{table, config.PK_WRITE_OPERATION, map[string]any{"k": "00:00:01"}, [][2]any{{"v", k}}}); codes[0] != http.StatusBadRequest {
			t.Errorf("a write of the value %s is answered with %d, want 400", k, codes[0])
		}
	}
	var rows int
	if err := mysql.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s.%s WHERE k = v", testdbs.DB004, table)).
		Scan(&rows); err != nil || rows != len(limits) {
		t.Errorf("%d rows are left, want %d (%v)", rows, len(limits), err)
	}
}
