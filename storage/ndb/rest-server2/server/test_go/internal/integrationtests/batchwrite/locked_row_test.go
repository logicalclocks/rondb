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
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"testing"
	"time"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

// whileLocked runs batch while another transaction has executed statement, and
// holds its row locks for longer than one lock wait timeout, which it returns.
func whileLocked(t *testing.T, mysql *sql.DB, statement string, batch func()) time.Duration {
	t.Helper()
	conn, err := mysql.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var timeout int
	if err := mysql.QueryRow("SELECT CAST(config_value AS SIGNED) FROM ndbinfo.config_values v" +
		" JOIN ndbinfo.config_params p ON v.config_param = p.param_number" +
		" WHERE p.param_name = 'TransactionDeadlockDetectionTimeout' LIMIT 1").Scan(&timeout); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"BEGIN", statement} {
		if _, err := conn.ExecContext(context.Background(), s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	released := make(chan error, 1)
	go func() {
		time.Sleep(time.Duration(timeout)*time.Millisecond*3/2 + 500*time.Millisecond)
		_, err := conn.ExecContext(context.Background(), "ROLLBACK")
		released <- err
	}()
	batch()
	if err := <-released; err != nil {
		t.Fatal(err)
	}
	return time.Duration(timeout) * time.Millisecond
}

func countRows(t *testing.T, mysql *sql.DB, name string) (count int) {
	t.Helper()
	if err := mysql.QueryRow("SELECT COUNT(*) FROM " + name).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

// batchOf returns one operation for each of the rows 1 to size.
func batchOf(table, kind string, size int, columns [][2]any) []storedOp {
	ops := []storedOp{}
	for id := 1; id <= size; id++ {
		ops = append(ops, storedOp{table, kind, map[string]any{"id": id}, columns})
	}
	return ops
}

// insertAndDeleteWithLockedRow inserts the rows 1 to size in one batch and
// deletes them in another, while row 2 is locked at the start of each.
func insertAndDeleteWithLockedRow(t *testing.T, table string, size int) {
	t.Helper()
	createStored(t, table, "id INT NOT NULL PRIMARY KEY, v INT NOT NULL")
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()
	name := testdbs.DB004 + "." + table

	whileLocked(t, mysql, fmt.Sprintf("INSERT INTO %s VALUES (2, 0)", name), func() {
		mustStore(t, batchOf(table, config.PK_INSERT_OPERATION, size, [][2]any{{"v", 7}})...)
	})
	if n := countRows(t, mysql, name); n != size {
		t.Fatalf("%d rows after the inserts, want %d", n, size)
	}
	whileLocked(t, mysql, fmt.Sprintf("UPDATE %s SET v = 8 WHERE id = 2", name), func() {
		for i, code := range sendStoredOps(t, config.BATCH_DELETE_HTTP_VERB, testutils.NewBatchDeleteURL(),
			batchOf(table, config.PK_DELETE_OPERATION, size, nil)...) {
			if code != http.StatusOK {
				t.Errorf("the delete of row %d is answered with %d", i+1, code)
			}
		}
	})
	if n := countRows(t, mysql, name); n != 0 {
		t.Errorf("%d rows after the deletes, want 0", n)
	}
}

// RONDB-1205: when one row of a batch times out on a lock, only that row runs
// again. A row that has committed is not deleted or inserted a second time.
func TestBatchRunsOnlyRolledBackRowsAgain(t *testing.T) {
	insertAndDeleteWithLockedRow(t, "locked_row", 3)
}

// The same in a batch of several rounds (MaxOperationsPerNdbExecute, 256):
// the locked row runs again together with the next rows. The batch has more
// rows than an Ndb object can have open transactions, 1024.
func TestLargeBatchRunsOnlyRolledBackRowsAgain(t *testing.T) {
	insertAndDeleteWithLockedRow(t, "locked_row_large", 1500)
}
