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
	"time"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

func singleTransaction(value any) map[string]any {
	return map[string]any{"useSingleTransaction": value}
}

func checkCodes(t *testing.T, codes []int32) {
	t.Helper()
	for i, code := range codes {
		if code != http.StatusOK {
			t.Errorf("operation %d is answered with %d", i, code)
		}
	}
}

// In one transaction the operations on a row take effect in the order of the
// request, also over several rounds (MaxOperationsPerNdbExecute, 256).
func TestSingleTransactionKeepsOrder(t *testing.T) {
	const table, size = "ordered", 400
	createStored(t, table, "id INT NOT NULL PRIMARY KEY, v INT NOT NULL")
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()
	// Every update depends on the insert, and the last one decides the value.
	ops := []storedOp{}
	for i := 0; i < size; i++ {
		kind := config.PK_UPDATE_OPERATION
		if i == 0 {
			kind = config.PK_INSERT_OPERATION
		}
		ops = append(ops, storedOp{table, kind, map[string]any{"id": 1}, [][2]any{{"v", i}}})
	}
	checkCodes(t, sendBatch(t, config.PK_HTTP_VERB, testutils.NewBatchWriteURL(),
		batchBody(t, singleTransaction(true), ops...), size))
	var v int
	if err := mysql.QueryRow(fmt.Sprintf("SELECT v FROM %s.%s WHERE id = 1", testdbs.DB004, table)).
		Scan(&v); err != nil {
		t.Fatal(err)
	}
	if v != size-1 {
		t.Errorf("the row has the value of operation %d, want %d", v, size-1)
	}
}

// While one row of a batch waits for a lock, the others are committed already
// when the operations are independent, and not when they share a transaction.
func TestSingleTransactionCommitsTogether(t *testing.T) {
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()
	for _, test := range []struct {
		value   bool
		visible int
	}{{false, 2}, {true, 0}} {
		t.Run(fmt.Sprint(test.value), func(t *testing.T) {
			const table = "together"
			createStored(t, table, "id INT NOT NULL PRIMARY KEY, v INT NOT NULL")
			name := testdbs.DB004 + "." + table
			whileLocked(t, mysql, fmt.Sprintf("INSERT INTO %s VALUES (2, 0)", name), func() {
				visible := make(chan int, 1)
				go func() {
					time.Sleep(time.Second)
					n := -1
					_ = mysql.QueryRow("SELECT COUNT(*) FROM " + name + " WHERE v = 7").Scan(&n)
					visible <- n
				}()
				ops := batchOf(table, config.PK_INSERT_OPERATION, 3, [][2]any{{"v", 7}})
				checkCodes(t, sendBatch(t, config.PK_HTTP_VERB, testutils.NewBatchWriteURL(),
					batchBody(t, singleTransaction(test.value), ops...), len(ops)))
				if n := <-visible; n != test.visible {
					t.Errorf("%d rows are visible while one is locked, want %d", n, test.visible)
				}
			})
			if n := countRows(t, mysql, name); n != 3 {
				t.Errorf("%d rows after the batch, want 3", n)
			}
		})
	}
}

// An insert of a row that exists fails the request. It rolls back the rest of
// the batch in one transaction, also the rounds before it, and nothing else when
// the operations are independent. A TEXT column always means one transaction.
func TestSingleTransactionFailsTogether(t *testing.T) {
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()
	const size = 400
	for _, test := range []struct {
		columnType string
		value      any
		single     bool
		rows       int
	}{{"INT", 7, true, 1}, {"INT", 7, false, size}, {"TEXT", "seven", false, 1}} {
		t.Run(fmt.Sprint(test.columnType, "_", test.single), func(t *testing.T) {
			const table = "fails_together"
			createStored(t, table, "id INT NOT NULL PRIMARY KEY, v "+test.columnType)
			name := testdbs.DB004 + "." + table
			if _, err := mysql.Exec(fmt.Sprintf("INSERT INTO %s VALUES (%d, 0)", name, size)); err != nil {
				t.Fatal(err)
			}
			ops := batchOf(table, config.PK_INSERT_OPERATION, size, [][2]any{{"v", test.value}})
			testclient.SendHttpRequest(t, config.PK_HTTP_VERB, testutils.NewBatchWriteURL(),
				batchBody(t, singleTransaction(test.single), ops...), "code: 630", http.StatusConflict)
			if n := countRows(t, mysql, name); n != test.rows {
				t.Errorf("%d rows after the batch, want %d", n, test.rows)
			}
		})
	}
}

// An update that finds no row does not roll back the rest of the transaction.
func TestSingleTransactionWithoutRow(t *testing.T) {
	const table = "without_row"
	createStored(t, table, "id INT NOT NULL PRIMARY KEY, v INT NOT NULL")
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()
	ops := batchOf(table, config.PK_WRITE_OPERATION, 3, [][2]any{{"v", 7}})
	ops[1].op = config.PK_UPDATE_OPERATION
	codes := sendBatch(t, config.PK_HTTP_VERB, testutils.NewBatchWriteURL(),
		batchBody(t, singleTransaction(true), ops...), len(ops))
	if codes[0] != http.StatusOK || codes[1] != http.StatusNotFound || codes[2] != http.StatusOK {
		t.Errorf("the operations are answered with %v, want 200, 404 and 200", codes)
	}
	if n := countRows(t, mysql, testdbs.DB004+"."+table); n != 2 {
		t.Errorf("%d rows after the batch, want 2", n)
	}
}

// All three batch endpoints take the field, and only as a boolean.
func TestSingleTransactionField(t *testing.T) {
	const table = "single_field"
	createStored(t, table, "id INT NOT NULL PRIMARY KEY, v INT NOT NULL")
	for _, batch := range []struct {
		kind, verb, url string
		columns         [][2]any
	}{
		{config.PK_WRITE_OPERATION, config.PK_HTTP_VERB, testutils.NewBatchWriteURL(), [][2]any{{"v", 7}}},
		{config.PK_DB_OPERATION, config.BATCH_HTTP_VERB, testutils.NewBatchReadURL(), nil},
		{config.PK_DELETE_OPERATION, config.BATCH_DELETE_HTTP_VERB, testutils.NewBatchDeleteURL(), nil},
	} {
		ops := batchOf(table, batch.kind, 3, batch.columns)
		for _, value := range []any{"true", 1} {
			testclient.SendHttpRequest(t, batch.verb, batch.url,
				batchBody(t, singleTransaction(value), ops...), "", http.StatusBadRequest)
		}
		checkCodes(t, sendBatch(t, batch.verb, batch.url,
			batchBody(t, singleTransaction(true), ops...), len(ops)))
	}
}
