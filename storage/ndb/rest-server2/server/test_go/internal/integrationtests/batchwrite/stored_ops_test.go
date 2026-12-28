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
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

type storedOp struct {
	table   string
	op      string
	key     map[string]any
	columns [][2]any // in the order they are sent
}

// storedOpsBody returns the body of the request for the operations as one batch.
func storedOpsBody(t *testing.T, ops ...storedOp) string {
	t.Helper()
	return batchBody(t, map[string]any{}, ops...)
}

// batchBody is storedOpsBody with other fields next to the operations.
func batchBody(t *testing.T, fields map[string]any, ops ...storedOp) string {
	t.Helper()
	operations := []map[string]any{}
	for _, op := range ops {
		filters := []map[string]any{}
		for column, value := range op.key {
			filters = append(filters, map[string]any{"column": column, "value": value})
		}
		body := map[string]any{"filters": filters}
		if op.columns != nil {
			columns := []map[string]any{}
			for _, c := range op.columns {
				columns = append(columns, map[string]any{"column": c[0], "value": c[1]})
			}
			body["writeColumns"] = columns
		}
		operations = append(operations, map[string]any{
			"method":       config.PK_HTTP_VERB,
			"relative-url": testdbs.DB004 + "/" + op.table + "/" + op.op,
			"body":         body,
		})
	}
	fields["operations"] = operations
	request, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	return string(request)
}

// sendStoredOps sends the operations as one batch and returns the code of
// each operation.
func sendStoredOps(t *testing.T, verb, url string, ops ...storedOp) []int32 {
	t.Helper()
	return sendBatch(t, verb, url, storedOpsBody(t, ops...), len(ops))
}

// sendBatch sends a batch of size operations and returns the code of each.
func sendBatch(t *testing.T, verb, url, body string, size int) []int32 {
	t.Helper()
	_, resp := testclient.SendHttpRequest(t, verb, url, body, "",
		http.StatusOK, http.StatusBadRequest)
	var reply struct {
		Result []struct {
			Code int32 `json:"code"`
		} `json:"result"`
	}
	if err := json.Unmarshal(resp, &reply); err != nil || len(reply.Result) != size {
		t.Fatalf("a batch of %d operations is answered with %.300s (%v)", size, resp, err)
	}
	codes := []int32{}
	for _, r := range reply.Result {
		codes = append(codes, r.Code)
	}
	return codes
}

func mustStore(t *testing.T, ops ...storedOp) {
	t.Helper()
	for i, code := range sendStoredOps(t, config.PK_HTTP_VERB, testutils.NewBatchWriteURL(), ops...) {
		if code != http.StatusOK {
			t.Fatalf("operation %d (%s) is answered with %d", i, ops[i].op, code)
		}
	}
}

func createStored(t *testing.T, table, columns string) {
	t.Helper()
	name := testdbs.DB004 + "." + table
	if err := testutils.RunQueriesOnDataCluster(fmt.Sprintf(
		"DROP TABLE IF EXISTS %[1]s; CREATE TABLE %[1]s (%[2]s) ENGINE=ndbcluster;", name, columns)); err != nil {
		t.Fatalf("create %s: %v", table, err)
	}
	t.Cleanup(func() { _ = testutils.RunQueriesOnDataCluster("DROP TABLE IF EXISTS " + name + ";") })
}
