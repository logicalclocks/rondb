/*
 * This file is part of the RonDB REST API Server
 * Copyright (c) 2026 Hopsworks AB
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, version 3.
 *
 * This program is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

package batchpkread

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/pkg/api"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

// RONDB-1165: a batch read caps the bytes of rows it has in flight to NDB
// (Internal.MaxBytesPerNdbExecute, 1 MiB by default), not only the number
// of reads (MaxOperationsPerNdbExecute, 256). A batch of 27 KB rows sends
// fewer reads at a time: each time it stops short for the bytes,
// rdrs_read_window_byte_cap_total counts one. Every row must still come
// back whole.

const (
	wideTable    = "read_window_wide"
	wideRows     = 200
	wideRowBytes = 27000
)

func wideValue(id int) byte { return byte('A' + id%26) }

// createWideTable creates wideTable with wideRows rows of wideRowBytes,
// dropped when the test ends.
func createWideTable(t *testing.T) {
	db, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	// A cleanup, not a defer: the table's cleanup below runs before it.
	t.Cleanup(func() { db.Close() })
	table := testdbs.DB004 + "." + wideTable
	exec := func(q string) {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("DROP TABLE IF EXISTS " + table)
	exec("CREATE TABLE " + table + " (id INT NOT NULL PRIMARY KEY," +
		" payload VARBINARY(28000)) ENGINE=ndbcluster")
	t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })
	exec(fmt.Sprintf("INSERT INTO %s (id, payload) WITH RECURSIVE seq(n) AS"+
		" (SELECT 0 UNION ALL SELECT n + 1 FROM seq WHERE n < %d)"+
		" SELECT n, REPEAT(CHAR(65 + n %% 26), %d) FROM seq",
		table, wideRows-1, wideRowBytes))
}

// wideReadOp is one batch operation reading the columns of row id.
func wideReadOp(id int, columns ...string) string {
	url := testdbs.DB004 + "/" + wideTable + "/" + config.PK_DB_OPERATION
	read := make([]string, len(columns))
	for i, c := range columns {
		read[i] = fmt.Sprintf(`{"column":%q}`, c)
	}
	return fmt.Sprintf(`{"method":"POST","relative-url":%q,`+
		`"body":{"filters":[{"column":"id","value":%d}],`+
		`"readColumns":[%s]}}`, url, id, strings.Join(read, ","))
}

func byteCapHolds(t *testing.T) int64 {
	return testutils.ScrapeMetrics(t).Get(t, "rdrs_read_window_byte_cap_total", nil)
}

func TestReadWindowByteCapWideRows(t *testing.T) {
	createWideTable(t)
	limits := testutils.GetLimits(t)
	if limits.MaxBytesPerNdbExecute <= 0 {
		t.Fatalf("rdrs_limits has no max_bytes_per_ndb_execute")
	}
	before := byteCapHolds(t)

	ops := make([]string, wideRows)
	for i := 0; i < wideRows; i++ {
		ops[i] = wideReadOp(i, "payload")
	}
	body := `{"operations":[` + strings.Join(ops, ",") + `]}`
	_, respBody := testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB,
		testutils.NewBatchReadURL(), body, "", http.StatusOK)

	var resp api.BatchResponseJSON
	if err := json.Unmarshal(respBody, &resp); err != nil {
		t.Fatalf("response: %v", err)
	}
	if resp.Result == nil || len(*resp.Result) != wideRows {
		t.Fatalf("expected %d results", wideRows)
	}
	for i, r := range *resp.Result {
		if r == nil || r.Code == nil || *r.Code != http.StatusOK || r.Body == nil ||
			r.Body.Data == nil {
			t.Fatalf("row %d: not read: %+v", i, r)
		}
		raw := (*r.Body.Data)["payload"]
		if raw == nil {
			t.Fatalf("row %d: no payload", i)
		}
		var encoded string
		if err := json.Unmarshal(*raw, &encoded); err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
		value, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
		if len(value) != wideRowBytes ||
			strings.Trim(string(value), string(wideValue(i))) != "" {
			t.Fatalf("row %d: %d bytes, not %d of %c", i, len(value),
				wideRowBytes, wideValue(i))
		}
	}

	holds := byteCapHolds(t) - before
	// 200 rows of 27 KB are 5.4 MB: at 1 MiB in flight the window stops
	// short for the bytes several times; with the cap ignored, never.
	t.Logf("byte cap held back reads %d times", holds)
	if holds < 1 {
		t.Fatalf("a batch of %d rows of %d bytes was never held back by the"+
			" %d-byte cap", wideRows, wideRowBytes, limits.MaxBytesPerNdbExecute)
	}
}

// The row size a batch learns from reads of some columns of a table does
// not carry over to reads of other columns: 256 reads of the INT key
// learn about 8 bytes, and the 200 reads of the 27 KB payload after them
// must still be charged their declared size, not 10 bytes each (which
// would put all 5.4 MB in flight at once).
func TestReadWindowByteCapPerColumnSet(t *testing.T) {
	createWideTable(t)
	limits := testutils.GetLimits(t)
	if limits.MaxBytesPerNdbExecute <= 0 {
		t.Fatalf("rdrs_limits has no max_bytes_per_ndb_execute")
	}
	const narrow = 256
	ops := make([]string, 0, narrow+wideRows)
	for i := 0; i < narrow; i++ {
		ops = append(ops, wideReadOp(i%wideRows, "id"))
	}
	for i := 0; i < wideRows; i++ {
		ops = append(ops, wideReadOp(i, "payload"))
	}
	before := byteCapHolds(t)
	_, respBody := testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB,
		testutils.NewBatchReadURL(), `{"operations":[`+strings.Join(ops, ",")+`]}`,
		"", http.StatusOK)
	var resp api.BatchResponseJSON
	if err := json.Unmarshal(respBody, &resp); err != nil {
		t.Fatalf("response: %v", err)
	}
	if resp.Result == nil || len(*resp.Result) != len(ops) {
		t.Fatalf("expected %d results", len(ops))
	}
	for i, r := range *resp.Result {
		if r == nil || r.Code == nil || *r.Code != http.StatusOK {
			t.Fatalf("operation %d: not read: %+v", i, r)
		}
	}
	holds := byteCapHolds(t) - before
	// Charged at least their size, the payload reads fill the cap this
	// many times over; one less for slack. Charged the INT column's size,
	// they all fit at once and are never held back.
	minHolds := int64(wideRows*wideRowBytes)/int64(limits.MaxBytesPerNdbExecute) - 1
	t.Logf("byte cap held back reads %d times (at least %d expected)", holds, minHolds)
	if holds < minHolds {
		t.Fatalf("%d reads of %d-byte rows after %d reads of an INT column"+
			" were held back by the %d-byte cap %d times, not at least %d:"+
			" they were charged the INT column's size", wideRows, wideRowBytes,
			narrow, limits.MaxBytesPerNdbExecute, holds, minHolds)
	}
}
