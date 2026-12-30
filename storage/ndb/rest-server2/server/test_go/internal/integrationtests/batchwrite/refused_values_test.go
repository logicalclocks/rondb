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

// The REST server refuses a value that it cannot store as it is written
// (RONDB-1215): a date or time with an offset from UTC or followed by other text,
// and a value of an ENUM or SET column, whose member names NDB does not know.
func TestBatchWriteRefusedValues(t *testing.T) {
	const table = "refused_values"
	const refused = ""
	const utc = "2026-01-02 10:20:30.123456"
	createStored(t, table, "id INT NOT NULL PRIMARY KEY, at DATETIME(6), ts TIMESTAMP(6) NULL, "+
		"day DATE, e ENUM('a', 'b'), s SET('a', 'b'), c CHAR(1)")
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()
	stored := func(column string) (value string) {
		t.Helper()
		if column == "ts" {
			column = "CONVERT_TZ(ts, @@session.time_zone, '+00:00')"
		}
		if err := mysql.QueryRow(fmt.Sprintf("SELECT IFNULL(CAST(%s AS CHAR), 'NULL') FROM %s.%s WHERE id = 1",
			column, testdbs.DB004, table)).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}

	for _, c := range []struct {
		column string
		value  string
		want   string
	}{
		{"at", utc, utc},
		{"at", "2026-01-02T10:20:30.123456Z", utc},
		{"at", "2026-01-02T10:20:30.123456+00:00", utc},
		{"at", "2026-01-02T10:20:30.123456+05:30", refused},
		{"at", "2026-01-02 10:20:30.123456 +0530", refused},
		{"at", "2026-01-02 10:20:30 CET", refused},
		{"ts", utc, utc},
		{"ts", "2026-01-02T10:20:30.123456Z", utc},
		{"ts", "2026-01-02T10:20:30.123456+00:00", utc},
		{"ts", "2026-01-02T10:20:30.123456-08:00", refused},
		{"ts", "2026-01-02 10:20:30 +05:30", refused},
		{"day", "2026-01-02", "2026-01-02"},
		{"day", "2026-01-02 x", refused},
		{"day", "2026-01-02T00:00:00+05:30", refused},
		{"e", "a", refused},
		{"s", "a", refused},
		{"s", "a,b", refused},
		{"c", "a", "a"},
	} {
		if err := testutils.RunQueriesOnDataCluster(fmt.Sprintf(
			"REPLACE INTO %s.%s VALUES (1, NULL, NULL, NULL, 'b', 'b', 'b');", testdbs.DB004, table)); err != nil {
			t.Fatal(err)
		}
		before := stored(c.column)
		write := func(id int, column, value string) storedOp {
			return storedOp{table, config.PK_WRITE_OPERATION, map[string]any{"id": id}, [][2]any{{column, value}}}
		}
		// The other write of the batch is stored in either case.
		codes := sendStoredOps(t, config.PK_HTTP_VERB, testutils.NewBatchWriteURL(),
			write(1, c.column, c.value), write(2, "c", "x"))
		wantCode, want := int32(http.StatusOK), c.want
		if c.want == refused {
			wantCode, want = http.StatusBadRequest, before
		}
		if got := stored(c.column); codes[0] != wantCode || codes[1] != http.StatusOK || got != want {
			t.Errorf("%s = %v is answered with %d and the row holds %s, want %d and %s (the other write: %d)",
				c.column, c.value, codes[0], got, wantCode, want, codes[1])
		}
	}
}

// The same values as a key and in the filter of a scan.
func TestReadRefusedValues(t *testing.T) {
	const table = "refused_keys"
	createStored(t, table, "at DATETIME(6) NOT NULL, n INT, PRIMARY KEY (at)")
	createStored(t, table+"_enum", "e ENUM('a', 'b') NOT NULL PRIMARY KEY, n INT")
	if err := testutils.RunQueriesOnDataCluster(fmt.Sprintf(
		"INSERT INTO %[1]s.%[2]s VALUES ('2026-01-02 10:20:30', 1); INSERT INTO %[1]s.%[2]s_enum VALUES ('a', 1);",
		testdbs.DB004, table)); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		table, column, value string
		want                 int
	}{
		{table, "at", "2026-01-02 10:20:30", http.StatusOK},
		{table, "at", "2026-01-02T10:20:30Z", http.StatusOK},
		{table, "at", "2026-01-02T10:20:30+05:30", http.StatusBadRequest},
		{table, "at", "2026-01-02 10:20:30 +0530", http.StatusBadRequest},
		{table + "_enum", "e", "a", http.StatusBadRequest},
	} {
		value, _ := json.Marshal(c.value)
		testclient.SendHttpRequest(t, config.PK_HTTP_VERB, testutils.NewPKReadURL(testdbs.DB004, c.table), fmt.Sprintf(
			`{"filters":[{"column":%q,"value":%s}],"readColumns":[{"column":"n"}]}`, c.column, value), "", c.want)
		_, resp := testclient.SendHttpRequest(t, config.PK_HTTP_VERB, testutils.NewScanURL(testdbs.DB004, c.table), fmt.Sprintf(
			`{"limit":10,"readColumns":[{"column":"n"}],"filters":{"op":"CMP","column":%q,"cond":"EQ","value":%s}}`,
			c.column, value), "", c.want)
		if c.want == http.StatusOK {
			var reply struct {
				Data []map[string]any `json:"data"`
			}
			if err := json.Unmarshal(resp, &reply); err != nil || len(reply.Data) != 1 {
				t.Errorf("a scan for %s = %s returns %.300s (%v), want one row", c.column, value, resp, err)
			}
		}
	}
}
