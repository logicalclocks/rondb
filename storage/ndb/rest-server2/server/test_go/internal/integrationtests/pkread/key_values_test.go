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

package pkread

import (
	"fmt"
	"net/http"
	"testing"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

func createKeyTable(t *testing.T, table, columns string, rows string) {
	t.Helper()
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()
	name := testdbs.DB004 + "." + table
	for _, statement := range []string{
		"DROP TABLE IF EXISTS " + name,
		fmt.Sprintf("CREATE TABLE %s (%s) ENGINE=NDB", name, columns),
		fmt.Sprintf("INSERT INTO %s VALUES %s", name, rows),
	} {
		if _, err := mysql.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	t.Cleanup(func() {
		mysql, err := testutils.CreateMySQLConnectionDataCluster()
		if err != nil {
			t.Error(err)
			return
		}
		defer mysql.Close()
		if _, err := mysql.Exec("DROP TABLE " + name); err != nil {
			t.Error(err)
		}
	})
}

// A YEAR takes one byte: a key that holds one is found whatever the order of
// its columns in the request.
func TestPKReadYearInKey(t *testing.T) {
	const table = "key_year"
	createKeyTable(t, table, "y YEAR NOT NULL, a TINYINT UNSIGNED NOT NULL, "+
		"b TINYINT UNSIGNED NOT NULL, c TINYINT UNSIGNED NOT NULL, v INT, PRIMARY KEY (y, a, b, c)",
		"(2026, 201, 202, 203, 1), (2155, 1, 2, 3, 2), (1901, 4, 5, 6, 3)")
	client := testutils.SetupHttpClient(t)
	for _, key := range [][4]int{{2026, 201, 202, 203}, {2155, 1, 2, 3}, {1901, 4, 5, 6}} {
		y := fmt.Sprintf(`{"column": "y", "value": %d}`, key[0])
		abc := fmt.Sprintf(`{"column": "a", "value": %d}, {"column": "b", "value": %d}, {"column": "c", "value": %d}`,
			key[1], key[2], key[3])
		for _, filters := range []string{y + ", " + abc, abc + ", " + y} {
			testclient.SendHttpRequestWithClient(t, client, config.PK_HTTP_VERB,
				testutils.NewPKReadURL(testdbs.DB004, table), `{"filters": [`+filters+`]}`, "", http.StatusOK)
		}
	}
}

// A TIME out of range is refused. Changed to the nearest limit, it would be
// the key of the row at the limit.
func TestPKReadTimeOutOfRange(t *testing.T) {
	const table = "key_time"
	createKeyTable(t, table, "k TIME NOT NULL PRIMARY KEY, v INT", "('838:59:59', 1), ('-838:59:59', 2)")
	client := testutils.SetupHttpClient(t)
	for key, code := range map[string]int{
		"838:59:59": http.StatusOK, "-838:59:59": http.StatusOK,
		"839:00:00": http.StatusBadRequest, "-839:00:00": http.StatusBadRequest, "2000:00:00": http.StatusBadRequest,
	} {
		testclient.SendHttpRequestWithClient(t, client, config.PK_HTTP_VERB,
			testutils.NewPKReadURL(testdbs.DB004, table),
			fmt.Sprintf(`{"filters": [{"column": "k", "value": "%s"}]}`, key), "", code)
	}
}
