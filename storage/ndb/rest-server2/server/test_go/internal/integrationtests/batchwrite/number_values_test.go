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

// A FLOAT and a DOUBLE column take finite numbers. (RONDB-1214)
//
// The columns have ordered indexes, in which the data nodes compare the new
// value of a row with the one it replaces.
func TestBatchWriteFiniteNumbers(t *testing.T) {
	const table = "finite_numbers"
	createStored(t, table, "id INT NOT NULL PRIMARY KEY, f FLOAT, d DOUBLE, INDEX (f), INDEX (d)")
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()

	write := func(column string, value any) int32 {
		return sendStoredOps(t, config.PK_HTTP_VERB, testutils.NewBatchWriteURL(), storedOp{table,
			config.PK_WRITE_OPERATION, map[string]any{"id": 1}, [][2]any{{column, value}}})[0]
	}
	stored := func(column string) (value float64) {
		t.Helper()
		if err := mysql.QueryRow(fmt.Sprintf("SELECT %s FROM %s.%s WHERE id = 1",
			column, testdbs.DB004, table)).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	for _, column := range []string{"f", "d"} {
		for value, want := range map[any]float64{"-2.5e10": -2.5e10, 0.25: 0.25, "1.5": 1.5} {
			if code := write(column, value); code != http.StatusOK || stored(column) != want {
				t.Errorf("%s = %v is answered with %d and stored as %v", column, value, code, stored(column))
			}
		}
		before := stored(column)
		for _, value := range []string{"nan", "NaN", "-nan", "inf", "-inf", "Infinity", "1e999"} {
			if code := write(column, value); code != http.StatusBadRequest || stored(column) != before {
				t.Errorf("%s = %q is answered with %d, want %d; the row holds %v, want %v",
					column, value, code, http.StatusBadRequest, stored(column), before)
			}
		}
	}
}
