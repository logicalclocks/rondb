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
	"encoding/base64"
	"fmt"
	"math/rand"
	"testing"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

// The MySQL server reads back the bytes of every BLOB that was sent, for
// values stored in the row, in one part and in many parts.
func TestBatchWriteBlobStoredBytes(t *testing.T) {
	const table = "stored_blob"
	createStored(t, table, "id INT NOT NULL PRIMARY KEY, a LONGBLOB, b LONGBLOB")
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()

	random := rand.New(rand.NewSource(1))
	value := func(size int) []byte {
		v := make([]byte, size)
		random.Read(v)
		return v
	}
	op := func(kind string, id int, a, b []byte) storedOp {
		return storedOp{table, kind, map[string]any{"id": id}, [][2]any{
			{"a", base64.StdEncoding.EncodeToString(a)}, {"b", base64.StdEncoding.EncodeToString(b)}}}
	}
	check := func(what string, id int, a, b []byte) {
		t.Helper()
		var gotA, gotB []byte
		if err := mysql.QueryRow(fmt.Sprintf("SELECT a, b FROM %s.%s WHERE id = %d", testdbs.DB004, table, id)).
			Scan(&gotA, &gotB); err != nil {
			t.Fatalf("%s: row %d: %v", what, id, err)
		}
		if string(gotA) != string(a) || string(gotB) != string(b) {
			t.Errorf("%s: row %d does not hold the values that were sent (%d and %d bytes)", what, id, len(a), len(b))
		}
	}

	id := 0
	for _, size := range []int{0, 1, 100, 256, 257, 5000, 60000, 300000} {
		for _, kind := range []string{config.PK_INSERT_OPERATION, config.PK_UPDATE_OPERATION, config.PK_WRITE_OPERATION} {
			id++
			if kind == config.PK_UPDATE_OPERATION {
				mustStore(t, op(config.PK_INSERT_OPERATION, id, value(size), value(size)))
			}
			a, b := value(size), value(size/2)
			mustStore(t, op(kind, id, a, b))
			check(fmt.Sprintf("%s of %d bytes", kind, size), id, a, b)
		}
	}

	var ops []storedOp
	var values [][2][]byte
	for i := 0; i < 50; i++ {
		v := [2][]byte{value(100 * i), value(3000)}
		values = append(values, v)
		ops = append(ops, op(config.PK_WRITE_OPERATION, 1000+i, v[0], v[1]))
	}
	mustStore(t, ops...)
	for i, v := range values {
		check("batch", 1000+i, v[0], v[1])
	}
}
