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

package batchfeaturestore

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
)

// RONDB-1165: the read window's byte cap (Internal.MaxBytesPerNdbExecute,
// 1 MiB) charges a read the declared size of its columns until rows of
// its feature group have been read, then their learned size. The
// feature view sample_complex_type_512 reads one varbinary(20000) feature
// holding 2.5-3.3 KB: declared, 52 reads fit in 1 MiB; learned (at most
// 4.2 KB each), all 200 of a batch of 200.
//
// The learned size is kept in the feature group's metadata, across
// requests: after one batch feature request, the next one is never held
// back. A plain batch pk-read of the same rows has no feature group, so
// each batch starts from the declared size and is held back.

const readWindowEntries = 200

func byteCapHolds(t *testing.T) int64 {
	return testutils.ScrapeMetrics(t).Get(t, "rdrs_read_window_byte_cap_total", nil)
}

func TestReadWindowLearnsFeatureGroupRowSize(t *testing.T) {
	db, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(fmt.Sprintf("SELECT id FROM %s WHERE id NOT LIKE"+
		" '%%\\_%%' ORDER BY id LIMIT %d", loadTable, readWindowEntries))
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, id)
	}
	rows.Close()
	if len(keys) != readWindowEntries {
		t.Fatalf("expected %d fixture rows in %s, found %d", readWindowEntries,
			loadTable, len(keys))
	}

	featureRead := func() {
		values := make([][]interface{}, len(keys))
		for i, k := range keys {
			kj, _ := json.Marshal(k)
			values[i] = []interface{}{kj}
		}
		resp := GetFeatureStoreResponse(t, CreateBatchFeatureStoreRequest(
			loadFS, loadFV, 1, []string{"id"}, values, nil, nil))
		for i, s := range resp.Status {
			if s != "COMPLETE" {
				t.Fatalf("entry %d: status %s", i, s)
			}
		}
	}
	pkRead := func() {
		table := strings.TrimPrefix(loadTable, loadFS+".")
		url := loadFS + "/" + table + "/" + config.PK_DB_OPERATION
		ops := make([]string, len(keys))
		for i, k := range keys {
			ops[i] = fmt.Sprintf(`{"method":"POST","relative-url":%q,`+
				`"body":{"filters":[{"column":"id","value":%q}],`+
				`"readColumns":[{"column":"embedding"}]}}`, url, k)
		}
		testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB,
			testutils.NewBatchReadURL(),
			`{"operations":[`+strings.Join(ops, ",")+`]}`, "", http.StatusOK)
	}

	// Learn the feature group's row size (if no earlier test did).
	featureRead()

	before := byteCapHolds(t)
	featureRead()
	learned := byteCapHolds(t) - before
	t.Logf("feature read after learning: held back %d times", learned)
	if learned != 0 {
		t.Fatalf("a batch feature read of %d entries was held back %d times"+
			" by the byte cap although its feature group's row size was"+
			" learned", readWindowEntries, learned)
	}

	before = byteCapHolds(t)
	pkRead()
	declared := byteCapHolds(t) - before
	t.Logf("pk-read of the same rows: held back %d times", declared)
	if declared < 1 {
		t.Fatalf("a batch pk-read of %d rows declared 20 KB each was never"+
			" held back by the byte cap", readWindowEntries)
	}
}
