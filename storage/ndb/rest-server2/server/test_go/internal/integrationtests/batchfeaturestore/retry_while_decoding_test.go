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

// A batch feature read retried while the entries it read are still being
// decoded must answer exactly as one that was not retried.
//
// The MTR test rdrs2-golang.feature_store_batch_retry runs this against a
// server started with the fault injection
// RDRS_TEST_FAIL_BATCH_WHILE_DECODING (batch_progress.hpp): the first
// attempt of each batch read fails with a transient error as soon as entries
// it handed to the decode helpers are still decoding, and the read is
// retried. Single-entry requests decode on the request thread, so the
// injection never fails them: they are the reference. Without it the test
// passes too, but retries nothing.

import (
	"encoding/json"
	"math/rand"
	"testing"

	"hopsworks.ai/rdrs2/internal/testutils"
)

func TestBatchFeatureStoreRetryWhileDecoding(t *testing.T) {
	db, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// The fixture rows (batch_load_test.go adds copies with a "_k" suffix).
	rows, err := db.Query("SELECT id FROM " + loadTable +
		" WHERE id NOT LIKE '%\\_%' ORDER BY id")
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
	if len(keys) != 1024 {
		t.Fatalf("expected 1024 fixture rows in %s, found %d", loadTable, len(keys))
	}

	entry := func(key string) []interface{} {
		kj, _ := json.Marshal(key)
		return []interface{}{kj}
	}
	request := func(batch []string) ([]string, []string) {
		values := make([][]interface{}, len(batch))
		for i, k := range batch {
			values[i] = entry(k)
		}
		resp := GetFeatureStoreResponse(t, CreateBatchFeatureStoreRequest(
			loadFS, loadFV, 1, []string{"id"}, values, nil, nil))
		if len(resp.Features) != len(batch) || len(resp.Status) != len(batch) {
			t.Fatalf("%d entries: %d feature rows, %d statuses", len(batch),
				len(resp.Features), len(resp.Status))
		}
		features := make([]string, len(batch))
		statuses := make([]string, len(batch))
		for i := range batch {
			f, _ := json.Marshal(resp.Features[i])
			features[i] = string(f)
			statuses[i] = string(resp.Status[i])
		}
		return features, statuses
	}

	want := make(map[string]string, len(keys))
	for _, k := range keys {
		features, statuses := request([]string{k})
		if statuses[0] != "COMPLETE" {
			t.Fatalf("key %s: status %s", k, statuses[0])
		}
		want[k] = features[0]
	}

	// Both halves in key order, then shuffled batches.
	batches := [][]string{keys[:512], keys[512:]}
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 4; i++ {
		batch := make([]string, 512)
		for j, p := range rng.Perm(len(keys))[:512] {
			batch[j] = keys[p]
		}
		batches = append(batches, batch)
	}
	for b, batch := range batches {
		features, statuses := request(batch)
		for i, k := range batch {
			if statuses[i] != "COMPLETE" {
				t.Fatalf("batch %d, entry %d (key %s): status %s", b, i, k, statuses[i])
			}
			if features[i] != want[k] {
				t.Fatalf("batch %d, entry %d (key %s):\n got %.300s\nwant %.300s",
					b, i, k, features[i], want[k])
			}
		}
	}
}
