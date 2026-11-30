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

// A closed-loop load of /batch_feature_store, run by the MTR test
// rdrs2-golang.feature_store_batch_load (the PGO training run of a release
// runs it to profile the hot paths of feature serving). Skipped unless
// FS_LOAD=1.
//
// Feature view fsdb002.sample_complex_type_512 (a 512-element Avro array
// feature), its 1024 fixture rows copied to 10240 keys. One run per
// "<batch>:<clients>" of FS_LOAD_RUNS (default "1:16,128:8,512:4"), each
// FS_LOAD_SECONDS long (default 15) after a 2 s warmup. Fails on any
// request error or row that is not COMPLETE; throughput and latency are
// only logged.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/testutils"
)

const (
	loadFS     = "fsdb002"
	loadFV     = "sample_complex_type_512"
	loadTable  = loadFS + "." + loadFV + "_1"
	loadCopies = 10 // 1024 fixture rows -> 10240 keys
)

func TestBatchFeatureStoreLoad(t *testing.T) {
	if os.Getenv("FS_LOAD") == "" {
		t.Skip("FS_LOAD not set")
	}
	seconds := 15
	if s := os.Getenv("FS_LOAD_SECONDS"); s != "" {
		var err error
		if seconds, err = strconv.Atoi(s); err != nil {
			t.Fatalf("FS_LOAD_SECONDS=%q: %v", s, err)
		}
	}
	runs := os.Getenv("FS_LOAD_RUNS")
	if runs == "" {
		runs = "1:16,128:8,512:4"
	}

	keys := loadKeys(t)
	for _, run := range strings.Split(runs, ",") {
		var batch, clients int
		if _, err := fmt.Sscanf(run, "%d:%d", &batch, &clients); err != nil ||
			batch < 1 || batch > len(keys) || clients < 1 {
			t.Fatalf("FS_LOAD_RUNS: bad run %q", run)
		}
		runLoad(t, keys, batch, clients, time.Duration(seconds)*time.Second)
	}
}

// loadKeys copies the fixture rows of the feature view's table to
// "<id>_<k>" keys (once; later runs reuse them) and returns all keys.
func loadKeys(t *testing.T) []string {
	db, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var base int
	if err := db.QueryRow("SELECT COUNT(*) FROM " + loadTable +
		" WHERE id NOT LIKE '%\\_%'").Scan(&base); err != nil {
		t.Fatal(err)
	}
	if base != 1024 {
		t.Fatalf("expected 1024 fixture rows in %s, found %d", loadTable, base)
	}
	for k := 1; k < loadCopies; k++ {
		var have int
		if err := db.QueryRow("SELECT COUNT(*) FROM "+loadTable+" WHERE id LIKE ?",
			fmt.Sprintf("%%\\_%d", k)).Scan(&have); err != nil {
			t.Fatal(err)
		}
		if have == base {
			continue
		}
		if _, err := db.Exec(fmt.Sprintf(
			"INSERT INTO %s SELECT CONCAT(id,'_%d'), embedding FROM %s WHERE id NOT LIKE '%%\\_%%'",
			loadTable, k, loadTable)); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query("SELECT id FROM " + loadTable)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, id)
	}
	if len(keys) != base*loadCopies {
		t.Fatalf("expected %d keys in %s, found %d", base*loadCopies, loadTable, len(keys))
	}
	return keys
}

// runLoad sends requests of `batch` random distinct keys from `clients`
// connections, each sending its next request when the last one returned.
func runLoad(t *testing.T, keys []string, batch, clients int, duration time.Duration) {
	rng := rand.New(rand.NewSource(42))
	bodies := make([][]byte, max(64, min(2048, 200000/batch)))
	for i := range bodies {
		values := make([][]interface{}, batch)
		for j, k := range rng.Perm(len(keys))[:batch] {
			kj, _ := json.Marshal(keys[k])
			values[j] = []interface{}{kj}
		}
		body, err := json.Marshal(CreateBatchFeatureStoreRequest(loadFS, loadFV, 1,
			[]string{"id"}, values, nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		bodies[i] = body
	}

	tlsConfig, err := testutils.GetClientTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig:     tlsConfig,
			MaxIdleConns:        clients * 2,
			MaxIdleConnsPerHost: clients * 2,
		},
		Timeout: 60 * time.Second,
	}
	url := testutils.NewBatchFeatureStoreURL()
	useKey := config.GetAll().Security.APIKey.UseHopsworksAPIKeys

	var measuring, stop atomic.Bool
	var errs atomic.Int64
	var firstErr atomic.Value
	lat := make([][]time.Duration, clients)
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			buf := bytes.NewBuffer(make([]byte, 0, 64*1024))
			for i := c * 7919; !stop.Load(); i++ {
				req, _ := http.NewRequest(http.MethodPost, url,
					bytes.NewReader(bodies[i%len(bodies)]))
				req.Header.Set("Content-Type", "application/json")
				if useKey {
					req.Header.Set(config.API_KEY_NAME, testutils.HOPSWORKS_TEST_API_KEY)
				}
				start := time.Now()
				resp, err := client.Do(req)
				if err == nil {
					buf.Reset()
					_, err = buf.ReadFrom(resp.Body)
					resp.Body.Close()
					if err == nil && resp.StatusCode != http.StatusOK {
						err = fmt.Errorf("HTTP %d: %.300s", resp.StatusCode, buf.Bytes())
					}
				}
				// Every row must be COMPLETE; checking every 50th response
				// keeps the client from being the bottleneck.
				if err == nil && i%50 == 0 &&
					(bytes.Contains(buf.Bytes(), []byte(`"MISSING"`)) ||
						bytes.Contains(buf.Bytes(), []byte(`"ERROR"`))) {
					err = fmt.Errorf("row not COMPLETE: %.300s", buf.Bytes())
				}
				if err != nil {
					errs.Add(1)
					firstErr.CompareAndSwap(nil, err.Error())
					continue
				}
				if measuring.Load() {
					lat[c] = append(lat[c], time.Since(start))
				}
			}
		}(c)
	}
	time.Sleep(2 * time.Second)
	measuring.Store(true)
	start := time.Now()
	time.Sleep(duration)
	measuring.Store(false)
	elapsed := time.Since(start)
	stop.Store(true)
	wg.Wait()

	if n := errs.Load(); n > 0 {
		t.Fatalf("batch %d, %d clients: %d errors; first: %v", batch, clients, n, firstErr.Load())
	}
	var all []time.Duration
	for c := range lat {
		all = append(all, lat[c]...)
	}
	if len(all) == 0 {
		t.Fatalf("batch %d, %d clients: no request completed", batch, clients)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	pct := func(p float64) time.Duration { return all[min(len(all)-1, int(float64(len(all))*p))] }
	t.Logf("batch %d, %d clients: %.0f rows/s, p50 %v, p99 %v",
		batch, clients, float64(len(all)*batch)/elapsed.Seconds(), pct(0.50), pct(0.99))
}
