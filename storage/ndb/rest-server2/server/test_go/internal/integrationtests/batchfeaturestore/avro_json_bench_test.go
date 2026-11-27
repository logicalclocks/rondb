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

// Avro vs JSON-text benchmark for the 512-element array<long> feature view.
//
// Three feature views over fsdb002, same 10240 primary keys, same values:
//
//   avro    sample_complex_type_512          embedding varbinary, Avro,
//                                            feature type array<long>;
//                                            rdrs2 Avro-decodes to JSON.
//   jsonstr sample_complex_type_512_jsonstr  embedding varchar holding JSON
//                                            text, feature type string;
//                                            returned as a JSON *string*.
//   jsonraw sample_complex_type_512_jsonraw  embedding varchar holding JSON
//                                            text, feature type array<long>;
//                                            rdrs2 splices it in as raw JSON
//                                            (response identical to avro).
//
// All three tests are skipped unless their env var is set:
//
//   FSBENCH_SETUP=1  TestAvroJsonBenchSetup   build tables/metadata (idempotent)
//   FSBENCH_VERIFY=1 TestAvroJsonBenchVerify  check the 3 views agree
//   FSBENCH_FV=<fv>  TestAvroJsonBenchLoad    closed-loop load, one config
//       FSBENCH_BATCH (rows per request, default 1)
//       FSBENCH_CLIENTS (concurrent connections, default 20)
//       FSBENCH_DURATION / FSBENCH_WARMUP (seconds, default 20 / 5)
//       FSBENCH_LABEL (free text copied into the result line)
//       FSBENCH_GZIP=1 (send Accept-Encoding: gzip; Go decompresses)
//   prints one line "FSBENCH_RESULT {json}".

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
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
	"hopsworks.ai/rdrs2/pkg/api"
)

const (
	benchFS        = "fsdb002"
	benchAvroFV    = "sample_complex_type_512"
	benchJsonStrFV = "sample_complex_type_512_jsonstr"
	benchJsonRawFV = "sample_complex_type_512_jsonraw"
	benchCopies    = 10 // 1024 fixture rows -> 10240
	benchIdBase    = 9100
)

func benchTable(fv string) string { return benchFS + "." + fv + "_1" }

func envInt(t testing.TB, name string, def int) int {
	s := os.Getenv(name)
	if s == "" {
		return def
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		t.Fatalf("%s=%q: %v", name, s, err)
	}
	return v
}

func benchDB(t testing.TB) *sql.DB {
	db, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func mustExec(t testing.TB, ex interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, q string, args ...any) {
	t.Helper()
	if _, err := ex.ExecContext(context.Background(), q, args...); err != nil {
		t.Fatalf("%v\nquery: %.300s", err, q)
	}
}

func countRows(t testing.TB, db *sql.DB, table string) int {
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
		return -1
	}
	return n
}

// fetchBatch posts one batch feature-store request and returns the
// response body.
func fetchBatch(t testing.TB, client *http.Client, fv string, keys []string) []byte {
	t.Helper()
	body := buildBatchBody(t, fv, keys)
	req, _ := http.NewRequest(http.MethodPost, testutils.NewBatchFeatureStoreURL(), bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if config.GetAll().Security.APIKey.UseHopsworksAPIKeys {
		req.Header.Set(config.API_KEY_NAME, testutils.HOPSWORKS_TEST_API_KEY)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("fv %s: HTTP %d: %.500s", fv, resp.StatusCode, out)
	}
	return out
}

func buildBatchBody(t testing.TB, fv string, keys []string) []byte {
	values := make([][]interface{}, len(keys))
	for i, k := range keys {
		kj, _ := json.Marshal(k)
		values[i] = []interface{}{kj}
	}
	r := CreateBatchFeatureStoreRequest(benchFS, fv, 1, []string{"id"}, values, nil, nil)
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type rawBatchResp struct {
	Features [][]json.RawMessage `json:"features"`
	Status   []string            `json:"status"`
}

func parseBatch(t testing.TB, body []byte, n int) rawBatchResp {
	t.Helper()
	var r rawBatchResp
	if err := json.Unmarshal(body, &r); err != nil {
		t.Fatalf("bad response JSON: %v: %.300s", err, body)
	}
	if len(r.Features) != n || len(r.Status) != n {
		t.Fatalf("expected %d rows, got %d features %d status", n, len(r.Features), len(r.Status))
	}
	for i, s := range r.Status {
		if s != string(api.FEATURE_STATUS_COMPLETE) {
			t.Fatalf("row %d status %s", i, s)
		}
	}
	return r
}

// ---------------------------------------------------------------------------

func TestAvroJsonBenchSetup(t *testing.T) {
	if os.Getenv("FSBENCH_SETUP") == "" {
		t.Skip("FSBENCH_SETUP not set")
	}
	db := benchDB(t)
	defer db.Close()
	ctx := context.Background()

	// 1. Expand the Avro table 1024 -> 10240 rows: key "<id>_<k>" copies row <id>.
	avroTbl := benchTable(benchAvroFV)
	var base int
	if err := db.QueryRow("SELECT COUNT(*) FROM " + avroTbl + " WHERE id NOT LIKE '%\\_%'").Scan(&base); err != nil {
		t.Fatal(err)
	}
	if base != 1024 {
		t.Fatalf("expected 1024 fixture rows in %s, found %d", avroTbl, base)
	}
	for k := 1; k < benchCopies; k++ {
		var have int
		db.QueryRow("SELECT COUNT(*) FROM "+avroTbl+" WHERE id LIKE ?", fmt.Sprintf("%%\\_%d", k)).Scan(&have)
		if have == base {
			continue
		}
		mustExec(t, db, fmt.Sprintf(
			"INSERT INTO %s SELECT CONCAT(id,'_%d'), embedding FROM %s WHERE id NOT LIKE '%%\\_%%'",
			avroTbl, k, avroTbl))
	}
	t.Logf("%s: %d rows", avroTbl, countRows(t, db, avroTbl))

	// 2. Get the exact JSON rdrs2 produces for each base row (Avro path).
	baseKeys := []string{}
	rows, err := db.Query("SELECT id FROM " + avroTbl + " WHERE id NOT LIKE '%\\_%' ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		rows.Scan(&id)
		baseKeys = append(baseKeys, id)
	}
	rows.Close()
	client := testutils.SetupHttpClient(t)
	jsonByKey := map[string]string{}
	maxLen := 0
	for i := 0; i < len(baseKeys); i += 128 {
		keys := baseKeys[i:min(i+128, len(baseKeys))]
		r := parseBatch(t, fetchBatch(t, client, benchAvroFV, keys), len(keys))
		for j, k := range keys {
			v := string(r.Features[j][1])
			if !strings.HasPrefix(v, "[") {
				t.Fatalf("key %s: unexpected embedding %.100s", k, v)
			}
			jsonByKey[k] = v
			maxLen = max(maxLen, len(v))
		}
	}
	t.Logf("JSON text: max %d bytes", maxLen)
	colLen := 14000
	if maxLen > colLen {
		t.Fatalf("JSON text %d bytes does not fit varchar(%d)", maxLen, colLen)
	}

	// 3. JSON tables, same 10240 keys.
	for _, fv := range []string{benchJsonStrFV, benchJsonRawFV} {
		tbl := benchTable(fv)
		if countRows(t, db, tbl) == base*benchCopies {
			continue
		}
		mustExec(t, db, "DROP TABLE IF EXISTS "+tbl)
		mustExec(t, db, fmt.Sprintf(`CREATE TABLE %s (
  id varchar(100) NOT NULL,
  embedding varchar(%d) CHARACTER SET latin1 DEFAULT NULL,
  PRIMARY KEY (id)) ENGINE=ndbcluster`, tbl, colLen))
		var sb strings.Builder
		var args []any
		flush := func() {
			if len(args) == 0 {
				return
			}
			mustExec(t, db, "INSERT INTO "+tbl+" VALUES "+strings.TrimSuffix(sb.String(), ","), args...)
			sb.Reset()
			args = args[:0]
		}
		for _, k := range baseKeys {
			for c := 0; c < benchCopies; c++ {
				key := k
				if c > 0 {
					key = fmt.Sprintf("%s_%d", k, c)
				}
				sb.WriteString("(?,?),")
				args = append(args, key, jsonByKey[k])
				if len(args) >= 400 {
					flush()
				}
			}
		}
		flush()
		t.Logf("%s: %d rows", tbl, countRows(t, db, tbl))
	}

	// 4. Hopsworks metadata: clone the chain of fg 32 / fv 20 twice.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var have int
	conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM hopsworks.feature_view WHERE id IN (?,?)",
		benchIdBase+1, benchIdBase+2).Scan(&have)
	if have == 2 {
		t.Log("metadata already present")
		return
	}
	mustExec(t, conn, "SET SESSION sql_mode=''")
	clone := func(table, where string, sets string) {
		mustExec(t, conn, "DROP TEMPORARY TABLE IF EXISTS hopsworks.fsbench_tmp")
		mustExec(t, conn, fmt.Sprintf(
			"CREATE TEMPORARY TABLE hopsworks.fsbench_tmp ENGINE=InnoDB AS SELECT * FROM hopsworks.%s WHERE %s", table, where))
		mustExec(t, conn, "UPDATE hopsworks.fsbench_tmp SET "+sets)
		mustExec(t, conn, fmt.Sprintf("INSERT INTO hopsworks.%s SELECT * FROM hopsworks.fsbench_tmp", table))
	}
	mustExec(t, conn, "INSERT INTO hopsworks.stream_feature_group SET id=?, timetravel_format=1", benchIdBase+1)
	for n, v := range []struct{ fv, embType string }{
		{benchJsonStrFV, "string"},
		{benchJsonRawFV, "array<long>"},
	} {
		id := benchIdBase + 1 + n
		clone("data_source", "id=12", fmt.Sprintf("id=%d", id))
		clone("feature_group", "id=32", fmt.Sprintf(
			"id=%d, name='%s', stream_feature_group_id=%d, data_source_id=%d, event_time=NULL",
			id, v.fv, benchIdBase+1, id))
		clone("feature_view", "id=20", fmt.Sprintf("id=%d, name='%s'", id, v.fv))
		clone("training_dataset_join", "id=26", fmt.Sprintf(
			"id=%d, feature_group=%d, feature_view_id=%d", id, id, id))
		clone("training_dataset_feature", "id IN (59,60)", fmt.Sprintf(
			"id=%d+id-59, feature_group=%d, td_join=%d, feature_view_id=%d,"+
				" type=IF(name='embedding','%s',type)", 2*id, id, id, id, v.embType))
		clone("serving_key", "id=1520", fmt.Sprintf(
			"id=%d, feature_group_id=%d, feature_view_id=%d", id, id, id))
		// The metadata loader wants an Avro schema for every complex feature,
		// even one rdrs2 will not decode.
		clone("schemas", "id=22", fmt.Sprintf(
			"id=%d, `schema`=REPLACE(`schema`,'sample_complex_type_512_1','%s_1')", id, v.fv))
		clone("subjects", "id=23", fmt.Sprintf(
			"id=%d, subject='%s_1', schema_id=%d", id, v.fv, id))
	}
	mustExec(t, conn, "DROP TEMPORARY TABLE IF EXISTS hopsworks.fsbench_tmp")
	t.Log("metadata created")
}

// ---------------------------------------------------------------------------

func TestAvroJsonBenchVerify(t *testing.T) {
	if os.Getenv("FSBENCH_VERIFY") == "" {
		t.Skip("FSBENCH_VERIFY not set")
	}
	keys := benchKeys(t)
	client := testutils.SetupHttpClient(t)
	rng := rand.New(rand.NewSource(1))
	checked := 0
	for round := 0; round < 40; round++ {
		batch := sampleKeys(rng, keys, 256)
		avroBody := fetchBatch(t, client, benchAvroFV, batch)
		rawBody := fetchBatch(t, client, benchJsonRawFV, batch)
		strBody := fetchBatch(t, client, benchJsonStrFV, batch)
		if !bytes.Equal(avroBody, rawBody) {
			t.Fatalf("avro and jsonraw responses differ:\n%.400s\n%.400s", avroBody, rawBody)
		}
		a := parseBatch(t, avroBody, len(batch))
		s := parseBatch(t, strBody, len(batch))
		for i := range batch {
			var str string
			if err := json.Unmarshal(s.Features[i][1], &str); err != nil {
				t.Fatalf("jsonstr embedding not a JSON string: %.100s", s.Features[i][1])
			}
			if str != string(a.Features[i][1]) {
				t.Fatalf("key %s: jsonstr %.80s != avro %.80s", batch[i], str, a.Features[i][1])
			}
			checked++
		}
	}
	t.Logf("verified %d rows: jsonraw byte-identical to avro, jsonstr == avro as string", checked)
}

func benchKeys(t testing.TB) []string {
	db := benchDB(t)
	defer db.Close()
	rows, err := db.Query("SELECT id FROM " + benchTable(benchAvroFV))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var id string
		rows.Scan(&id)
		keys = append(keys, id)
	}
	if len(keys) != 1024*benchCopies {
		t.Fatalf("expected %d keys, got %d (run FSBENCH_SETUP first)", 1024*benchCopies, len(keys))
	}
	return keys
}

// sampleKeys picks n distinct random keys.
func sampleKeys(rng *rand.Rand, keys []string, n int) []string {
	idx := rng.Perm(len(keys))[:n]
	out := make([]string, n)
	for i, j := range idx {
		out[i] = keys[j]
	}
	return out
}

// ---------------------------------------------------------------------------

type benchResult struct {
	Label      string  `json:"label"`
	FV         string  `json:"fv"`
	Batch      int     `json:"batch"`
	Clients    int     `json:"clients"`
	DurationS  float64 `json:"duration_s"`
	Requests   int     `json:"requests"`
	Errors     int64   `json:"errors"`
	ReqPerSec  float64 `json:"req_per_s"`
	RowsPerSec float64 `json:"rows_per_s"`
	MBPerSec   float64 `json:"resp_mb_per_s"`
	RespBytes  float64 `json:"avg_resp_bytes"`
	MeanUs     float64 `json:"mean_us"`
	P50Us      int64   `json:"p50_us"`
	P90Us      int64   `json:"p90_us"`
	P99Us      int64   `json:"p99_us"`
	P999Us     int64   `json:"p999_us"`
	MaxUs      int64   `json:"max_us"`
	Gzipped    int64   `json:"gzipped"`
}

// FSBENCH_GZIPCHECK=<fv>: each request is sent once without and once with
// Accept-Encoding: gzip; the server must compress the second and the
// decompressed body must equal the first, byte for byte.
func TestAvroJsonBenchGzipCheck(t *testing.T) {
	fv := os.Getenv("FSBENCH_GZIPCHECK")
	if fv == "" {
		t.Skip("FSBENCH_GZIPCHECK not set")
	}
	tlsConfig, err := testutils.GetClientTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	plain := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig, DisableCompression: true}}
	gz := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig}}
	url := testutils.NewBatchFeatureStoreURL()
	useKey := config.GetAll().Security.APIKey.UseHopsworksAPIKeys
	get := func(c *http.Client, body []byte) ([]byte, bool) {
		req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if useKey {
			req.Header.Set(config.API_KEY_NAME, testutils.HOPSWORKS_TEST_API_KEY)
		}
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP %d, %v: %.300s", resp.StatusCode, err, out)
		}
		return out, resp.Uncompressed
	}
	keys := benchKeys(t)
	rng := rand.New(rand.NewSource(7))
	compressed := 0
	for _, batch := range []int{1, 16, 64, 128, 256, 512, 1000} {
		for rep := 0; rep < 3; rep++ {
			body := buildBatchBody(t, fv, sampleKeys(rng, keys, batch))
			want, _ := get(plain, body)
			got, wasGz := get(gz, body)
			if !bytes.Equal(want, got) {
				t.Fatalf("batch %d: gzip body differs (%d vs %d bytes)", batch, len(got), len(want))
			}
			if wasGz {
				compressed++
			}
			t.Logf("batch %d: %d bytes, gzip %v", batch, len(want), wasGz)
		}
	}
	if compressed == 0 {
		t.Fatalf("no response was gzip compressed")
	}
}

func TestAvroJsonBenchLoad(t *testing.T) {
	fv := os.Getenv("FSBENCH_FV")
	if fv == "" {
		t.Skip("FSBENCH_FV not set")
	}
	batch := envInt(t, "FSBENCH_BATCH", 1)
	clients := envInt(t, "FSBENCH_CLIENTS", 20)
	duration := time.Duration(envInt(t, "FSBENCH_DURATION", 20)) * time.Second
	warmup := time.Duration(envInt(t, "FSBENCH_WARMUP", 5)) * time.Second

	// Pre-built request bodies: random distinct keys per request, same seed
	// for every feature view so all variants read the same rows.
	keys := benchKeys(t)
	rng := rand.New(rand.NewSource(42))
	nBodies := max(64, min(2048, 200000/batch))
	bodies := make([][]byte, nBodies)
	for i := range bodies {
		bodies[i] = buildBatchBody(t, fv, sampleKeys(rng, keys, batch))
	}

	tlsConfig, err := testutils.GetClientTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{
		TLSClientConfig:     tlsConfig,
		DisableCompression:  os.Getenv("FSBENCH_GZIP") == "",
		MaxIdleConns:        clients * 2,
		MaxIdleConnsPerHost: clients * 2,
	}
	client := &http.Client{Transport: transport, Timeout: 60 * time.Second}
	url := testutils.NewBatchFeatureStoreURL()
	useKey := config.GetAll().Security.APIKey.UseHopsworksAPIKeys

	var measuring, stop atomic.Bool
	var errs, gzipped atomic.Int64
	var firstErr atomic.Value
	lat := make([][]time.Duration, clients)
	byteCnt := make([]int64, clients)
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			buf := bytes.NewBuffer(make([]byte, 0, 64*1024))
			i := c * 7919
			for !stop.Load() {
				body := bodies[i%len(bodies)]
				i++
				req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				if useKey {
					req.Header.Set(config.API_KEY_NAME, testutils.HOPSWORKS_TEST_API_KEY)
				}
				start := time.Now()
				resp, err := client.Do(req)
				ok := err == nil
				if ok {
					buf.Reset()
					_, err = buf.ReadFrom(resp.Body)
					resp.Body.Close()
					ok = err == nil && resp.StatusCode == http.StatusOK
					if !ok && err == nil {
						err = fmt.Errorf("HTTP %d: %.300s", resp.StatusCode, buf.Bytes())
					}
				}
				d := time.Since(start)
				if !ok {
					errs.Add(1)
					firstErr.CompareAndSwap(nil, err.Error())
					continue
				}
				if measuring.Load() {
					lat[c] = append(lat[c], d)
					byteCnt[c] += int64(buf.Len())
					if resp.Uncompressed {
						gzipped.Add(1)
					}
					// Cheap sanity check: every row must be COMPLETE.
					if len(lat[c])%200 == 1 &&
						(bytes.Contains(buf.Bytes(), []byte(`"MISSING"`)) ||
							bytes.Contains(buf.Bytes(), []byte(`"ERROR"`))) {
						errs.Add(1)
						firstErr.CompareAndSwap(nil, fmt.Sprintf("bad row status: %.300s", buf.Bytes()))
					}
				}
			}
		}(c)
	}
	time.Sleep(warmup)
	errs.Store(0)
	measuring.Store(true)
	start := time.Now()
	time.Sleep(duration)
	measuring.Store(false)
	elapsed := time.Since(start)
	stop.Store(true)
	wg.Wait()

	var all []time.Duration
	var totalBytes int64
	for c := range lat {
		all = append(all, lat[c]...)
		totalBytes += byteCnt[c]
	}
	if len(all) == 0 {
		t.Fatalf("no successful requests; first error: %v", firstErr.Load())
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	pct := func(p float64) int64 { return all[min(len(all)-1, int(float64(len(all))*p))].Microseconds() }
	var sum time.Duration
	for _, d := range all {
		sum += d
	}
	n := len(all)
	res := benchResult{
		Label: os.Getenv("FSBENCH_LABEL"), FV: fv, Batch: batch, Clients: clients,
		DurationS: elapsed.Seconds(), Requests: n, Errors: errs.Load(), Gzipped: gzipped.Load(),
		ReqPerSec:  float64(n) / elapsed.Seconds(),
		RowsPerSec: float64(n*batch) / elapsed.Seconds(),
		MBPerSec:   float64(totalBytes) / elapsed.Seconds() / 1e6,
		RespBytes:  float64(totalBytes) / float64(n),
		MeanUs:     float64(sum.Microseconds()) / float64(n),
		P50Us:      pct(0.50), P90Us: pct(0.90), P99Us: pct(0.99), P999Us: pct(0.999),
		MaxUs: all[n-1].Microseconds(),
	}
	out, _ := json.Marshal(res)
	fmt.Printf("FSBENCH_RESULT %s\n", out)
	if res.Errors > 0 {
		t.Errorf("%d errors; first: %v", res.Errors, firstErr.Load())
	}
}
