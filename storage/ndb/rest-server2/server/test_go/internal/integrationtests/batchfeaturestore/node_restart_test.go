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

// Batch reads while a data node restarts, run by the MTR test
// rdrs2-golang.batch_node_restart. Skipped unless BATCH_NODE_RESTART=1.
//
// Batch feature reads of 512 entries (reads in flight, responses decoded
// on the helpers while NDB reads the rest) and batch pk-reads of 27 KB
// rows (held back by the byte cap) run in closed loops while one data node
// is restarted twice: gracefully, then aborted (`restart -a`), which fails
// the reads it had in flight. Every response is checked:
//   - never wrong: a COMPLETE entry or a read with code 200 has exactly the
//     row read before the restarts, and no read reports a row missing;
//   - errors only while a node restarts (and RecoverySeconds after);
//   - none before, and none in the last 10 s, when the requests per second
//     are back to at least half of those before the restarts.
// rdrs failing or hanging shows as errors that never stop.

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/pkg/api"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

const (
	restartWideTable = "node_restart_wide"
	restartWideRows  = 200
	restartWideBytes = 27000
	// Errors are allowed this long after the node is started again: a
	// request sent before may still fail.
	restartGrace = 10 * time.Second
)

type restartOutcome struct {
	at     time.Time // when the request returned
	took   time.Duration
	kind   string // "fs" or "pk"
	failed bool   // an HTTP error or a read/entry that failed
	detail string
}

type restartLog struct {
	mu       sync.Mutex
	outcomes []restartOutcome
	wrong    []string // wrong results: always fatal
}

func (l *restartLog) add(o restartOutcome) {
	l.mu.Lock()
	l.outcomes = append(l.outcomes, o)
	l.mu.Unlock()
}

func (l *restartLog) addWrong(s string) {
	l.mu.Lock()
	if len(l.wrong) < 20 {
		l.wrong = append(l.wrong, s)
	}
	l.mu.Unlock()
}

func TestBatchReadsDuringNodeRestart(t *testing.T) {
	if os.Getenv("BATCH_NODE_RESTART") != "1" {
		t.Skip("set BATCH_NODE_RESTART=1 (run by mtr rdrs2-golang.batch_node_restart)")
	}
	mgm := os.Getenv("NDB_MGM")
	waiter := os.Getenv("NDB_WAITER")
	nodeID := os.Getenv("NDB_NDBD_2_NODEID")
	if mgm == "" || waiter == "" || nodeID == "" {
		t.Fatalf("NDB_MGM, NDB_WAITER and NDB_NDBD_2_NODEID must be set")
	}

	// The reference: every fixture key's features, read before the restarts.
	keys, want := restartReference(t)
	createRestartWideTable(t)

	tlsConfig, err := testutils.GetClientTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{
		Transport: &http.Transport{TLSClientConfig: tlsConfig,
			MaxIdleConns: 16, MaxIdleConnsPerHost: 16},
		Timeout: 120 * time.Second,
	}
	useKey := config.GetAll().Security.APIKey.UseHopsworksAPIKeys
	post := func(url string, body []byte) (int, []byte, error) {
		req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if useKey {
			req.Header.Set(config.API_KEY_NAME, testutils.HOPSWORKS_TEST_API_KEY)
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer resp.Body.Close()
		var buf bytes.Buffer
		_, err = buf.ReadFrom(resp.Body)
		return resp.StatusCode, buf.Bytes(), err
	}

	log := &restartLog{}
	var stop atomic.Bool
	var wg sync.WaitGroup

	// Batch feature reads: 512 random fixture keys each.
	const fsClients, fsBatch = 3, 512
	fsURL := testutils.NewBatchFeatureStoreURL()
	for c := 0; c < fsClients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(c)))
			for !stop.Load() {
				batch := make([]string, fsBatch)
				values := make([][]interface{}, fsBatch)
				for i, p := range rng.Perm(len(keys))[:fsBatch] {
					batch[i] = keys[p]
					kj, _ := json.Marshal(keys[p])
					values[i] = []interface{}{kj}
				}
				body, _ := json.Marshal(CreateBatchFeatureStoreRequest(loadFS, loadFV, 1,
					[]string{"id"}, values, nil, nil))
				sent := time.Now()
				code, resp, err := post(fsURL, body)
				o := restartOutcome{kind: "fs"}
				switch {
				case err != nil:
					o.failed, o.detail = true, err.Error()
				case code != http.StatusOK:
					o.failed, o.detail = true, fmt.Sprintf("HTTP %d: %.200s", code, resp)
				default:
					o.failed, o.detail = checkFeatureResponse(resp, batch, want, log)
				}
				o.at = time.Now()
				o.took = o.at.Sub(sent)
				log.add(o)
			}
		}(c)
	}

	// Batch pk-reads of the wide rows: the byte cap holds them back.
	pkURL := testutils.NewBatchReadURL()
	wg.Add(1)
	go func() {
		defer wg.Done()
		path := testdbs.DB004 + "/" + restartWideTable + "/" + config.PK_DB_OPERATION
		ops := make([]string, restartWideRows)
		for i := range ops {
			ops[i] = fmt.Sprintf(`{"method":"POST","relative-url":%q,`+
				`"body":{"filters":[{"column":"id","value":%d}],`+
				`"readColumns":[{"column":"payload"}]}}`, path, i)
		}
		body := []byte(`{"operations":[` + strings.Join(ops, ",") + `]}`)
		for !stop.Load() {
			sent := time.Now()
			code, resp, err := post(pkURL, body)
			o := restartOutcome{kind: "pk"}
			switch {
			case err != nil:
				o.failed, o.detail = true, err.Error()
			case code != http.StatusOK:
				o.failed, o.detail = true, fmt.Sprintf("HTTP %d: %.200s", code, resp)
			default:
				o.failed, o.detail = checkWideResponse(resp, log)
			}
			o.at = time.Now()
			o.took = o.at.Sub(sent)
			log.add(o)
		}
	}()

	// NDB_MGM and NDB_WAITER are command lines: the tool and its options.
	run := func(cmdline string, extra ...string) {
		fields := strings.Fields(cmdline)
		args := append(fields[1:], extra...)
		out, err := exec.Command(fields[0], args...).CombinedOutput()
		if err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("%s %v: %v\n%s", fields[0], args, err, out)
		}
	}
	type window struct {
		name       string
		start, end time.Time
	}
	var restarts []window
	restart := func(name string, abort bool) {
		args := nodeID + " restart -n"
		if abort {
			args = nodeID + " restart -a -n"
		}
		w := window{name: name, start: time.Now()}
		t.Logf("%s: %s", name, args)
		run(mgm, "-e", args)
		run(waiter, "--wait-nodes="+nodeID, "--not-started", "--timeout=120")
		t.Logf("%s: node %s stopped after %v", name, nodeID, time.Since(w.start))
		run(mgm, "-e", nodeID+" start")
		run(waiter, "--wait-nodes="+nodeID, "--timeout=600")
		w.end = time.Now()
		t.Logf("%s: node %s started after %v", name, nodeID, w.end.Sub(w.start))
		restarts = append(restarts, w)
	}

	ndbObjects := func() int64 {
		return testutils.ScrapeMetrics(t).Get(t, "rdrs_rondb_total_ndb_objects", nil)
	}
	time.Sleep(2 * time.Second) // warm up
	start := time.Now()
	objectsBefore := ndbObjects()
	time.Sleep(15 * time.Second)
	baselineEnd := time.Now()
	restart("graceful restart", false)
	time.Sleep(restartGrace + 5*time.Second)
	restart("abort restart", true)
	time.Sleep(restartGrace + 10*time.Second)
	end := time.Now()
	stop.Store(true)
	wg.Wait()
	objectsAfter := ndbObjects()

	// Report.
	inRestart := func(at time.Time) string {
		for _, w := range restarts {
			if !at.Before(w.start) && at.Before(w.end.Add(restartGrace)) {
				return w.name
			}
		}
		return ""
	}
	// A read failed by the restart and retried by rdrs takes at least the
	// retry delay (OpRetryInitialDelayInMS, 500 ms, doubled for the first
	// retry): the slow requests show the retries a phase had.
	type count struct {
		ok, failed, slow int
		max              time.Duration
	}
	counts := map[string]*count{}
	var outside []restartOutcome
	firstFailure := map[string]string{}
	for _, o := range log.outcomes {
		phase := inRestart(o.at)
		if phase == "" {
			switch {
			case o.at.Before(baselineEnd):
				phase = "before"
			case o.at.After(end.Add(-10 * time.Second)):
				phase = "last 10 s"
			default:
				phase = "between"
			}
		}
		key := phase + " " + o.kind
		if counts[key] == nil {
			counts[key] = &count{}
		}
		if o.took > 500*time.Millisecond {
			counts[key].slow++
		}
		if o.took > counts[key].max {
			counts[key].max = o.took
		}
		if o.failed {
			counts[key].failed++
			if _, ok := firstFailure[phase]; !ok {
				firstFailure[phase] = o.kind + ": " + o.detail
			}
			if inRestart(o.at) == "" {
				outside = append(outside, o)
			}
		} else {
			counts[key].ok++
		}
	}
	for _, phase := range []string{"before", "graceful restart", "between",
		"abort restart", "last 10 s"} {
		for _, kind := range []string{"fs", "pk"} {
			if c := counts[phase+" "+kind]; c != nil {
				t.Logf("%-16s %s: %5d ok, %4d failed, %4d over 500 ms, slowest %v",
					phase, kind, c.ok, c.failed, c.slow, c.max.Round(time.Millisecond))
			}
		}
		if f, ok := firstFailure[phase]; ok {
			t.Logf("%-16s first failure: %.300s", phase, f)
		}
	}
	t.Logf("NDB objects created: %d before, %d after", objectsBefore, objectsAfter)

	if len(log.wrong) > 0 {
		t.Fatalf("%d or more wrong results, first:\n%s", len(log.wrong),
			strings.Join(log.wrong, "\n"))
	}
	if len(outside) > 0 {
		t.Fatalf("%d requests failed outside a restart (and %v after it), first at"+
			" %v: %s: %.300s", len(outside), restartGrace,
			outside[0].at.Sub(start).Round(time.Millisecond), outside[0].kind,
			outside[0].detail)
	}
	rate := func(phase string, d time.Duration) float64 {
		c := counts[phase+" fs"]
		if c == nil {
			return 0
		}
		return float64(c.ok) / d.Seconds()
	}
	before := rate("before", baselineEnd.Sub(start))
	after := rate("last 10 s", 10*time.Second)
	t.Logf("batch feature requests/s: %.1f before, %.1f in the last 10 s", before, after)
	if before == 0 || after < before/2 {
		t.Fatalf("batch feature requests/s did not recover: %.1f before the"+
			" restarts, %.1f in the last 10 s", before, after)
	}
	if c := counts["last 10 s pk"]; c == nil || c.ok == 0 {
		t.Fatalf("no batch pk-read of the wide rows succeeded in the last 10 s")
	}
}

// restartReference reads every fixture key of the feature view in two
// batches and returns the keys and their features.
func restartReference(t *testing.T) ([]string, map[string]string) {
	db, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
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
	want := make(map[string]string, len(keys))
	for _, half := range [][]string{keys[:512], keys[512:]} {
		values := make([][]interface{}, len(half))
		for i, k := range half {
			kj, _ := json.Marshal(k)
			values[i] = []interface{}{kj}
		}
		resp := GetFeatureStoreResponse(t, CreateBatchFeatureStoreRequest(
			loadFS, loadFV, 1, []string{"id"}, values, nil, nil))
		for i, k := range half {
			if resp.Status[i] != "COMPLETE" {
				t.Fatalf("reference read of key %s: status %s", k, resp.Status[i])
			}
			f, _ := json.Marshal(resp.Features[i])
			want[k] = string(f)
		}
	}
	return keys, want
}

// checkFeatureResponse checks a 200 response to a batch feature read of
// keys. An entry may fail (ERROR) while a node restarts; it is never
// MISSING (every key exists) and a COMPLETE one has the reference features.
func checkFeatureResponse(body []byte, keys []string, want map[string]string,
	log *restartLog) (bool, string) {
	var resp api.BatchFeatureStoreResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		log.addWrong(fmt.Sprintf("fs: unparsable response: %v", err))
		return true, err.Error()
	}
	if len(resp.Features) != len(keys) || len(resp.Status) != len(keys) {
		log.addWrong(fmt.Sprintf("fs: %d entries: %d feature rows, %d statuses",
			len(keys), len(resp.Features), len(resp.Status)))
		return true, "wrong entry count"
	}
	failed := 0
	for i, k := range keys {
		switch resp.Status[i] {
		case "COMPLETE":
			f, _ := json.Marshal(resp.Features[i])
			if string(f) != want[k] {
				log.addWrong(fmt.Sprintf("fs: key %s:\n got %.200s\nwant %.200s",
					k, f, want[k]))
			}
		case "MISSING":
			log.addWrong(fmt.Sprintf("fs: key %s reported MISSING", k))
		default:
			failed++
		}
	}
	if failed > 0 {
		return true, fmt.Sprintf("%d of %d entries %s", failed, len(keys),
			resp.Status[firstNotComplete(resp.Status)])
	}
	return false, ""
}

func firstNotComplete(status []api.FeatureStatus) int {
	for i, s := range status {
		if s != "COMPLETE" {
			return i
		}
	}
	return 0
}

// checkWideResponse checks a 200 response to the batch pk-read of the wide
// rows. A read may fail (5xx) while a node restarts; it is never 404 and a
// 200 has the whole row.
func checkWideResponse(body []byte, log *restartLog) (bool, string) {
	var resp api.BatchResponseJSON
	if err := json.Unmarshal(body, &resp); err != nil {
		log.addWrong(fmt.Sprintf("pk: unparsable response: %v", err))
		return true, err.Error()
	}
	if resp.Result == nil || len(*resp.Result) != restartWideRows {
		log.addWrong("pk: wrong result count")
		return true, "wrong result count"
	}
	failed, detail := 0, ""
	for i, r := range *resp.Result {
		if r == nil || r.Code == nil {
			log.addWrong(fmt.Sprintf("pk: row %d: no result", i))
			continue
		}
		switch *r.Code {
		case http.StatusOK:
			var encoded string
			if r.Body == nil || r.Body.Data == nil || (*r.Body.Data)["payload"] == nil ||
				json.Unmarshal(*(*r.Body.Data)["payload"], &encoded) != nil {
				log.addWrong(fmt.Sprintf("pk: row %d: no payload", i))
				continue
			}
			value, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil || len(value) != restartWideBytes ||
				strings.Trim(string(value), string(rune('A'+i%26))) != "" {
				log.addWrong(fmt.Sprintf("pk: row %d: wrong payload (%d bytes)", i, len(value)))
			}
		case http.StatusNotFound:
			log.addWrong(fmt.Sprintf("pk: row %d reported not found", i))
		default:
			failed++
			if detail == "" {
				b, _ := json.Marshal(r)
				detail = string(b)
			}
		}
	}
	if failed > 0 {
		return true, fmt.Sprintf("%d of %d reads failed, first: %.200s", failed,
			restartWideRows, detail)
	}
	return false, ""
}

// createRestartWideTable creates db004.node_restart_wide: restartWideRows
// rows of restartWideBytes, row i all the letter 'A' + i % 26.
func createRestartWideTable(t *testing.T) {
	db, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	table := testdbs.DB004 + "." + restartWideTable
	for _, q := range []string{
		"DROP TABLE IF EXISTS " + table,
		"CREATE TABLE " + table + " (id INT NOT NULL PRIMARY KEY," +
			" payload VARBINARY(28000)) ENGINE=ndbcluster",
		fmt.Sprintf("INSERT INTO %s (id, payload) WITH RECURSIVE seq(n) AS"+
			" (SELECT 0 UNION ALL SELECT n + 1 FROM seq WHERE n < %d)"+
			" SELECT n, REPEAT(CHAR(65 + n %% 26), %d) FROM seq",
			table, restartWideRows-1, restartWideBytes),
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })
}
