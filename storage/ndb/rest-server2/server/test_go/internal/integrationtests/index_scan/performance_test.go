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

package index_scan

import (
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/pkg/api"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

// BenchmarkScan sends the package's canonical scan (Test_SimpleComparison,
// TestRateLimit): db029/tiny_tbl filtered on val_1 >= 1, limit 10. The
// fixture gives tiny_tbl five rows, val_1 = 0..4, so every request returns
// the four rows val_1 = 1..4. No index is named, so the filter is pushed
// into a scan of every fragment, but of a five-row table: the request path
// and the scan setup dominate, not the scan size.
func BenchmarkScan(b *testing.B) {
	query := api.IndexScanQuery{
		Limit: 10,
		Filters: &api.ScanFilter{
			Op:     "CMP",
			Column: "val_1",
			Cond:   "GE",
			Value:  1,
		},
	}
	body, err := json.Marshal(query)
	if err != nil {
		b.Fatalf("marshal scan query: %v", err)
	}
	// testutils.NewScanURL rather than NewIndexScanURL: all workers dial at
	// once, and only the former maps the wildcard bind address mtr uses
	// (0.0.0.0) to loopback, see testutils.ConnectHost.
	url := testutils.NewScanURL(testdbs.DB029, "tiny_tbl")

	runRequestBenchmark(b, config.SCAN_HTTP_VERB, url, string(body))
}

// runRequestBenchmark sends body to url b.N times, one http.Client per
// go-routine, and reports throughput and latency like the pkread
// benchmarks. Any answer but 200 fails the benchmark through
// testutils.ParallelTB instead of hanging it.
func runRequestBenchmark(b *testing.B, verb string, url string, body string) {
	var threads atomic.Int32
	var mu sync.Mutex
	latencies := make([]time.Duration, 0, b.N)
	ptb := testutils.ParallelTB{TB: b}

	b.ResetTimer()
	start := time.Now()

	// RunParallel starts GOMAXPROCS go-routines that share the b.N requests.
	b.RunParallel(func(bp *testing.PB) {
		threads.Add(1)
		// One connection per go-routine
		httpClient := testutils.SetupHttpClient(ptb)
		for bp.Next() {
			requestStartTime := time.Now()
			testclient.SendHttpRequestWithClient(ptb, httpClient, verb, url, body, "", http.StatusOK)
			latency := time.Since(requestStartTime)
			mu.Lock()
			latencies = append(latencies, latency)
			mu.Unlock()
		}
	})
	b.StopTimer()
	if b.Failed() {
		return
	}
	numRequests := len(latencies)

	requestsPerSecond := float64(numRequests) / time.Since(start).Seconds()

	sort.Slice(latencies, func(i, j int) bool {
		return latencies[i] < latencies[j]
	})
	p50 := latencies[int(float64(numRequests)*0.5)]
	p99 := latencies[int(float64(numRequests)*0.99)]

	b.Logf("Number of requests:         %d", numRequests)
	b.Logf("Number of threads:          %d", threads.Load())
	b.Logf("Throughput:                 %f requests/second", requestsPerSecond)
	b.Logf("50th percentile latency:    %v μs", p50.Microseconds())
	b.Logf("99th percentile latency:    %v μs", p99.Microseconds())
	b.Log("-------------------------------------------------")
}
