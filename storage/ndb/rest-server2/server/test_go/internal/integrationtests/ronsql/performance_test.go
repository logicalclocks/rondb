/*
 * This file is part of the RonDB REST API Server
 * Copyright (c) 2026, Hopsworks and/or its affiliates.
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

package ronsql

import (
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

// BenchmarkRonSQL sends the aggregate TestRateLimit runs, SELECT SUM(val_1)
// FROM tiny_tbl on db029 with outputFormat TEXT_NOHEADER: an aggregation
// over the five fixture rows of tiny_tbl, answered with the single value 10.
func BenchmarkRonSQL(b *testing.B) {
	body := ronsqlBody(testdbs.DB029, "SELECT SUM(val_1) FROM tiny_tbl;")
	runRequestBenchmark(b, config.RONSQL_HTTP_VERB, testutils.NewRonSQLURL(), body)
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
