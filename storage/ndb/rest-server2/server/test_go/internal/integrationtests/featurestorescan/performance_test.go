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
package featurestorescan

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/version"

	fshelper "hopsworks.ai/rdrs2/internal/integrationtests/feature_store"
)

// The number of rows the fixture inserts into fsdb002.sample_1_1.
const benchmarkKeys = 10

// BenchmarkFeatureStoreScan sends the primary-key fast path of
// Test_FastPath_PkEquality_MatchesBatchFeatureStore: the star-schema view
// fsdb002/sample_1n2 v1 filtered on id1 EQ one key of its root table
// sample_1_1, so every request returns one feature vector (sample_1_1 joined
// with sample_2_1). Each request takes a random one of the keys sampled
// before the timer. A table scan would need FeatureStoreScanTableScanPolicy
// allow or request (the default, reject, answers 400); the fast path is
// served under every policy.
func BenchmarkFeatureStoreScan(b *testing.B) {
	rows, pks, cols, err := fshelper.GetSampleDataN(fsStar, "sample_1_1", benchmarkKeys)
	if err != nil {
		b.Fatalf("Cannot get sample data with error %s ", err)
	}
	bodies := make([]string, len(rows))
	for i := range rows {
		// GetPkValues gives each key as JSON text; id1 is sample_1_1's only key column.
		id1 := (*fshelper.GetPkValues(&rows[i], &pks, &cols))[0].([]byte)
		bodies[i] = NewScanRequest(fsStar, fvStar, fvVersion).
			With("filters", Cmp("id1", "EQ", json.RawMessage(id1))).String()
	}

	runRequestBenchmark(b, config.FEATURE_STORE_HTTP_VERB, featureStoreScanURL(), bodies)
}

// featureStoreScanURL is testutils.NewFeatureStoreScanURL with the host
// mapped through testutils.ConnectHost: all workers dial at once, and mtr
// binds rdrs2 to the wildcard 0.0.0.0, which macOS intermittently refuses
// concurrent connects to.
func featureStoreScanURL() string {
	conf := config.GetAll()
	scheme := "http"
	if conf.Security.TLS.EnableTLS {
		scheme = "https"
	}
	return fmt.Sprintf("%s://%s/%s/%s", scheme,
		net.JoinHostPort(testutils.ConnectHost(conf.REST.ServerIP),
			strconv.Itoa(int(conf.REST.ServerPort))),
		version.API_VERSION, config.FEATURE_STORE_SCAN_OPERATION)
}

// runRequestBenchmark sends b.N requests to url, each with a random one of
// bodies, one http.Client per go-routine, and reports throughput and latency
// like the pkread benchmarks. Any answer but 200 fails the benchmark through
// testutils.ParallelTB instead of hanging it.
func runRequestBenchmark(b *testing.B, verb string, url string, bodies []string) {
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
			body := bodies[rand.Intn(len(bodies))]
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
