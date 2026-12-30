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

package feature_store

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

// RONDB-1202: feature views with collected (collect_n) or aggregated
// (agg_spec) joins, FSTORE-2059 in Hopsworks. Their features are not columns
// of the online table, except for the entity key: rdrs2 serves them as null
// and does not read the feature group. A vector of such a view is MISSING, as
// for a spine feature group.
//
// The fixture schema has no collect_n and agg_spec, as in older Hopsworks
// versions, so the other tests cover a database without them. The test adds
// them to the running cluster, as the Hopsworks migration does.
//
// fsdb002, feature groups sample_1 (2072) and sample_2 (2068), key id1:
//
//	computed_joined  sample_1, sample_2 collected (fg2_), sample_2 aggregated (agg_)
//	computed_root    sample_1 collected, sample_2 (fg2_)
//	computed_only    sample_1 collected
//	computed_on_col  sample_1, sample_2 collected (fg2_) joined on data1
//
// usera_project, customers (100000) and transactions (100001):
//
//	computed_shared  customers, transactions collected (tx_)
//
// fsdb001, feature group sample_3 (2076), key id1, id2:
//
//	computed_two_keys  sample_3 collected

const (
	collectType = "array<struct<ts:date,data1:string>>"

	sqlAddComputedColumns = `ALTER TABLE hopsworks.training_dataset_join
		ADD COLUMN collect_n INT DEFAULT NULL,
		ADD COLUMN collect_order_by VARCHAR(63) DEFAULT NULL,
		ADD COLUMN collect_ascending TINYINT(1) DEFAULT NULL;
	ALTER TABLE hopsworks.training_dataset_join
		ADD COLUMN agg_spec VARCHAR(2000) DEFAULT NULL,
		ADD COLUMN agg_window BIGINT DEFAULT NULL;`

	sqlDeleteComputedViews = `DELETE FROM hopsworks.serving_key WHERE feature_view_id BETWEEN 200001 AND 200006;
	DELETE FROM hopsworks.training_dataset_feature WHERE feature_view_id BETWEEN 200001 AND 200006;
	DELETE FROM hopsworks.training_dataset_join WHERE feature_view_id BETWEEN 200001 AND 200006;
	DELETE FROM hopsworks.feature_view WHERE id BETWEEN 200001 AND 200006;`

	// The feature views come last, see cache_event_test.go.
	sqlInsertComputedViews = `SET FOREIGN_KEY_CHECKS = 0;
	INSERT INTO hopsworks.training_dataset_join
		(id, feature_group, idx, prefix, feature_view_id, collect_n, collect_order_by, agg_spec) VALUES
		(200001, 2072, 0, NULL, 200001, NULL, NULL, NULL),
		(200002, 2068, 1, 'fg2_', 200001, 5, 'ts', NULL),
		(200003, 2068, 2, 'agg_', 200001, NULL, NULL, '{"data1":["count"]}'),
		(200004, 2072, 0, NULL, 200002, 5, 'ts', NULL),
		(200005, 2068, 1, 'fg2_', 200002, NULL, NULL, NULL),
		(200006, 2072, 0, NULL, 200003, 5, 'ts', NULL),
		(200007, 100000, 0, NULL, 200004, NULL, NULL, NULL),
		(200008, 100001, 1, 'tx_', 200004, 5, 'event_time', NULL),
		(200009, 2076, 0, NULL, 200005, 5, 'ts', NULL),
		(200010, 2072, 0, NULL, 200006, NULL, NULL, NULL),
		(200011, 2068, 1, 'fg2_', 200006, 5, 'ts', NULL);
	INSERT INTO hopsworks.training_dataset_feature
		(id, feature_group, name, type, td_join, idx, feature_view_id) VALUES
		(200001, 2072, 'id1', 'bigint', 200001, 0, 200001),
		(200002, 2072, 'data1', 'bigint', 200001, 1, 200001),
		(200003, 2068, 'id1', 'bigint', 200002, 2, 200001),
		(200004, 2068, 'sample_2_collect', '` + collectType + `', 200002, 3, 200001),
		(200005, 2068, 'data1_count', 'bigint', 200003, 4, 200001),
		(200006, 2072, 'id1', 'bigint', 200004, 0, 200002),
		(200007, 2072, 'sample_1_collect', '` + collectType + `', 200004, 1, 200002),
		(200008, 2068, 'data1', 'string', 200005, 2, 200002),
		(200009, 2072, 'id1', 'bigint', 200006, 0, 200003),
		(200010, 2072, 'sample_1_collect', '` + collectType + `', 200006, 1, 200003),
		(200011, 100000, 'customer_id', 'bigint', 200007, 0, 200004),
		(200012, 100000, 'age', 'bigint', 200007, 1, 200004),
		(200013, 100001, 'usera_transactions_fg_collect', '` + collectType + `', 200008, 2, 200004),
		(200014, 2076, 'id1', 'bigint', 200009, 0, 200005),
		(200015, 2076, 'id2', 'string', 200009, 1, 200005),
		(200016, 2076, 'sample_3_collect', '` + collectType + `', 200009, 2, 200005),
		(200017, 2072, 'id1', 'bigint', 200010, 0, 200006),
		(200018, 2072, 'data1', 'bigint', 200010, 1, 200006),
		(200019, 2068, 'id1', 'bigint', 200011, 2, 200006),
		(200020, 2068, 'sample_2_collect', '` + collectType + `', 200011, 3, 200006);
	INSERT INTO hopsworks.serving_key
		(id, prefix, feature_name, join_on, join_index, feature_group_id, required, feature_view_id) VALUES
		(200001, NULL, 'id1', NULL, 0, 2072, 1, 200001),
		(200002, 'fg2_', 'id1', 'id1', 1, 2068, 0, 200001),
		(200003, 'agg_', 'id1', 'id1', 2, 2068, 0, 200001),
		(200004, NULL, 'id1', NULL, 0, 2072, 1, 200002),
		(200005, 'fg2_', 'id1', 'id1', 1, 2068, 0, 200002),
		(200006, NULL, 'id1', NULL, 0, 2072, 1, 200003),
		(200007, NULL, 'customer_id', NULL, 0, 100000, 1, 200004),
		(200008, 'tx_', 'customer_id', 'customer_id', 1, 100001, 0, 200004),
		(200009, NULL, 'id1', NULL, 0, 2076, 1, 200005),
		(200010, NULL, 'id2', NULL, 0, 2076, 1, 200005),
		(200011, NULL, 'id1', NULL, 0, 2072, 1, 200006),
		(200012, 'fg2_', 'id1', 'data1', 1, 2068, 1, 200006);
	INSERT INTO hopsworks.feature_view
		(id, name, feature_store_id, created, creator, version, description) VALUES
		(200001, 'computed_joined', 1091, Timestamp('2026-12-22 00:00:00'), 10000, 1, ''),
		(200002, 'computed_root', 1091, Timestamp('2026-12-22 00:00:00'), 10000, 1, ''),
		(200003, 'computed_only', 1091, Timestamp('2026-12-22 00:00:00'), 10000, 1, ''),
		(200004, 'computed_shared', 100000, Timestamp('2026-12-22 00:00:00'), 100000, 1, ''),
		(200005, 'computed_two_keys', 67, Timestamp('2026-12-22 00:00:00'), 10000, 1, ''),
		(200006, 'computed_on_col', 1091, Timestamp('2026-12-22 00:00:00'), 10000, 1, '');
	SET FOREIGN_KEY_CHECKS = 1;`
)

func addComputedColumns(t *testing.T) {
	t.Helper()
	db, err := testutils.CreateMySQLConnectionMetadataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.columns
		WHERE table_schema = 'hopsworks' AND table_name = 'training_dataset_join'
		AND column_name = 'agg_spec'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n == 0 {
		runSQL(t, sqlAddComputedColumns)
	}
}

// computedRequest posts body, completed with the feature view, and returns
// the response body when the status is 200.
func computedRequest(t *testing.T, apiKey, url, fs, fv, body, message string, status int) []byte {
	t.Helper()
	req := fmt.Sprintf(`{"featureStoreName":%q,"featureViewName":%q,"featureViewVersion":1,%s}`,
		fs, fv, body)
	_, resp := testclient.SendHttpRequestWithAPIKey(t, apiKey,
		config.FEATURE_STORE_HTTP_VERB, url, req, message, status)
	return resp
}

// compact returns the value of key in the JSON object raw, without
// whitespace.
func compact(t *testing.T, raw []byte, key string) string {
	t.Helper()
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("%v in %s", err, raw)
	}
	out, err := json.Marshal(obj[key])
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func TestFeatureStoreComputedFeatures(t *testing.T) {
	addComputedColumns(t)
	runSQL(t, sqlDeleteComputedViews)
	defer runSQL(t, sqlDeleteComputedViews)
	runSQL(t, sqlInsertComputedViews)

	single := testutils.NewFeatureStoreURL()
	batch := testutils.NewBatchFeatureStoreURL()
	scan := testutils.NewFeatureStoreScanURL()
	const options = `"options":{"includeDetailedStatus":true}`
	key := testutils.HOPSWORKS_TEST_API_KEY

	// Row 73 is in both tables, row 12 only in sample_1, row 999 in neither.
	for _, tc := range []struct {
		name, url, fs, fv, body          string
		features, status, detailedStatus string
	}{
		{"joined", single, testdbs.FSDB002, "computed_joined", `"entries":{"id1":73}`,
			`[73,17,73,null,null]`, `"MISSING"`, `[{"featureGroupId":2072,"httpStatus":200}]`},
		{"joined, no row in the collected feature group", single, testdbs.FSDB002, "computed_joined",
			`"entries":{"id1":12}`,
			`[12,61,12,null,null]`, `"MISSING"`, `[{"featureGroupId":2072,"httpStatus":200}]`},
		{"joined, no row", single, testdbs.FSDB002, "computed_joined", `"entries":{"id1":999}`,
			`[999,null,999,null,null]`, `"MISSING"`, `[{"featureGroupId":2072,"httpStatus":404}]`},
		{"joined, passed", single, testdbs.FSDB002, "computed_joined",
			`"entries":{"id1":73},"passedFeatures":{"agg_data1_count":4}`,
			`[73,17,73,null,4]`, `"MISSING"`, `[{"featureGroupId":2072,"httpStatus":200}]`},
		{"root", single, testdbs.FSDB002, "computed_root", `"entries":{"id1":73}`,
			`[73,null,"int37"]`, `"MISSING"`, `[{"featureGroupId":2068,"httpStatus":200}]`},
		{"only", single, testdbs.FSDB002, "computed_only", `"entries":{"id1":73}`,
			`[73,null]`, `"MISSING"`, `null`},
		// RonDB reads an integer key in quotes as the integer.
		{"only, key in quotes", single, testdbs.FSDB002, "computed_only", `"entries":{"id1":"73"}`,
			`["73",null]`, `"MISSING"`, `null`},
		{"two keys", single, testdbs.FSDB001, "computed_two_keys", `"entries":{"id1":93,"id2":"id93"}`,
			`[93,"id93",null]`, `"MISSING"`, `null`},
		{"two keys, one given", single, testdbs.FSDB001, "computed_two_keys", `"entries":{"id1":93}`,
			`[93,null,null]`, `"MISSING"`, `null`},
		{"joined on a column", single, testdbs.FSDB002, "computed_on_col",
			`"entries":{"id1":73,"fg2_id1":17}`,
			`[73,17,17,null]`, `"MISSING"`, `[{"featureGroupId":2072,"httpStatus":200}]`},
		{"batch, joined", batch, testdbs.FSDB002, "computed_joined",
			`"entries":[{"id1":73},{"id1":999},{"id1":12}]`,
			`[[73,17,73,null,null],[999,null,999,null,null],[12,61,12,null,null]]`,
			`["MISSING","MISSING","MISSING"]`, ``},
		{"batch, joined, wrong key type", batch, testdbs.FSDB002, "computed_joined",
			`"entries":[{"id1":"abc"},{"id1":73}]`,
			`[[],[73,17,73,null,null]]`, `["ERROR","MISSING"]`, ``},
		{"batch, root", batch, testdbs.FSDB002, "computed_root", `"entries":[{"id1":73},{"id1":87}]`,
			`[[73,null,"int37"],[87,null,"int1"]]`, `["MISSING","MISSING"]`, ``},
		{"batch, only", batch, testdbs.FSDB002, "computed_only", `"entries":[{"id1":73},{"id1":12}]`,
			`[[73,null],[12,null]]`, `["MISSING","MISSING"]`, ``},
		{"batch, only, wrong key type", batch, testdbs.FSDB002, "computed_only",
			`"entries":[{"id1":73},{"id1":"abc"},{"id1":"12"},{"id1":7.5}]`,
			`[[73,null],[],["12",null],[]]`, `["MISSING","ERROR","MISSING","ERROR"]`, ``},
		{"scan, primary key", scan, testdbs.FSDB002, "computed_joined",
			`"filters":{"op":"CMP","column":"id1","cond":"EQ","value":73}`,
			`[[73,17,73,null,null]]`, `["MISSING"]`, `[[{"featureGroupId":2072,"httpStatus":200}]]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := computedRequest(t, key, tc.url, tc.fs, tc.fv,
				tc.body+","+options, "", http.StatusOK)
			if got := compact(t, resp, "features"); got != tc.features {
				t.Errorf("features %s, want %s", got, tc.features)
			}
			if got := compact(t, resp, "status"); tc.status != "" && got != tc.status {
				t.Errorf("status %s, want %s", got, tc.status)
			}
			if tc.detailedStatus != "" {
				var got, want interface{}
				_ = json.Unmarshal([]byte(compact(t, resp, "detailedStatus")), &got)
				_ = json.Unmarshal([]byte(tc.detailedStatus), &want)
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("detailedStatus %v, want %v", got, want)
				}
			}
		})
	}

	// The entity key of a computed feature group is not read, so rdrs2 makes
	// the data type check of RonDB for it.
	for _, tc := range []struct{ name, fs, fv, entries, column string }{
		{"wrong key type", testdbs.FSDB002, "computed_only", `{"id1":"abc"}`, "id1"},
		{"wrong key type, not an integer", testdbs.FSDB002, "computed_only", `{"id1":7.5}`, "id1"},
		{"wrong key type, empty", testdbs.FSDB002, "computed_only", `{"id1":""}`, "id1"},
		{"wrong key type, out of range", testdbs.FSDB002, "computed_only",
			`{"id1":9223372036854775808}`, "id1"},
		{"wrong key type, joined", testdbs.FSDB002, "computed_joined", `{"id1":"abc"}`, "id1"},
		{"wrong key type, one of two keys given", testdbs.FSDB001, "computed_two_keys",
			`{"id1":"abc"}`, "id1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			computedRequest(t, key, single, tc.fs, tc.fv, `"entries":`+tc.entries,
				"Primary key '"+tc.column+"' should be in 'BIGINT' format.",
				http.StatusUnsupportedMediaType)
		})
	}

	t.Run("scan, other filter", func(t *testing.T) {
		resp := computedRequest(t, key, scan, testdbs.FSDB002, "computed_joined",
			`"filters":{"op":"CMP","column":"data1","cond":"EQ","value":17},"options":{"allowTableScan":true}`,
			"", http.StatusOK)
		if got := compact(t, resp, "features"); got != `[[73,17,73,null,null]]` {
			t.Errorf("features %s", got)
		}
	})
	t.Run("scan, root", func(t *testing.T) {
		computedRequest(t, key, scan, testdbs.FSDB002, "computed_root",
			`"filters":{"op":"CMP","column":"id1","cond":"EQ","value":73}`,
			"are collected or aggregated", http.StatusBadRequest)
	})
	// The scan has no entity key for the collected feature group.
	t.Run("scan, joined on a column", func(t *testing.T) {
		computedRequest(t, key, scan, testdbs.FSDB002, "computed_on_col",
			`"filters":{"op":"CMP","column":"id1","cond":"EQ","value":73}`,
			"also a collected or aggregated one", http.StatusBadRequest)
	})
	t.Run("metadata", func(t *testing.T) {
		resp := computedRequest(t, key, single, testdbs.FSDB002, "computed_joined",
			`"entries":{"id1":73},"metadataOptions":{"featureName":true,"featureType":true}`,
			"", http.StatusOK)
		var metadata []struct{ FeatureName, FeatureType string }
		if err := json.Unmarshal([]byte(compact(t, resp, "metadata")), &metadata); err != nil {
			t.Fatal(err)
		}
		if len(metadata) != 5 || metadata[3].FeatureName != "fg2_sample_2_collect" ||
			metadata[3].FeatureType != collectType {
			t.Errorf("metadata %v", metadata)
		}
	})

	// usere may read some columns of transactions, the entity key among them,
	// userd none.
	t.Run("column grant", func(t *testing.T) {
		resp := computedRequest(t, testdbs.USERE_API_KEY, single, "usera_project",
			"computed_shared", `"entries":{"customer_id":1}`, "", http.StatusOK)
		if got := compact(t, resp, "features"); got != `[1,25,null]` {
			t.Errorf("features %s", got)
		}
	})
	t.Run("no grant", func(t *testing.T) {
		resp := computedRequest(t, testdbs.USERD_API_KEY, single, "usera_project",
			"computed_shared", `"entries":{"customer_id":1}`, "", http.StatusUnauthorized)
		if !strings.Contains(string(resp), "usera_transactions_fg_1") {
			t.Errorf("response %s", resp)
		}
	})
}
