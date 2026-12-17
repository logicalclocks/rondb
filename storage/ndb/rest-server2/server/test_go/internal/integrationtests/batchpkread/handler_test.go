/*
 * Copyright (C) 2023, 2025 Hopsworks AB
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
package batchpkread

import (
	"encoding/json"
	"net/http"
	"testing"

	//_ "github.com/ianlancetaylor/cgosymbolizer"
	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/pkg/api"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

func TestBatchSimple(t *testing.T) {
	tests := map[string]api.BatchOperationTestInfo{
		"simple1": { // single operation batch
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB004 + "/int_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", 0, "id1", 0),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(64),
						},
					},
					Table:    "int_table",
					DB:       testdbs.DB004,
					HttpCode: []int{http.StatusOK},
					RespKVs:  []interface{}{"col0", "col1"},
				},
			},
			ErrMsgContains: "",
		},
		"simple2": { // small batch operation
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB004 + "/int_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", 0, "id1", 0),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(64),
						},
					},
					Table:    "int_table",
					DB:       testdbs.DB004,
					HttpCode: []int{http.StatusOK},
					RespKVs:  []interface{}{"col0", "col1"},
				},
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB005 + "/bigint_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", 0, "id1", 0),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(64),
						},
					},
					Table:    "bigint_table",
					DB:       testdbs.DB005,
					HttpCode: []int{http.StatusOK},
					RespKVs:  []interface{}{"col0", "col1"},
				},
			},
			ErrMsgContains: "",
		},
		"simple3": { // bigger batch of numbers table
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB004 + "/int_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", 0, "id1", 0),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(64),
						},
					},
					Table:    "int_table",
					DB:       testdbs.DB004,
					HttpCode: []int{http.StatusOK},
					RespKVs:  []interface{}{"col0", "col1"},
				},
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB005 + "/bigint_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", 0, "id1", 0),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(64),
						},
					},
					Table:    "bigint_table",
					DB:       testdbs.DB005,
					HttpCode: []int{http.StatusOK},
					RespKVs:  []interface{}{"col0", "col1"},
				},
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB006 + "/tinyint_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", -128, "id1", 0),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(64),
						},
					},
					Table:    "tinyint_table",
					DB:       testdbs.DB006,
					HttpCode: []int{http.StatusOK},
					RespKVs:  []interface{}{"col0", "col1"},
				},
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB007 + "/smallint_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", 32767, "id1", 65535),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(64),
						},
					},
					Table:    "smallint_table",
					DB:       testdbs.DB007,
					HttpCode: []int{http.StatusOK},
					RespKVs:  []interface{}{"col0", "col1"},
				},
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB007 + "/smallint_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", 1, "id1", 1),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(64),
						},
					},
					Table:    "smallint_table",
					DB:       testdbs.DB007,
					HttpCode: []int{http.StatusOK},
					RespKVs:  []interface{}{"col0", "col1"},
				},
			},
			ErrMsgContains: "",
		},
		"notfound": { // a batch operation with operations throwing 404
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB004 + "/int_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", 100, "id1", 100),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(64),
						},
					},
					Table:    "int_table",
					DB:       testdbs.DB004,
					HttpCode: []int{http.StatusNotFound},
					RespKVs:  []interface{}{"col0", "col1"},
				},
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB005 + "/bigint_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", 100, "id1", 100),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(64),
						},
					},
					Table:    "bigint_table",
					DB:       testdbs.DB005,
					HttpCode: []int{http.StatusNotFound},
					RespKVs:  []interface{}{"col0", "col1"},
				},
			},
			ErrMsgContains: "",
		},
	}
	batchTestMultiple(t, tests, false, true)
}

func TestBatchDate(t *testing.T) {
	tests := map[string]api.BatchOperationTestInfo{
		"date": {
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				createSubOperation(t, "date_table", testdbs.DB019, "1111-11-11", http.StatusOK),
				createSubOperation(t, "date_table", testdbs.DB019, "1111-11-11 00:00:00", http.StatusOK),
				createSubOperation(t, "date_table", testdbs.DB019, "1111-11-12", http.StatusOK),
			},
		},
		"wrong_sub_op": {
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				createSubOperation(t, "date_table", testdbs.DB019, "1111-11-11", http.StatusOK),
				createSubOperation(t, "date_table", testdbs.DB019, "1111-11-11 00:00:00", http.StatusOK),
				createSubOperation(t, "date_table", testdbs.DB019, "1111-11-12", http.StatusOK),
				createSubOperation(t, "date_table", testdbs.DB019, "1111-13-12", http.StatusBadRequest),
			},
		},
	}
	batchTestMultiple(t, tests, false, true)
}

func TestBatchDateTime(t *testing.T) {
	tests := map[string]api.BatchOperationTestInfo{
		"date": {
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				createSubOperation(t, "date_table0", testdbs.DB020, "1111-11-11 11:11:11", http.StatusOK),
				createSubOperation(t, "date_table3", testdbs.DB020, "1111-11-11 11:11:11.123", http.StatusOK),
				createSubOperation(t, "date_table6", testdbs.DB020, "1111-11-11 11:11:11.123456", http.StatusOK),
				createSubOperation(t, "date_table0", testdbs.DB020, "1111-11-11 11:11:11.123123", http.StatusOK),
				createSubOperation(t, "date_table3", testdbs.DB020, "1111-11-11 11:11:11.123000", http.StatusOK),
				createSubOperation(t, "date_table6", testdbs.DB020, "1111-11-11 -11:11:11.123456", http.StatusOK),
				createSubOperation(t, "date_table0", testdbs.DB020, "1111-11-12 11:11:11", http.StatusOK),
				createSubOperation(t, "date_table3", testdbs.DB020, "1111-11-12 11:11:11.123", http.StatusOK),
				createSubOperation(t, "date_table6", testdbs.DB020, "1111-11-12 11:11:11.123456", http.StatusOK),
			},
			ErrMsgContains: "",
		},
		"wrong_sub_op": {
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				createSubOperation(t, "date_table0", testdbs.DB020, "1111-11-11 11:11:11", http.StatusOK),
				createSubOperation(t, "date_table3", testdbs.DB020, "1111-11-11 11:11:11.123", http.StatusOK),
				createSubOperation(t, "date_table6", testdbs.DB020, "1111-11-11 11:11:11.123456", http.StatusOK),
				createSubOperation(t, "date_table0", testdbs.DB020, "1111-11-11 11:11:11.123123", http.StatusOK),
				createSubOperation(t, "date_table3", testdbs.DB020, "1111-11-11 11:11:11.123000", http.StatusOK),
				createSubOperation(t, "date_table6", testdbs.DB020, "1111-11-11 -11:11:11.123456", http.StatusOK),
				createSubOperation(t, "date_table0", testdbs.DB020, "1111-11-12 11:11:11", http.StatusOK),
				createSubOperation(t, "date_table3", testdbs.DB020, "1111-11-12 11:11:11.123", http.StatusOK),
				createSubOperation(t, "date_table6", testdbs.DB020, "1111-11-12 11:11:11.123456", http.StatusOK),
				createSubOperation(t, "date_table6", testdbs.DB020, "1111-13-11 11:11:11", http.StatusBadRequest), // wrong op
			},
			ErrMsgContains: "",
		},
	}
	batchTestMultiple(t, tests, false, true)
}

func TestBatchTime(t *testing.T) {
	tests := map[string]api.BatchOperationTestInfo{
		"date": {
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				createSubOperation(t, "time_table0", testdbs.DB021, "11:11:11", http.StatusOK),
				createSubOperation(t, "time_table3", testdbs.DB021, "11:11:11.123", http.StatusOK),
				createSubOperation(t, "time_table6", testdbs.DB021, "11:11:11.123456", http.StatusOK),
				createSubOperation(t, "time_table0", testdbs.DB021, "11:11:11.123123", http.StatusOK),
				createSubOperation(t, "time_table3", testdbs.DB021, "11:11:11.123000", http.StatusOK),
				createSubOperation(t, "time_table0", testdbs.DB021, "12:11:11", http.StatusOK),
				createSubOperation(t, "time_table3", testdbs.DB021, "12:11:11.123", http.StatusOK),
				createSubOperation(t, "time_table6", testdbs.DB021, "12:11:11.123456", http.StatusOK),
			},
			ErrMsgContains: "",
		},
		"wrong_sub_op": {
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				createSubOperation(t, "time_table0", testdbs.DB021, "11:11:11", http.StatusOK),
				createSubOperation(t, "time_table3", testdbs.DB021, "11:11:11.123", http.StatusOK),
				createSubOperation(t, "time_table6", testdbs.DB021, "11:11:11.123456", http.StatusOK),
				createSubOperation(t, "time_table0", testdbs.DB021, "11:11:11.123123", http.StatusOK),
				createSubOperation(t, "time_table3", testdbs.DB021, "11:11:11.123000", http.StatusOK),
				createSubOperation(t, "time_table0", testdbs.DB021, "12:11:11", http.StatusOK),
				createSubOperation(t, "time_table3", testdbs.DB021, "12:11:11.123", http.StatusOK),
				createSubOperation(t, "time_table6", testdbs.DB021, "12:11:11.123456", http.StatusOK),
				createSubOperation(t, "time_table6", testdbs.DB021, "11:61:11", http.StatusBadRequest),
			},
			ErrMsgContains: "",
		},
	}
	batchTestMultiple(t, tests, false, true)
}

func createSubOperation(t testing.TB, table string, database string, pk string, expectedStatus int) api.BatchSubOperationTestInfo {
	respKVs := []interface{}{"col0"}
	return api.BatchSubOperationTestInfo{
		SubOperation: api.BatchSubOp{
			Method:      &[]string{config.PK_HTTP_VERB}[0],
			RelativeURL: &[]string{string(database + "/" + table + "/" + config.PK_DB_OPERATION)}[0],
			Body: &api.PKReadBody{
				Filters:     testclient.NewFiltersKVs("id0", pk),
				ReadColumns: testclient.NewReadColumns("col", 1),
				OperationID: testclient.NewOperationID(5),
			},
		},
		Table:    table,
		DB:       database,
		HttpCode: []int{expectedStatus},
		RespKVs:  respKVs,
	}
}

func createSubOperation100(t testing.TB, table string, database string, pk string, expectedStatus int) api.BatchSubOperationTestInfo {
	respKVs := []interface{}{"col0"}
	return api.BatchSubOperationTestInfo{
		SubOperation: api.BatchSubOp{
			Method:      &[]string{config.PK_HTTP_VERB}[0],
			RelativeURL: &[]string{string(database + "/" + table + "/" + config.PK_DB_OPERATION)}[0],
			Body: &api.PKReadBody{
				Filters:     testclient.NewFiltersKVs("id0", pk),
				ReadColumns: testclient.NewReadColumns("col", 100),
				OperationID: testclient.NewOperationID(5),
			},
		},
		Table:    table,
		DB:       database,
		HttpCode: []int{expectedStatus},
		RespKVs:  respKVs,
	}
}

func TestBatchArrayTableChar(t *testing.T) {
	ArrayColumnBatchTest(t, "table1", testdbs.DB012, false, 100, true)
}

func TestBatchArrayTableVarchar(t *testing.T) {
	ArrayColumnBatchTest(t, "table1", testdbs.DB014, false, 50, false)
}

func TestBatchArrayTableLongVarchar(t *testing.T) {
	ArrayColumnBatchTest(t, "table1", testdbs.DB015, false, 256, false)
}

func TestBatchArrayTableBinary(t *testing.T) {
	ArrayColumnBatchTest(t, "table1", testdbs.DB016, true, 100, true)
}

func TestBatchArrayTableVarbinary(t *testing.T) {
	ArrayColumnBatchTest(t, "table1", testdbs.DB017, true, 100, false)
}

func TestBatchArrayTableLongVarbinary(t *testing.T) {
	ArrayColumnBatchTest(t, "table1", testdbs.DB018, true, 256, false)
}

func ArrayColumnBatchTest(t *testing.T, table string, database string, isBinary bool, colWidth int, padding bool) {
	tests := map[string]api.BatchOperationTestInfo{
		"simple1": { // bigger batch of array column table
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "-1", http.StatusNotFound),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "1", http.StatusOK),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "2", http.StatusOK),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "3", http.StatusOK),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "4", http.StatusOK),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "这是一个测验", http.StatusOK),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "5", http.StatusOK),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "6", http.StatusOK),
			},
			ErrMsgContains: "",
		},
	}

	batchTestMultiple(t, tests, isBinary, true)
}

/*
A bad sub operation fails the entire batch
*/
func TestBatchBadSubOp(t *testing.T) {
	table := "table1"
	database := testdbs.DB018
	isBinary := true
	padding := false
	colWidth := 256

	tests := map[string]api.BatchOperationTestInfo{
		"test1": { // bigger batch of array column table
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "-1", http.StatusNotFound),
				// This is bad operation. data is longer than the column width
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, *testclient.NewOperationID(colWidth*4 + 1), http.StatusBadRequest),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "1", http.StatusOK),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "2", http.StatusOK),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "3", http.StatusOK),
			},
			ErrMsgContains: "",
		},
		"test2": { // bigger batch of array column table
			HttpCode: []int{http.StatusOK},
			Operations: []api.BatchSubOperationTestInfo{
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "-1", http.StatusNotFound),
				// This is bad operation. table does not exists
				arrayColumnBatchTestSubOp(t, "dummy", database, isBinary, colWidth, padding, "1", http.StatusNotFound),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "1", http.StatusOK),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "2", http.StatusOK),
				arrayColumnBatchTestSubOp(t, table, database, isBinary, colWidth, padding, "3", http.StatusOK),
			},
			ErrMsgContains: "",
		},
	}

	batchTestMultiple(t, tests, isBinary, true)
}

func arrayColumnBatchTestSubOp(t *testing.T, table string, database string, isBinary bool, colWidth int, padding bool, pk string, expectedStatus int) api.BatchSubOperationTestInfo {
	respKVs := []interface{}{"col0"}
	return api.BatchSubOperationTestInfo{
		SubOperation: api.BatchSubOp{
			Method:      &[]string{config.PK_HTTP_VERB}[0],
			RelativeURL: &[]string{string(database + "/" + table + "/" + config.PK_DB_OPERATION)}[0],
			Body: &api.PKReadBody{
				Filters:     testclient.NewFiltersKVs("id0", testclient.EncodePkValue(pk, isBinary, colWidth, padding)),
				ReadColumns: testclient.NewReadColumns("col", 1),
				OperationID: testclient.NewOperationID(5),
			},
		},
		Table:    table,
		DB:       database,
		HttpCode: []int{expectedStatus},
		RespKVs:  respKVs,
	}
}

func TestBatchMissingReqField(t *testing.T) {
	if !config.GetAll().REST.Enable {
		t.Skip("Skipping test as REST interface is disabled")
	}
	url := testutils.NewBatchReadURL()

	// Test missing method
	operations := NewOperationsTBD(t, 0)
	operationsWrapper := api.BatchOpRequest{Operations: &operations}
	body, _ := json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"No operations defined", http.StatusBadRequest)

	// Test missing method
	operations = NewOperationsTBD(t, 3)
	operations[1].Method = nil
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"the Method section should be POST", http.StatusBadRequest)

	// Test missing method
	operations = NewOperationsTBDVar2(t, 3)
	operations[1].Method = nil
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"the Method section should be POST", http.StatusBadRequest)

	// Test missing method
	operations = NewOperationsTBDVar3(t, 3)
	operations[1].Method = nil
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"the Method section should be POST", http.StatusBadRequest)

	// Test missing method
	operations = NewOperationsTBDVar4(t, 3)
	operations[1].Method = nil
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"the Method section should be POST", http.StatusBadRequest)

	// Test missing method
	operations = NewOperationsTBDVar5(t, 3)
	operations[1].Method = nil
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"the Method section should be POST", http.StatusBadRequest)

	// Test missing relative URL
	operations = NewOperationsTBDVar6(t, 1)
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"Field validation for 'RelativeURL' failed", http.StatusBadRequest)

	// Test missing relative URL
	operations = NewOperationsTBDVar7(t, 1)
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"Field validation for 'RelativeURL' failed", http.StatusBadRequest)

	// Test missing relative URL
	operations = NewOperationsTBDVar8(t, 1)
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"Field validation for 'RelativeURL' failed", http.StatusBadRequest)


	// Test missing relative URL
	operations = NewOperationsTBD(t, 3)
	operations[1].RelativeURL = nil
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"the relativeUrl section is required", http.StatusBadRequest)

	// Test missing body
	operations = NewOperationsTBD(t, 3)
	operations[1].Body = nil
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"Field validation for 'Body' failed", http.StatusBadRequest)

	// Test missing filter in an operation
	operations = NewOperationsTBD(t, 3)
	operations[1].Body.Filters = nil
	operationsWrapper = api.BatchOpRequest{Operations: &operations}
	body, _ = json.Marshal(operationsWrapper)
	testclient.SendHttpRequest(t, config.BATCH_HTTP_VERB, url, string(body),
		"the Field section is null", http.StatusBadRequest)
}

func NewOperationsTBD(t *testing.T, numOps int) []api.BatchSubOp {
	operations := make([]api.BatchSubOp, numOps)
	for i := 0; i < numOps; i++ {
		operations[i] = NewOperationTBD(t)
	}
	return operations
}

func NewOperationsTBDVar2(t *testing.T, numOps int) []api.BatchSubOp {
	operations := make([]api.BatchSubOp, numOps)
	for i := 0; i < numOps; i++ {
		operations[i] = NewOperationTBDVar2(t)
	}
	return operations
}

func NewOperationsTBDVar3(t *testing.T, numOps int) []api.BatchSubOp {
	operations := make([]api.BatchSubOp, numOps)
	for i := 0; i < numOps; i++ {
		operations[i] = NewOperationTBDVar3(t)
	}
	return operations
}

func NewOperationsTBDVar4(t *testing.T, numOps int) []api.BatchSubOp {
	operations := make([]api.BatchSubOp, numOps)
	for i := 0; i < numOps; i++ {
		operations[i] = NewOperationTBDVar4(t)
	}
	return operations
}

func NewOperationsTBDVar5(t *testing.T, numOps int) []api.BatchSubOp {
	operations := make([]api.BatchSubOp, numOps)
	for i := 0; i < numOps; i++ {
		operations[i] = NewOperationTBDVar5(t)
	}
	return operations
}

func NewOperationsTBDVar6(t *testing.T, numOps int) []api.BatchSubOp {
	operations := make([]api.BatchSubOp, numOps)
	for i := 0; i < numOps; i++ {
		operations[i] = NewOperationTBDVar6(t)
	}
	return operations
}

func NewOperationsTBDVar7(t *testing.T, numOps int) []api.BatchSubOp {
	operations := make([]api.BatchSubOp, numOps)
	for i := 0; i < numOps; i++ {
		operations[i] = NewOperationTBDVar7(t)
	}
	return operations
}

func NewOperationsTBDVar8(t *testing.T, numOps int) []api.BatchSubOp {
	operations := make([]api.BatchSubOp, numOps)
	for i := 0; i < numOps; i++ {
		operations[i] = NewOperationTBDVar8(t)
	}
	return operations
}


func NewOperationTBD(t *testing.T) api.BatchSubOp {
	pkOp := testclient.NewPKReadReqBodyTBD()
	method := "POST"
	relativeURL := testutils.NewBatchPKReadURL("db", "table")

	return api.BatchSubOp{
		Method:      &method,
		RelativeURL: &relativeURL,
		Body:        &pkOp,
	}
}

func NewOperationTBDVar2(t *testing.T) api.BatchSubOp {
	pkOp := testclient.NewPKReadReqBodyTBD()
	method := "POST"
	relativeURL := testutils.NewBatchPKReadURLVar2("db", "table")

	return api.BatchSubOp{
		Method:      &method,
		RelativeURL: &relativeURL,
		Body:        &pkOp,
	}
}

func NewOperationTBDVar3(t *testing.T) api.BatchSubOp {
	pkOp := testclient.NewPKReadReqBodyTBD()
	method := "POST"
	relativeURL := testutils.NewBatchPKReadURLVar3("db", "table")

	return api.BatchSubOp{
		Method:      &method,
		RelativeURL: &relativeURL,
		Body:        &pkOp,
	}
}

func NewOperationTBDVar4(t *testing.T) api.BatchSubOp {
	pkOp := testclient.NewPKReadReqBodyTBD()
	method := "POST"
	relativeURL := testutils.NewBatchPKReadURLVar4("db", "table")

	return api.BatchSubOp{
		Method:      &method,
		RelativeURL: &relativeURL,
		Body:        &pkOp,
	}
}

func NewOperationTBDVar5(t *testing.T) api.BatchSubOp {
	pkOp := testclient.NewPKReadReqBodyTBD()
	method := "POST"
	relativeURL := testutils.NewBatchPKReadURLVar5("db", "table")

	return api.BatchSubOp{
		Method:      &method,
		RelativeURL: &relativeURL,
		Body:        &pkOp,
	}
}

func NewOperationTBDVar6(t *testing.T) api.BatchSubOp {
	pkOp := testclient.NewPKReadReqBodyTBD()
	method := "POST"
	relativeURL := testutils.NewBatchPKReadURLVar6()

	return api.BatchSubOp{
		Method:      &method,
		RelativeURL: &relativeURL,
		Body:        &pkOp,
	}
}

func NewOperationTBDVar7(t *testing.T) api.BatchSubOp {
	pkOp := testclient.NewPKReadReqBodyTBD()
	method := "POST"
	relativeURL := testutils.NewBatchPKReadURLVar7("db", "table")

	return api.BatchSubOp{
		Method:      &method,
		RelativeURL: &relativeURL,
		Body:        &pkOp,
	}
}

func NewOperationTBDVar8(t *testing.T) api.BatchSubOp {
	pkOp := testclient.NewPKReadReqBodyTBD()
	method := "POST"
	relativeURL := testutils.NewBatchPKReadURLVar8("db", "table")

	return api.BatchSubOp{
		Method:      &method,
		RelativeURL: &relativeURL,
		Body:        &pkOp,
	}
}


func TestMaxOpID(t *testing.T) {
	tests := map[string]api.BatchOperationTestInfo{
		"subop1": { // single operation batch
			HttpCode: []int{http.StatusBadRequest},
			Operations: []api.BatchSubOperationTestInfo{
				{
					SubOperation: api.BatchSubOp{
						Method:      &[]string{config.PK_HTTP_VERB}[0],
						RelativeURL: &[]string{string(testdbs.DB004 + "/int_table/" + config.PK_DB_OPERATION)}[0],
						Body: &api.PKReadBody{
							Filters:     testclient.NewFiltersKVs("id0", 0, "id1", 0),
							ReadColumns: testclient.NewReadColumns("col", 2),
							OperationID: testclient.NewOperationID(int(config.GetAll().Internal.OperationIDMaxSize + 1)),
						},
					},
					Table:    "int_table",
					DB:       testdbs.DB004,
					HttpCode: []int{http.StatusBadRequest},
					RespKVs:  []interface{}{"col0", "col1"},
				},
			},
			ErrMsgContains: "",
		},
	}
	batchTestMultiple(t, tests, false, true)
}

func TestLargeBatch(t *testing.T) {

	// MaxOperationsPerNdbExecute is the most operations in flight to NDB at
	// a time (with one transaction per batch, the operations of one execute
	// round), not a cap, so a batch larger than it must succeed. The
	// real cap is Internal.MaxOperationsPerBatchRequest (RONDB-1144),
	// exercised by batch_limit_test.go; this size must stay below it.
	// Both numbers come from the server's rdrs_limits.
	limits := testutils.GetLimits(t)
	batchSize := uint32(limits.MaxOperationsPerNdbExecute + 200)
	if int64(batchSize) > limits.MaxOperationsPerBatchRequest {
		t.Fatalf("test size %d exceeds MaxOperationsPerBatchRequest %d",
			batchSize, limits.MaxOperationsPerBatchRequest)
	}

	subOperations := make([]api.BatchSubOperationTestInfo, batchSize)
	for i := uint32(0); i < batchSize; i++ {
		subOperations[i] = api.BatchSubOperationTestInfo{
			SubOperation: api.BatchSubOp{
				Method:      &[]string{config.PK_HTTP_VERB}[0],
				RelativeURL: &[]string{string(testdbs.DB004 + "/int_table/" + config.PK_DB_OPERATION)}[0],
				Body: &api.PKReadBody{
					Filters:     testclient.NewFiltersKVs("id0", 0, "id1", 0),
					ReadColumns: testclient.NewReadColumns("col", 2),
				},
			},
			Table:    "int_table",
			DB:       testdbs.DB004,
			HttpCode: []int{http.StatusOK},
			RespKVs:  []interface{}{"col0", "col1"},
		}
	}

	tests := map[string]api.BatchOperationTestInfo{
		"simple1": { // single operation batch
			HttpCode:       []int{http.StatusOK},
			Operations:     subOperations,
			ErrMsgContains: "",
		},
	}

	batchTestMultiple(t, tests, false, true)
}
