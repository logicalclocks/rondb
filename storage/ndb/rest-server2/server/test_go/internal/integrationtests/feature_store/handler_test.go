/*
 * Copyright (C) 2023,2024,2025 Hopsworks AB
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

package feature_store

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"testing"

	"github.com/hamba/avro/v2"
	"hopsworks.ai/rdrs2/internal/config"
	fsmetadata "hopsworks.ai/rdrs2/internal/feature_store"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/log"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/pkg/api"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

func Test_GetFeatureVector_Success(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
		if fsResp.DetailedStatus != nil {
			t.Fatalf("DetailedStatus should be nil as includeDetailedStatus defaults to false.")
		}
	}
}

func Test_GetFeatureVector_WithMetadata_All_Success(t *testing.T) {
	var fsName = testdbs.FSDB002
	var fvName = "sample_2"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleData(fsName, fmt.Sprintf("%s_%d", fvName, fvVersion))
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
		ValidateResponseMetadata(t, &fsResp.Metadata, fsReq.MetadataRequest, fsName, fvName, fvVersion)
	}
}

func Test_GetFeatureVector_CachedFG_WithMetadata_All_Success(t *testing.T) {
	var fsName = testdbs.FSDB001
	var fvName = "sample_cache"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleData(fsName, fmt.Sprintf("%s_%d", fvName, fvVersion))
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
		ValidateResponseMetadata(t, &fsResp.Metadata, fsReq.MetadataRequest, fsName, fvName, fvVersion)
	}
}

func Test_GetFeatureVector_WithMetadata_Name_Success(t *testing.T) {
	var fsName = testdbs.FSDB002
	var fvName = "sample_2"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleData(fsName, fmt.Sprintf("%s_%d", fvName, fvVersion))
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: false}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
		ValidateResponseMetadata(t, &fsResp.Metadata, fsReq.MetadataRequest, fsName, fvName, fvVersion)
	}
}

func Test_GetFeatureVector_RequiredParametersAreNil(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.FeatureStoreName = nil
		fsReq.FeatureViewName = nil
		fsReq.FeatureViewVersion = nil
		fsReq.Entries = nil
		GetFeatureStoreResponseWithDetail(t, fsReq, "Error:Field validation", http.StatusBadRequest)
	}
}

func Test_GetFeatureVector_OptionalParametersAreNil(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.PassedFeatures = nil
		fsReq.MetadataRequest = nil
		GetFeatureStoreResponseWithDetail(t, fsReq, "", http.StatusOK)
	}
}

func Test_GetFeatureVector_FsNotExist(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			"NA",
			"sample_2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		// Answered like a feature store that the key has no access to
		GetFeatureStoreResponseWithDetail(t, fsReq, "not authorized to access NA", http.StatusUnauthorized)

	}
}

func Test_GetFeatureVector_FvNotExist(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"NA",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.FV_NOT_EXIST.GetReason(), http.StatusBadRequest)
	}
}

func Test_GetFeatureVector_ReadDeletedFg(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"test_deleted_fg",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.FG_NOT_EXIST.GetReason(), http.StatusBadRequest)
	}
}

func Test_GetFeatureVector_ReadDeletedJointFg(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"test_deleted_joint_fg",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.FG_NOT_EXIST.GetReason(), http.StatusBadRequest)
	}
}

func Test_GetFeatureVector_CompositePrimaryKey(t *testing.T) {
	rows, pks, cols, err := GetNSampleDataColumns(testdbs.FSDB001, "sample_3_1", 2, []string{"`id1`", "`id2`", "`ts`", "`bigint`"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_ReturnMixedDataType(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			2,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_Join(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB002, "sample_1_1", testdbs.FSDB002, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_1n2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_Join_FeatureNameCollision(t *testing.T) {
	rows, _, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "right_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n2_no_prefix",
			1,
			[]string{"id1"},
			[]interface{}{row[0]},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		// Change the column name because it is conflicted with left fg
		cols[4] = "right_id1"
		cols[5] = "right_ts"
		cols[6] = "right_data1"
		cols[7] = "right_data2"
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_Join_PkOnly(t *testing.T) {
	var joinKey = make(map[string]string)
	joinKey["id1"] = "id1"
	rows, pks, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "fg2_", joinKey,
		[]string{"id1"}, []string{"id1"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n2_pkonly",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_Join_Metadata_All(t *testing.T) {
	var fsName = testdbs.FSDB002
	var fvName = "sample_1n2"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleDataWithJoin(fsName, "sample_1_1", fsName, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
		ValidateResponseMetadata(t, &fsResp.Metadata, fsReq.MetadataRequest, fsName, fvName, fvVersion)
	}
}

func Test_GetFeatureVector_Join_Metadata_Name(t *testing.T) {
	var fsName = testdbs.FSDB002
	var fvName = "sample_1n2"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleDataWithJoin(fsName, "sample_1_1", fsName, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: false}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
		ValidateResponseMetadata(t, &fsResp.Metadata, fsReq.MetadataRequest, fsName, fvName, fvVersion)
	}
}

func Test_GetFeatureVector_JoinItself(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_1_1", "fg1_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n1_self",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_JoinSameFg(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_1_2", "fg1_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n1",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_TestServingKey_Join(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		// exclude entry 'fg2_id1' from the request
		var pkFiltered, pkValueFiltered = GetPkValuesExclude(&row, &pks, &cols, []string{"fg2_id1"})
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n2",
			1,
			*pkFiltered,
			*pkValueFiltered,
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_TestServingKey_Join_ExtraKey(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var pkValue = *GetPkValues(&row, &pks, &cols)
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n2",
			1,
			[]string{"id1", "fg2_id1"},
			// `fg2_id1` should be ignored
			[]interface{}{pkValue[0], []byte(fmt.Sprintf("%d", 999999))},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_TestServingKey_SelfJoin(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_1_1", "fg1_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		// exclude entry 'fg1_id1' from the request
		var pkFiltered, pkValueFiltered = GetPkValuesExclude(&row, &pks, &cols, []string{"fg1_id1"})
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n1_self",
			1,
			*pkFiltered,
			*pkValueFiltered,
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_TestServingKey_Join_LeftColOnRightId(t *testing.T) {
	var joinKey = make(map[string]string)
	joinKey["data1"] = "id1"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_3_1", "", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	// Exclude the primary key because they are not selected as features
	var exCols = make(map[string]bool)
	exCols["righId1"] = true
	exCols["id2"] = true
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n3_joinoncol",
			1,
			// All required primary key
			[]string{"id1", "0_id1", "id2"},
			[]interface{}{row[0], row[4], row[5]},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		// Change the column name because it is conflicted with col[0]
		cols[4] = "righId1"
		ValidateResponseWithDataExcludeCols(t, &row, &cols, &exCols, fsResp)
	}
}

func Test_GetFeatureVector_TestServingKey_Join_PkFallbackToRawFeatureName(t *testing.T) {
	var joinKey = make(map[string]string)
	// correct join key should be joinKey["data1"] = "id1", but since "0_id1" will not be provided and "id1" will be used.
	// That is essentially the result of joining of "id1"
	joinKey["id1"] = "id1"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_3_1", "", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	// Exclude the primary key because they are not selected as features
	var exCols = make(map[string]bool)
	exCols["righId1"] = true
	exCols["id2"] = true
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n3_joinoncol",
			1,
			// "0_id1" is not provided, should fallback and use "id1" in right fg lookup
			[]string{"id1", "id2"},
			[]interface{}{row[0], row[5]},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		// Change the column name because it is conflicted with col[0]
		cols[4] = "righId1"
		ValidateResponseWithDataExcludeCols(t, &row, &cols, &exCols, fsResp)
	}
}

func Test_GetFeatureVector_TestServingKey_Join_ColOnCol(t *testing.T) {
	var joinKey = make(map[string]string)
	joinKey["data1"] = "bigint"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_3_1", "", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	// Exclude the primary key because they are not selected as features
	var exCols = make(map[string]bool)
	exCols["righId1"] = true
	exCols["id2"] = true
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n3_joincoloncol",
			1,
			// All required primary key
			[]string{"id1", "0_id1", "id2"},
			[]interface{}{row[0], row[4], row[5]},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		// Change the column name because it is conflicted with col[0]
		cols[4] = "righId1"
		ValidateResponseWithDataExcludeCols(t, &row, &cols, &exCols, fsResp)
	}
}

func Test_GetFeatureVector_TestServingKey_PrefixCollision(t *testing.T) {
	var joinKey = make(map[string]string)
	joinKey["id1"] = "bigint"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_3_1", "", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	// Exclude the primary key because they are not selected as features
	var exCols = make(map[string]bool)
	exCols["righId1"] = true
	exCols["id2"] = true
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n3",
			1,
			// All required primary key
			[]string{"id1", "0_id1", "id2"},
			[]interface{}{row[0], row[4], row[5]},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		// Change the column name because it is conflicted with col[0]
		cols[4] = "righId1"
		ValidateResponseWithDataExcludeCols(t, &row, &cols, &exCols, fsResp)
	}
}

func Test_GetFeatureVector_TestServingKey_JoinOnCol_WithPrefix_PkFallbackToRawFeatureName_IncludePk(t *testing.T) {
	var joinKey = make(map[string]string)
	// correct join key should be joinKey["data1"] = "id1", but since "0_id1" will not be provided and "id1" will be used.
	// That is essentially the result of joining of "id1"
	joinKey["id1"] = "id1"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_3_1", "right_", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n3_pk",
			1,
			// "0_id1" is not provided, should fallback and use "id1" in right fg lookup
			[]string{"id1", "id2"},
			[]interface{}{row[0], row[5]},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_TestServingKey_Join_WithoutPrefix_PkFallbackToRawFeatureName_IncludePk(t *testing.T) {
	var joinKey = make(map[string]string)
	// correct join key should be joinKey["data1"] = "id1", but since "0_id1" will not be provided and "id1" will be used.
	// That is essentially the result of joining of "id1"
	joinKey["id1"] = "id1"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_3_1", "", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n3_no_prefix_pk",
			1,
			// "0_id1" is not provided, should fallback and use "id1" in right fg lookup
			[]string{"id1", "id2"},
			[]interface{}{row[0], row[5]},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		// Change the column name because it is conflicted with col[0]
		cols[4] = "righId1"
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_TestCorrectPkValue_WithPrefix_RequiredValueProvided(t *testing.T) {
	var joinKey = make(map[string]string)
	joinKey["id1"] = "id2"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_4_1", testdbs.FSDB001, "sample_3_1", "right_", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_4n3_on_id",
			1,
			// "right_id2", "id2" are not considered because required entry "id1" is provided.
			[]string{"id1", "right_id1", "right_id2", "id2"},
			[]interface{}{row[0], row[4], row[5], []byte(`"notvalid"`)},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_TestCorrectPkValue_WithPrefix_RequiredValueNotProvided(t *testing.T) {
	var joinKey = make(map[string]string)
	joinKey["id1"] = "id2"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_4_1", testdbs.FSDB001, "sample_3_1", "right_", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_4n3_on_id",
			1,
			// "id2" are not considered because required entry "id1" is provided.
			[]string{"right_id1", "right_id2", "id2"},
			[]interface{}{row[4], row[5], []byte(`"notvalid"`)},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		// Only features from right fg are not null because primary key of the right fg is provided
		for j := range row {
			if j < 4 {
				row[j] = nil
			}
		}
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_TestCorrectPkValue_WithPrefix_PrefixNotProvided(t *testing.T) {
	var joinKey = make(map[string]string)
	joinKey["id1"] = "id2"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_4_1", testdbs.FSDB001, "sample_3_1", "right_", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_4n3_on_id",
			1,
			[]string{"right_id1", "id2"},
			[]interface{}{row[4], row[5]},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		// Only features from right fg are not null because primary key of the right fg is provided
		for j := range row {
			if j < 4 {
				row[j] = nil
			}
		}
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_ExcludeLabelColumn(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	var exCols = make(map[string]bool)
	exCols["data1"] = true
	var fvName = "sample_1n2_label"
	var fvVersion = 1
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithDataExcludeCols(t, &row, &cols, &exCols, fsResp)
		ValidateResponseMetadataExCol(t, &fsResp.Metadata, fsReq.MetadataRequest, &exCols, testdbs.FSDB001, fvName, fvVersion)
	}
}

func Test_GetFeatureVector_ExcludeLabelFg(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	var exCols = make(map[string]bool)
	exCols["data1"] = true
	exCols["id1"] = true
	exCols["data2"] = true
	exCols["ts"] = true
	var fvName = "sample_1n2_labelonly"
	var fvVersion = 1
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: false}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithDataExcludeCols(t, &row, &cols, &exCols, fsResp)
		ValidateResponseMetadataExCol(t, &fsResp.Metadata, fsReq.MetadataRequest, &exCols, testdbs.FSDB001, fvName, fvVersion)
	}
}

func Test_GetFeatureVector_Shared(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB002, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_share_1n2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_NotShared(t *testing.T) {
	rows, pks, cols, err := GetNSampleDataColumns(testdbs.FSDB001, "sample_3_1", 2, []string{"`id1`", "`id2`", "`ts`", "`bigint`"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			"fsdb_isolate",
			"sample_4",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		// NOTE: FEATURE_STORE_NOT_SHARED.GetMessage() is "" (the struct
		// literal fills 'reason', not 'message'), which made this assertion
		// vacuous - pin the actual authorization denial instead.
		GetFeatureStoreResponseWithDetail(t, fsReq, "not authorized to access fsdb_isolate", http.StatusUnauthorized)
	}
}

// The checks of the entries and the passed features tell which serving keys and
// features a view has, so a caller without access to the feature view must be
// refused before them.
func Test_GetFeatureVector_AuthenticateBeforeValidation(t *testing.T) {
	if !config.GetAll().Security.APIKey.UseHopsworksAPIKeys {
		t.Skip("API keys are not checked")
	}
	for _, tc := range []struct{ name, body, message string }{
		{"unknown primary key", `"entries":{"nope":1}`,
			fsmetadata.INCORRECT_PRIMARY_KEY.GetReason()},
		{"unknown passed feature", `"entries":{"id1":1},"passedFeatures":{"nope":1}`,
			fsmetadata.FEATURE_NOT_EXIST.GetReason()},
		{"wrong type of passed feature", `"entries":{"id1":1},"passedFeatures":{"data1":1}`,
			fsmetadata.WRONG_DATA_TYPE.GetReason()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := fmt.Sprintf(`{"featureStoreName":%q,"featureViewName":"sample_2","featureViewVersion":1,%s}`,
				testdbs.FSDB002, tc.body)
			testclient.SendHttpRequest(t, config.FEATURE_STORE_HTTP_VERB,
				testutils.NewFeatureStoreURL(), req, tc.message,
				http.StatusBadRequest)
			// userd has no access to fsdb002
			testclient.SendHttpRequestWithAPIKey(t, testdbs.USERD_API_KEY,
				config.FEATURE_STORE_HTTP_VERB, testutils.NewFeatureStoreURL(), req,
				"not authorized to access fsdb002", http.StatusUnauthorized)
		})
	}
}

func Test_GetFeatureVector_WrongPrimaryKey_NotExist(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")

	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	// Make wrong primary key
	var wrongPks = make([]string, len(pks))
	for i, pk := range pks {
		wrongPks[i] = pk + "abcd"
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			wrongPks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.INCORRECT_PRIMARY_KEY.GetReason(), http.StatusBadRequest)
	}
}

func Test_GetFeatureVector_PrimaryKeyNoMatch(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")

	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	for _, row := range rows {
		var pkValues = *GetPkValues(&row, &pks, &cols)
		for i := range pkValues {
			pkv := []byte(strconv.Itoa(9876543 + i))
			pkValues[i] = pkv
			for j := range row {
				row[j] = nil
			}
			row[0] = pkv
		}
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			pks,
			pkValues,
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponseWithDetail(t, fsReq, "", http.StatusOK)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_NoPrimaryKey(t *testing.T) {
	var fsReq = CreateFeatureStoreRequest(
		testdbs.FSDB002,
		"sample_2",
		1,
		nil,
		nil,
		nil,
		nil,
	)
	GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.INCORRECT_PRIMARY_KEY.GetReason(), http.StatusBadRequest)
}

func Test_GetFeatureVector_IncompletePrimaryKey(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")

	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	// Exclude not selected features
	var exCols = make(map[string]bool)
	exCols["string"] = true
	exCols["date"] = true
	exCols["bool"] = true
	exCols["float"] = true
	exCols["double"] = true
	exCols["binary"] = true

	for _, row := range rows {
		var pkValues = *GetPkValues(&row, &pks, &cols)
		// set all feature to be none except pk
		for j := range row {
			if j != 0 {
				row[j] = nil
			}
		}
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			1,
			// Remove one pk
			[]string{pks[0]},
			[]interface{}{pkValues[0]},
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithDataExcludeCols(t, &row, &cols, &exCols, fsResp)

	}
}

func Test_GetFeatureVector_IncompletePrimaryKey_Join(t *testing.T) {
	var joinKey = make(map[string]string)
	joinKey["id1"] = "bigint"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_3_1", "", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	// Exclude the primary key because they are not selected as features
	var exCols = make(map[string]bool)
	exCols["righId1"] = true
	exCols["id2"] = true

	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n3",
			1,
			// Do not include primary key from left fg
			[]string{"0_id1", "id2"},
			[]interface{}{row[4], row[5]},
			nil,
			nil,
		)
		// Only last feature is not null because primary key of the right fg is provided
		for j := range row {
			if j != 6 {
				row[j] = nil
			}
		}
		// Change the column name because it is conflicted with col[0]
		cols[4] = "righId1"
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithDataExcludeCols(t, &row, &cols, &exCols, fsResp)
	}
}

func Test_GetFeatureVector_IncompletePrimaryKey_JoinOnCol_PkWithPrefix_IncludePk(t *testing.T) {
	var joinKey = make(map[string]string)
	// correct join key should be joinKey["data1"] = "id1", but since "0_id1" will not be provided and "id1" will be used.
	// That is essentially the result of joining of "id1"
	joinKey["id1"] = "id1"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_3_1", "right_", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n3_pk",
			1,
			[]string{"right_id1", "right_id2", "id2"},
			[]interface{}{row[4], row[5], []byte(`"invalid"`)},
			nil,
			nil,
		)
		// Only features from right fg are not null because primary key of the right fg is provided
		for j := range row {
			if j < 4 {
				row[j] = nil
			}
		}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_IncompletePrimaryKey_JoinOnCol_PkWithoutPrefix_IncludePk(t *testing.T) {
	var joinKey = make(map[string]string)
	// correct join key should be joinKey["data1"] = "id1", but since "0_id1" will not be provided and "id1" will be used.
	// That is essentially the result of joining of "id1"
	joinKey["id1"] = "id1"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_3_1", "right_", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n3_pk",
			1,
			[]string{"right_id1", "id2"},
			[]interface{}{row[4], row[5]},
			nil,
			nil,
		)
		// Only features from right fg are not null because primary key of the right fg is provided
		for j := range row {
			if j < 4 {
				row[j] = nil
			}
		}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_IncompletePrimaryKey_Join_IncludePk(t *testing.T) {
	rows, _, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_1_1", "fg1_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n1_self",
			1,
			[]string{"fg1_id1"},
			[]interface{}{row[4]},
			nil,
			nil,
		)
		// Only features from right fg are not null because primary key of the right fg is provided
		for j := range row {
			if j < 4 {
				row[j] = nil
			}
		}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_WrongPrimaryKey_FeatureNotPk(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")

	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	for _, row := range rows {
		var pkValues = *GetPkValues(&row, &pks, &cols)
		pks[0] = "ts"
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			1,
			pks,
			pkValues,
			nil,
			nil,
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.INCORRECT_PRIMARY_KEY.GetReason(), http.StatusBadRequest)
	}
}

func Test_GetFeatureVector_WrongPrimaryKey_TooManyPk(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")

	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	for _, row := range rows {
		var pkValues = *GetPkValues(&row, &pks, &cols)
		pks = append(pks, "ts")
		pkValues = append(pkValues, []byte(`"2022-01-01"`))
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			1,
			pks,
			pkValues,
			nil,
			nil,
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.INCORRECT_PRIMARY_KEY.GetReason(), http.StatusBadRequest)
	}
}

func Test_GetFeatureVector_WrongPkType_Int(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")

	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	for _, row := range rows {
		// Make wrong primary key value
		var pkValues = *GetPkValues(&row, &pks, &cols)
		for i, pkv := range pkValues {
			// rondb can convert int in string quote to int
			pkValues[i] = []byte("\"" + string(pkv.([]byte)) + "\"")
		}
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			pks,
			pkValues,
			nil,
			nil,
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, "", http.StatusOK)
	}
}

func Test_GetFeatureVector_WrongPkType_Str(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")

	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	for _, row := range rows {
		// Make wrong primary key value
		var pkValues = *GetPkValues(&row, &pks, &cols)
		for i := range pkValues {
			// rondb can convert int to string
			pkValues[i] = []byte(fmt.Sprintf("%d", i))
		}
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			1,
			pks,
			pkValues,
			nil,
			nil,
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, "", http.StatusOK)
	}
}

func Test_GetFeatureVector_WrongPkValue(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")

	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	for _, row := range rows {
		// Make wrong primary key value
		var pkValues = *GetPkValues(&row, &pks, &cols)
		for i := range pkValues {
			// rondb can convert int to string
			pkValues[i] = []byte(fmt.Sprintf("\"abc%d\"", i))
		}
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			1,
			pks,
			pkValues,
			nil,
			nil,
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.WRONG_DATA_TYPE.GetReason(), http.StatusUnsupportedMediaType)
	}
}

func Test_GetFeatureVector_Shared_ComplexType(t *testing.T) {
	var fsName = testdbs.FSDB001
	var fvName = "sample_share_complex"
	var fvVersion = 1

	// Map schema
	mapSchema, err := avro.Parse(`{"type":"record","name":"sample_complex_type_1","namespace":"test_ken_featurestore.db","fields":[{"name":"struct","type":["null",{"type":"record","name":"r854762204","namespace":"struct","fields":[{"name":"int1","type":["null","long"]},{"name":"int2","type":["null","long"]}]}]}]}`)
	if err != nil {
		t.Fatal(err.Error())
	}
	mapStruct, err := fsmetadata.ConvertAvroSchemaToStruct(mapSchema)
	if err != nil {
		t.Fatal(err.Error())
	}
	mapComplexFeature := ComplexFeature{Schema: &mapSchema, Struct: &mapStruct}

	// Array schema
	arraySchema, err := avro.Parse(`{"type":"record","name":"sample_complex_type_1","namespace":"test_ken_featurestore.db","fields":[{"name":"array","type":["null",{"type":"array","items":["null","long"]}]}]}`)
	if err != nil {
		t.Fatal(err.Error())
	}
	arrayStruct, err := fsmetadata.ConvertAvroSchemaToStruct(arraySchema)
	if err != nil {
		t.Fatal(err.Error())
	}
	arrayComplexFeature := ComplexFeature{Schema: &arraySchema, Struct: &arrayStruct}

	rows, pks, cols, err := GetSampleDataWithJoin(fsName, "sample_1_1", testdbs.FSDB002, "sample_complex_type_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	for _, row := range rows {
		// Process complex type data
		arrayBin, err := ConvertBinaryToJsonMessage(row[6]) // Adjust index based on joined data
		if err != nil {
			t.Fatalf("Cannot convert to json with error %s ", err)
		}
		arrayPt, err := DeserialiseComplexFeature(t, arrayBin, &arrayComplexFeature)
		if err != nil {
			t.Fatalf("Cannot deserailize array feature with error %s ", err)
		}
		row[6] = *arrayPt

		mapBin, err := ConvertBinaryToJsonMessage(row[7]) // Adjust index based on joined data
		if err != nil {
			t.Fatalf("Cannot convert to json with error %s ", err)
		}
		mapPt, err := DeserialiseComplexFeature(t, mapBin, &mapComplexFeature)
		if err != nil {
			t.Fatalf("Cannot deserailize struct feature with error %s ", err)
		}
		row[7] = *mapPt

		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_GetFeatureVector_Success_ComplexType_ST(t *testing.T) {
	var fsName = testdbs.FSDB002
	var fvName = "sample_complex_type"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleData(fsName, "sample_complex_type_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	// Map
	mapSchema, err := avro.Parse(`{"type":"record","name":"sample_complex_type_1","namespace":"test_ken_featurestore.db","fields":[{"name":"struct","type":["null",{"type":"record","name":"r854762204","namespace":"struct","fields":[{"name":"int1","type":["null","long"]},{"name":"int2","type":["null","long"]}]}]}]}`)
	if err != nil {
		t.Fatal(err.Error())
	}
	mapStruct, err := fsmetadata.ConvertAvroSchemaToStruct(mapSchema)
	if err != nil {
		t.Fatal(err.Error())
	}
	mapComplexFeature := ComplexFeature{Schema: &mapSchema, Struct: &mapStruct}

	// Array
	arraySchema, err := avro.Parse(`{"type":"record","name":"sample_complex_type_1","namespace":"test_ken_featurestore.db","fields":[{"name":"array","type":["null",{"type":"array","items":["null","long"]}]}]}`)
	if err != nil {
		t.Fatal(err.Error())
	}
	arrayStruct, err := fsmetadata.ConvertAvroSchemaToStruct(arraySchema)
	if err != nil {
		t.Fatal(err.Error())
	}
	arrayComplexFeature := ComplexFeature{Schema: &arraySchema, Struct: &arrayStruct}

	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		fsResp := GetFeatureStoreResponse(t, fsReq)

		// convert data to object in json format
		arrayJson, err := ConvertBinaryToJsonMessage(row[2])
		if err != nil {
			t.Fatalf("Cannot convert to json with error %s ", err)
		}
		arrayPt, err := DeserialiseComplexFeature(t, arrayJson, &arrayComplexFeature) // array
		row[2] = *arrayPt
		if err != nil {
			t.Fatalf("Cannot deserailize feature with error %s ", err)
		}
		// convert data to object in json format
		mapJson, err := ConvertBinaryToJsonMessage(row[3])
		if err != nil {
			t.Fatalf("Cannot convert to json with error %s ", err)
		}
		mapPt, err := DeserialiseComplexFeature(t, mapJson, &mapComplexFeature) // map
		row[3] = *mapPt
		if err != nil {
			t.Fatalf("Cannot deserailize feature with error %s ", err)
		}
		// validate
		ValidateResponseWithData(t, &row, &cols, fsResp)
		ValidateResponseMetadata(t, &fsResp.Metadata, fsReq.MetadataRequest, fsName, fvName, fvVersion)
	}
}

func Test_GetFeatureVector_Date_Array_Success_ComplexType(t *testing.T) {
	var fsName = testdbs.FSDB002
	var fvName = "date_array"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleData(fsName, "date_array_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	dataSchema, err := avro.Parse(`{"type":"record","name":"date_array_1","namespace":"salmanap_featurestore.db","fields":[{"name":"data0","type":["null",{"type":"array","items":["null",{"type":"record","name":"r515636140","namespace":"data","fields":[{"name":"sku","type":["null","string"]},{"name":"ts","type":["null",{"type":"long","logicalType":"timestamp-micros"}]}]}]}]}]}`)
	if err != nil {
		t.Fatal(err.Error())
	}
	dataStruct, err := fsmetadata.ConvertAvroSchemaToStruct(dataSchema)
	if err != nil {
		t.Fatal(err.Error())
	}
	dateComplexFeature := ComplexFeature{Schema: &dataSchema, Struct: &dataStruct}

	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		fsResp := GetFeatureStoreResponse(t, fsReq)

		// indented, err := json.MarshalIndent(fsResp, "", " ")
		// if err != nil {
		// t.Fatalf("Cannot MarshalIndent. Error %s ", err)
		// }
		// fmt.Printf("Response: %s", string(indented))

		// convert data to object in json format

		for i := 1; i <= 5; i++ {
			// convert data to object in json format
			arrayJson, err := ConvertBinaryToJsonMessage(row[1+i]) // col 0=pk , 1=ts. therefore we start with 2
			if err != nil {
				t.Fatalf("Cannot convert to json with error %s ", err)
			}
			arrayPt, err := DeserialiseComplexFeature(t, arrayJson, &dateComplexFeature) // array
			row[1+i] = *arrayPt
			if err != nil {
				t.Fatalf("Cannot deserailize feature with error %s ", err)
			}
		}

		// validate
		ValidateResponseWithData(t, &row, &cols, fsResp)
		ValidateResponseMetadata(t, &fsResp.Metadata, fsReq.MetadataRequest, fsName, fvName, fvVersion)
	}
}

// a complex feature test with 512 elements
func Test_GetFeatureVector_Success_ComplexType_512(t *testing.T) {
	var fsName = testdbs.FSDB002
	var fvName = "sample_complex_type_512"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleData(fsName, "sample_complex_type_512_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	arraySchema, err := avro.Parse(`{"type":"record","name":"sample_complex_type_512_1","namespace":"test_ken_featurestore.db","fields":[{"name":"embedding","type":["null",{"type":"array","items":["null","long"]}]}]}`)
	if err != nil {
		t.Fatal(err.Error())
	}
	arrayStruct, err := fsmetadata.ConvertAvroSchemaToStruct(arraySchema)
	if err != nil {
		t.Fatal(err.Error())
	}
	arrayComplexFeature := ComplexFeature{Schema: &arraySchema, Struct: &arrayStruct}

	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		fsResp := GetFeatureStoreResponse(t, fsReq)

		// convert data to object in json format
		arrayJson, err := ConvertBinaryToJsonMessage(row[1])
		if err != nil {
			t.Fatalf("Cannot convert to json with error %s ", err)
		}
		arrayPt, err := DeserialiseComplexFeature(t, arrayJson, &arrayComplexFeature) // array
		row[1] = *arrayPt
		if err != nil {
			t.Fatalf("Cannot deserailize feature with error %s ", err)
		}
		// validate
		ValidateResponseWithData(t, &row, &cols, fsResp)
		ValidateResponseMetadata(t, &fsResp.Metadata, fsReq.MetadataRequest, fsName, fvName, fvVersion)
	}
}

func Test_PassedFeatures_Success(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		row[2] = []byte(`"999"`)
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"data1"},
			[]interface{}{[]byte(`"999"`)},
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_PassedFeatures_Join_FeatureNameCollision(t *testing.T) {
	rows, _, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "right_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n2_no_prefix",
			1,
			[]string{"id1"},
			[]interface{}{row[0]},
			[]string{"id1", "ts", "data1", "data2"},
			[]interface{}{[]byte(`1`), []byte(`123`), []byte(`999`), []byte(`245`)},
		)
		// Change the column name because it is conflicted with left fg
		cols[4] = "right_id1"
		cols[5] = "right_ts"
		cols[6] = "right_data1"
		cols[7] = "right_data2"
		// Should fail because "sample_2_1.data1" is string type and the provided type is number.
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.WRONG_DATA_TYPE.GetReason(), http.StatusBadRequest)
	}
}

func Test_PassedFeatures_Join_FeatureNameCollision_NoValidation(t *testing.T) {
	rows, _, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "right_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n2_no_prefix",
			1,
			[]string{"id1"},
			[]interface{}{row[0]},
			[]string{"id1", "ts", "data1", "data2"},
			[]interface{}{[]byte(`1`), []byte(`123`), []byte(`"999"`), []byte(`"000"`)},
		)
		var validatePassedFeatures = false
		fsReq.OptionsRequest = &api.OptionsRequest{ValidatePassedFeatures: &validatePassedFeatures}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		// Set the row to value of passed features
		row[0] = []byte(`1`)
		row[1] = []byte(`123`)
		row[2] = []byte(`"999"`)
		row[3] = []byte(`"000"`)
		row[4] = []byte(`1`)
		row[5] = []byte(`123`)
		row[6] = []byte(`"999"`)
		row[7] = []byte(`"000"`)
		// Change the column name because it is conflicted with left fg
		cols[4] = "right_id1"
		cols[5] = "right_ts"
		cols[6] = "right_data1"
		cols[7] = "right_data2"
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_PassedFeatures_Success_NoValidation(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for ind := range rows {
		var row = rows[ind]
		row[2] = []byte(`"999"`)
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"data1"},
			[]interface{}{[]byte(`"999"`)},
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		var validatePassedFeatures = false
		fsReq.OptionsRequest = &api.OptionsRequest{ValidatePassedFeatures: &validatePassedFeatures}
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_PassedFeatures_Success_AllTypes(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var passedFeatures = []interface{}{
			row[0],                 // id1
			row[1],                 // id2
			[]byte(`"992"`),        // ts
			[]byte(`993`),          // bigint
			[]byte(`"994"`),        // string
			[]byte(`"2022-01-01"`), // date
			[]byte(`true`),         // bool
			[]byte(`1.5`),          // float
			[]byte(`2.5`),          // double
			[]byte(fmt.Sprintf(`"%s"`, base64.StdEncoding.EncodeToString([]byte("EEFF")))), // binary
		}
		copy(row, passedFeatures)
		row[len(passedFeatures)-1] = []byte(`"EEFF"`)
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			2,
			pks,
			*GetPkValues(&row, &pks, &cols),
			cols,
			passedFeatures,
		)
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_PassedFeatures_WrongKey_FeatureNotExist(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		row[2] = []byte("999")
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"invalide_key"},
			[]interface{}{[]byte("999")},
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.FEATURE_NOT_EXIST.GetReason(), http.StatusBadRequest)
	}
}

func Test_PassedFeatures_WrongKey_FeatureNotExist_NoValidation(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	var originalRows = CopyRows(rows)
	for ind := range rows {
		var row = rows[ind]
		var originalRow = originalRows[ind]
		row[2] = []byte("999")
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"invalide_key"},
			[]interface{}{[]byte("999")},
		)
		var validatePassedFeatures = false
		fsReq.OptionsRequest = &api.OptionsRequest{ValidatePassedFeatures: &validatePassedFeatures}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &originalRow, &cols, fsResp)
	}
}

func Test_PassedFeatures_WrongType_NotString(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			2,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"string"},
			[]interface{}{[]byte(`999`)},
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.WRONG_DATA_TYPE.GetReason(), http.StatusBadRequest)
	}
}

func Test_PassedFeatures_WrongType_NotString_NoValidation(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			2,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"string"},
			[]interface{}{[]byte(`999`)},
		)
		var validatePassedFeatures = false
		fsReq.OptionsRequest = &api.OptionsRequest{ValidatePassedFeatures: &validatePassedFeatures}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		// Replace row with value of passed features
		row[4] = []byte("999")
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_PassedFeatures_WrongType_NotNumber(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			2,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"bigint"},
			[]interface{}{[]byte(`"int"`)},
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.WRONG_DATA_TYPE.GetReason(), http.StatusBadRequest)
	}
}

func Test_PassedFeatures_WrongType_NotNumber_NoValidation(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			2,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"bigint"},
			[]interface{}{[]byte(`"int"`)},
		)
		var validatePassedFeatures = false
		fsReq.OptionsRequest = &api.OptionsRequest{ValidatePassedFeatures: &validatePassedFeatures}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		row[3] = []byte(`"int"`)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_PassedFeatures_WrongType_NotBoolean(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			2,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"bool"},
			[]interface{}{[]byte(`"int"`)},
		)
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.WRONG_DATA_TYPE.GetReason(), http.StatusBadRequest)
	}
}

func Test_PassedFeatures_WrongType_NotBoolean_NoValidation(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_3_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_3",
			2,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"bool"},
			[]interface{}{[]byte(`"int"`)},
		)
		var validatePassedFeatures = false
		fsReq.OptionsRequest = &api.OptionsRequest{ValidatePassedFeatures: &validatePassedFeatures}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		row[6] = []byte(`"int"`)
		ValidateResponseWithData(t, &row, &cols, fsResp)
	}
}

func Test_PassedFeatures_LabelShouldFail(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	var exCols = make(map[string]bool)
	exCols["data1"] = true
	var fvName = "sample_1n2_label"
	var fvVersion = 1
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"data1"},
			[]interface{}{[]byte(`300`)},
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		GetFeatureStoreResponseWithDetail(t, fsReq, fsmetadata.FEATURE_NOT_EXIST.GetReason(), http.StatusBadRequest)
	}
}

func Test_PassedFeatures_LabelShouldFail_NoValidation(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	var exCols = make(map[string]bool)
	exCols["data1"] = true
	var fvName = "sample_1n2_label"
	var fvVersion = 1
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"data1"},
			[]interface{}{[]byte(`300`)},
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		var validatePassedFeatures = false
		fsReq.OptionsRequest = &api.OptionsRequest{ValidatePassedFeatures: &validatePassedFeatures}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithDataExcludeCols(t, &row, &cols, &exCols, fsResp)
	}
}

func Test_IncludeDetailedStatus_SingleTable(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB001, "sample_1_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		includeDetailedStatus := true
		fsReq.OptionsRequest = &api.OptionsRequest{IncludeDetailedStatus: &includeDetailedStatus}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
		if fsResp.DetailedStatus == nil {
			t.Fatalf("DetailedStatus should be set")
		}
		if len(fsResp.DetailedStatus) != 1 {
			t.Fatalf("DetailedStatus should have a single element")
		}
		if fsResp.DetailedStatus[0].HttpStatus != http.StatusOK {
			t.Fatalf("HttpStatus should be 200")
		}
		if fsResp.DetailedStatus[0].FeatureGroupId == -1 {
			t.Fatalf("FeatureGroupId should have been parsed correctly from OperationId")
		}
	}
}

func Test_IncludeDetailedStatus_JoinedTable(t *testing.T) {
	rows, pks, cols, err := GetSampleDataWithJoin(testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_2_1", "fg2_")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n2",
			1,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		includeDetailedStatus := true
		fsReq.OptionsRequest = &api.OptionsRequest{IncludeDetailedStatus: &includeDetailedStatus}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
		if fsResp.DetailedStatus == nil {
			t.Fatalf("DetailedStatus should be set")
		}
		if len(fsResp.DetailedStatus) != 2 {
			t.Fatalf("DetailedStatus should have two elements")
		}
		for _, ds := range fsResp.DetailedStatus {
			if ds.HttpStatus != http.StatusOK {
				t.Fatalf("HttpStatus should be 200")
			}
			if ds.FeatureGroupId == -1 {
				t.Fatalf("FeatureGroupId should have been parsed correctly from OperationId")
			}
		}
	}
}

func Test_IncludeDetailedStatus_JoinedTablePartialKey(t *testing.T) {
	var joinKey = make(map[string]string)
	joinKey["id1"] = "bigint"
	rows, _, cols, err := GetNSampleDataWithJoinAndKey(
		2, testdbs.FSDB001, "sample_1_1", testdbs.FSDB001, "sample_3_1", "", joinKey,
		[]string{"id1", "ts", "data1", "data2"}, []string{"id1", "id2", "bigint"})
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	// Exclude the primary key because they are not selected as features
	var exCols = make(map[string]bool)
	exCols["righId1"] = true
	exCols["id2"] = true
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB001,
			"sample_1n3",
			1,
			[]string{"0_id1", "id2"},
			[]interface{}{row[4], row[5]},
			nil,
			nil,
		)
		// Only features from right fg are not null because primary key of the right fg is provided
		for j := range row {
			if j != 6 {
				row[j] = nil
			}
		}
		// Change the column name because it is conflicted with col[0]
		cols[4] = "righId1"
		includeDetailedStatus := true
		fsReq.OptionsRequest = &api.OptionsRequest{IncludeDetailedStatus: &includeDetailedStatus}
		fsResp := GetFeatureStoreResponse(t, fsReq)

		ValidateResponseWithDataExcludeCols(t, &row, &cols, &exCols, fsResp)
		if fsResp.Status != "MISSING" {
			t.Fatalf("Status should be MISSING")
		}
		if fsResp.DetailedStatus == nil {
			t.Fatalf("DetailedStatus should be set")
		}
		if len(fsResp.DetailedStatus) != 2 {
			t.Fatalf("DetailedStatus should have two elements")
		}
		for _, ds := range fsResp.DetailedStatus {
			if ds.FeatureGroupId == -1 {
				t.Fatalf("FeatureGroupId should have been parsed correctly from OperationId")
			}
			if (ds.FeatureGroupId == 2076 && ds.HttpStatus != http.StatusOK) || (ds.FeatureGroupId == 2069 && ds.HttpStatus != http.StatusBadRequest) {
				t.Fatalf("HttpStatus should be 200 or 400")
			}
		}
	}
}

func Test_IncludeDetailedStatus_JoinedTablePartialKeyAndMissingRow(t *testing.T) {
	var fsReq = CreateFeatureStoreRequest(
		testdbs.FSDB001,
		"sample_1n3",
		1,
		[]string{"id1"},
		[]interface{}{[]byte(`"99999"`)},
		nil,
		nil,
	)
	includeDetailedStatus := true
	fsReq.OptionsRequest = &api.OptionsRequest{IncludeDetailedStatus: &includeDetailedStatus}
	fsResp := GetFeatureStoreResponse(t, fsReq)
	if fsResp.Status != "MISSING" {
		t.Fatalf("Status should be MISSING")
	}
	if fsResp.DetailedStatus == nil {
		t.Fatalf("DetailedStatus should be set")
	}
	if len(fsResp.DetailedStatus) != 2 {
		t.Fatalf("DetailedStatus should have two elements")
	}
	for _, ds := range fsResp.DetailedStatus {
		if ds.FeatureGroupId == -1 {
			t.Fatalf("FeatureGroupId should have been parsed correctly from OperationId")
		}
		if (ds.FeatureGroupId == 2069 && ds.HttpStatus != http.StatusNotFound) || (ds.FeatureGroupId == 2076 && ds.HttpStatus != http.StatusBadRequest) {
			t.Fatalf("HttpStatus should be 404 or 400")
		}
	}
}

func Test_GetFeatureVector_Success_ComplexType_With_Schema_Change(t *testing.T) {

	// fsmetadata.DefaultExpiration = 1 * time.Second
	// fsmetadata.CleanupInterval = 1 * time.Second

	doneCh := make(chan int)
	stop := false
	go work(t, &stop, doneCh)

	time.Sleep(2 * time.Second)

	log.Debug("Changing the schema for the test")
	err := testutils.RunQueriesOnMetadataCluster(testdbs.HopsworksUpdateScheme)
	if err != nil {
		t.Fatalf("failed to change schema. Error: %v", err)
	}
	log.Debug("Changed the schema for the test")

	time.Sleep(2 * time.Second)
	stop = true

	<-doneCh
}

func work(t *testing.T, stop *bool, done chan int) {
	defer func() { done <- 1 }()
	for !*stop {
		Test_GetFeatureVector_Success_ComplexType_ST(t)
	}
}

// test caps proj name FSDB003
func Test_CAPS_Proj_Name(t *testing.T) {
	var fsName = testdbs.FSDB003
	var fvName = "caps"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleData(fsName, "caps_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		fsResp := GetFeatureStoreResponse(t, fsReq)
		ValidateResponseWithData(t, &row, &cols, fsResp)
		ValidateResponseMetadata(t, &fsResp.Metadata, fsReq.MetadataRequest, fsName, fvName, fvVersion)
	}
}

// test reading a complex feature in project FSDB003
func Test_GetFeatureVector_Success_ComplexType_CAPS(t *testing.T) {
	var fsName = testdbs.FSDB003
	var fvName = "complex_example"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleData(fsName, "complex_example_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	// Map
	mapSchema, err := avro.Parse(`{"type":"record","name":"complex_example_1","namespace":"caps_featurestore.db","fields":[{"name":"struct","type":["null",{"type":"record","name":"r854762204","namespace":"struct","fields":[{"name":"int1","type":["null","long"]},{"name":"int2","type":["null","long"]}]}]}]}`)
	if err != nil {
		t.Fatal(err.Error())
	}
	mapStruct, err := fsmetadata.ConvertAvroSchemaToStruct(mapSchema)
	if err != nil {
		t.Fatal(err.Error())
	}
	mapComplexFeature := ComplexFeature{Schema: &mapSchema, Struct: &mapStruct}

	// Array
	arraySchema, err := avro.Parse(`{"type":"record","name":"complex_example_1","namespace":"caps_featurestore.db","fields":[{"name":"array","type":["null",{"type":"array","items":["null","long"]}]}]}`)
	if err != nil {
		t.Fatal(err.Error())
	}
	arrayStruct, err := fsmetadata.ConvertAvroSchemaToStruct(arraySchema)
	if err != nil {
		t.Fatal(err.Error())
	}
	arrayComplexFeature := ComplexFeature{Schema: &arraySchema, Struct: &arrayStruct}

	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)
		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		fsResp := GetFeatureStoreResponse(t, fsReq)

		// convert data to object in json format
		arrayJson, err := ConvertBinaryToJsonMessage(row[2])
		if err != nil {
			t.Fatalf("Cannot convert to json with error %s ", err)
		}
		arrayPt, err := DeserialiseComplexFeature(t, arrayJson, &arrayComplexFeature) // array
		row[2] = *arrayPt
		if err != nil {
			t.Fatalf("Cannot deserailize feature with error %s ", err)
		}
		// convert data to object in json format
		mapJson, err := ConvertBinaryToJsonMessage(row[3])
		if err != nil {
			t.Fatalf("Cannot convert to json with error %s ", err)
		}
		mapPt, err := DeserialiseComplexFeature(t, mapJson, &mapComplexFeature) // map
		row[3] = *mapPt
		if err != nil {
			t.Fatalf("Cannot deserailize feature with error %s ", err)
		}
		// validate
		ValidateResponseWithData(t, &row, &cols, fsResp)
		ValidateResponseMetadata(t, &fsResp.Metadata, fsReq.MetadataRequest, fsName, fvName, fvVersion)
	}
}

func Test_GetSpineFeatureVector_WithMetadata_Passed_Spine(t *testing.T) {
	var fsName = testdbs.FSDB004
	var fvName = "fv_spine_group"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleData(fsName, "fg1_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			[]string{"f1"},
			[]interface{}{[]byte(` { "key1": "value1", "key2": "value2", "key3": "value3" } `)},
		)

		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		includeDetailedStatus := true
		fsReq.OptionsRequest = &api.OptionsRequest{IncludeDetailedStatus: &includeDetailedStatus}

		fsResp := GetFeatureStoreResponse(t, fsReq)

		var exCols = make(map[string]bool)
		exCols["ts"] = true
		exCols["col2"] = true
		ValidateResponseWithDataExcludeColsWithStatusCheck(t, &row, &cols, &exCols, fsResp, true) // Spine FG always return MISSING status
		ValidateResponseMetadataExCol(t, &fsResp.Metadata, fsReq.MetadataRequest, &exCols, testdbs.FSDB004, fvName, fvVersion)
		if fsResp.Status != "MISSING" {
			t.Fatalf("Status should be MISSING")
		}
	}
}

func Test_GetSpineFeatureVector_WithMetadata_Missing_Spine(t *testing.T) {
	var fsName = testdbs.FSDB004
	var fvName = "fv_spine_group"
	var fvVersion = 1
	rows, pks, cols, err := GetSampleData(fsName, "fg1_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}
	for _, row := range rows {
		var fsReq = CreateFeatureStoreRequest(
			fsName,
			fvName,
			fvVersion,
			pks,
			*GetPkValues(&row, &pks, &cols),
			nil,
			nil,
		)

		fsReq.MetadataRequest = &api.MetadataRequest{FeatureName: true, FeatureType: true}
		includeDetailedStatus := true
		fsReq.OptionsRequest = &api.OptionsRequest{IncludeDetailedStatus: &includeDetailedStatus}

		fsResp := GetFeatureStoreResponse(t, fsReq)
		if fsResp.Status != "MISSING" {
			t.Fatalf("Status should be MISSING")
		}
	}
}

/*
if FG is not found in RonDB then the status is set to missing even if the
feature is provided as "passed feature"
*/
func Test_GetFeatureVector_PrimaryKeyNoMatch_PassedFeature(t *testing.T) {
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")

	if err != nil {
		t.Fatalf("Cannot get sample data with error %s ", err)
	}

	for _, row := range rows {
		var pkValues = *GetPkValues(&row, &pks, &cols)
		for i := range pkValues {
			pkv := []byte(strconv.Itoa(9876543 + i))
			pkValues[i] = pkv
			row[0] = pkv
			row[1] = "2022-01-09"
			row[2] = "NA2"
			row[3] = "NA3"
		}
		var fsReq = CreateFeatureStoreRequest(
			testdbs.FSDB002,
			"sample_2",
			1,
			pks,
			pkValues,
			[]string{"ts", "data1", "data2"},
			[]interface{}{[]byte(`"2022-01-09"`), []byte(`"NA2"`), []byte(`"NA3"`)},
		)
		fsResp := GetFeatureStoreResponseWithDetail(t, fsReq, "", http.StatusOK)
		if fsResp.Status != "MISSING" {
			t.Fatalf("Status should be MISSING")
		}
	}
}

func Test_GetFeatureVector_EventDelete_And_Reinsert(t *testing.T) {
	// Step 1: Verify the query works before deletion
	rows, pks, cols, err := GetSampleData(testdbs.FSDB002, "sample_2_1")
	if err != nil {
		t.Fatalf("Cannot get sample data with error %s", err)
	}
	if len(rows) == 0 {
		t.Fatalf("No sample data found")
	}

	row := rows[0]
	fsReq := CreateFeatureStoreRequest(
		testdbs.FSDB002,
		"sample_2",
		1,
		pks,
		*GetPkValues(&row, &pks, &cols),
		nil,
		nil,
	)

	// Query should succeed initially
	GetFeatureStoreResponseWithDetail(t, fsReq, "", http.StatusOK)

	// Step 2: Connect to MySQL and delete the feature_view row with FK checks disabled
	db, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatalf("Cannot connect to MySQL: %s", err)
	}
	defer db.Close()

	// Get the feature_view row details for re-insert
	var fvID int
	var fvName string
	var fsID int
	var creator int
	var version int
	err = db.QueryRow(
		"SELECT id, name, feature_store_id, creator, version FROM hopsworks.feature_view " +
			"WHERE feature_store_id = (SELECT id FROM hopsworks.feature_store WHERE name = ?) " +
			"AND name = ? AND version = ?",
		testdbs.FSDB002, "sample_2", 1,
	).Scan(&fvID, &fvName, &fsID, &creator, &version)
	if err != nil {
		t.Fatalf("Cannot get feature_view row: %s", err)
	}
	t.Logf("Feature view id=%d, name=%s, fs_id=%d, creator=%d, version=%d",
		fvID, fvName, fsID, creator, version)

	// Disable FK checks and delete the feature_view row
	_, err = db.Exec("SET FOREIGN_KEY_CHECKS=0")
	if err != nil {
		t.Fatalf("Cannot disable FK checks: %s", err)
	}
	_, err = db.Exec("DELETE FROM hopsworks.feature_view WHERE id = ?", fvID)
	if err != nil {
		t.Fatalf("Cannot delete feature_view row: %s", err)
	}
	_, err = db.Exec("SET FOREIGN_KEY_CHECKS=1")
	if err != nil {
		t.Fatalf("Cannot enable FK checks: %s", err)
	}
	t.Log("Deleted feature_view row, waiting for event watcher to detect...")

	// Ensure the row is restored even if the test fails after deletion.
	defer func() {
		db.Exec("SET FOREIGN_KEY_CHECKS=0")
		db.Exec(
			"INSERT IGNORE INTO hopsworks.feature_view (id, name, feature_store_id, creator, version) "+
				"VALUES (?, ?, ?, ?, ?)",
			fvID, fvName, fsID, creator, version,
		)
		db.Exec("SET FOREIGN_KEY_CHECKS=1")
	}()

	// Step 3: Wait for event watcher to detect the DELETE and evict the cache entry
	time.Sleep(5 * time.Second)

	// Step 4: Query should now fail because the FV metadata is evicted
	GetFeatureStoreResponseWithDetail(t, fsReq,
		fsmetadata.FV_NOT_EXIST.GetReason(), http.StatusBadRequest)
	t.Log("Query correctly failed after feature_view deletion")

	// Step 5: Re-insert the feature_view row with FK checks disabled
	_, err = db.Exec("SET FOREIGN_KEY_CHECKS=0")
	if err != nil {
		t.Fatalf("Cannot disable FK checks: %s", err)
	}
	_, err = db.Exec(
		"INSERT INTO hopsworks.feature_view (id, name, feature_store_id, creator, version) "+
			"VALUES (?, ?, ?, ?, ?)",
		fvID, fvName, fsID, creator, version,
	)
	if err != nil {
		t.Fatalf("Cannot re-insert feature_view row: %s", err)
	}
	_, err = db.Exec("SET FOREIGN_KEY_CHECKS=1")
	if err != nil {
		t.Fatalf("Cannot enable FK checks: %s", err)
	}
	t.Log("Re-inserted feature_view row, waiting for event watcher to detect...")

	// Step 6: Wait for event watcher to detect the INSERT and reload the cache entry
	time.Sleep(5 * time.Second)

	// Step 7: Query should succeed again
	GetFeatureStoreResponseWithDetail(t, fsReq, "", http.StatusOK)
	t.Log("Query correctly succeeded after feature_view re-insertion")
}
