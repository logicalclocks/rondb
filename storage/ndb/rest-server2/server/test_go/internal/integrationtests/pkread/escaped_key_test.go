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

package pkread

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/pkg/api"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

// RONDB-1171: a string key sent with JSON \uXXXX escapes reads the same
// row as the same key sent as raw UTF-8. The MySQL comparison cannot check
// this case, since it puts the filter text into SQL, where \u is not an
// escape; the two REST responses are compared instead.
func TestDataTypesEscapedUnicodePk(t *testing.T) {
	if !config.GetAll().REST.Enable {
		t.Skip("Skipping test as it requires REST and REST Interface is disabled")
	}
	client := testutils.SetupHttpClient(t)
	key := "这是一个测验"
	var escaped strings.Builder
	escaped.WriteByte('"')
	for _, r := range key {
		fmt.Fprintf(&escaped, "\\u%04x", r)
	}
	escaped.WriteByte('"')

	rawBody := pkReadBody(t, strconv.Quote(key))
	escapedBody := pkReadBody(t, escaped.String())
	if strings.Contains(escapedBody, key) || !strings.Contains(escapedBody, "\\u") {
		t.Fatalf("escaped request does not carry the escapes: %s", escapedBody)
	}

	// CHAR, VARCHAR and LONGVARCHAR keys; the binary tables take base64.
	for _, db := range []string{testdbs.DB012, testdbs.DB014, testdbs.DB015} {
		url := testutils.NewPKReadURL(db, "table1")
		_, rawResp := testclient.SendHttpRequestWithClient(
			t, client, config.PK_HTTP_VERB, url, rawBody, "", http.StatusOK)
		_, escapedResp := testclient.SendHttpRequestWithClient(
			t, client, config.PK_HTTP_VERB, url, escapedBody, "", http.StatusOK)
		if string(rawResp) != string(escapedResp) {
			t.Fatalf("%s: escaped key read %s, raw key read %s", db, escapedResp, rawResp)
		}
	}
}

// A pk-read body filtering id0 on keyJSON, a JSON string token sent as is.
func pkReadBody(t *testing.T, keyJSON string) string {
	t.Helper()
	column := "id0"
	value := json.RawMessage(keyJSON)
	body, err := json.Marshal(api.PKReadBody{
		Filters:     &[]api.Filter{{Column: &column, Value: &value}},
		ReadColumns: testclient.NewReadColumns("col", 1),
	})
	if err != nil {
		t.Fatalf("Failed to marshall test request %v", err)
	}
	return string(body)
}
