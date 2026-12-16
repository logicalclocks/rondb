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
	"net/http"
	"strings"
	"testing"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
)

// RONDB-1152 for /feature_store_scan: a parse error message quotes the
// request from the error onwards, and each REST thread parses in one reused
// buffer. The controller copied the request without the terminator that
// JSONParser::copy_request() writes, so the quote ran on into the bytes of an
// earlier, longer request (see batchpkread's
// TestParseErrorQuotesOnlyThisRequest). One keep-alive client sends both
// requests, so the same thread parses both in the same buffer.
func TestScanParseErrorQuotesOnlyThisRequest(t *testing.T) {
	const marker = "EARLIER_REQUEST_BYTES_"
	client := testutils.SetupHttpClient(t)
	url := testutils.NewFeatureStoreScanURL()

	// Long and rejected while parsing, since it has no featureStoreName: it
	// only has to fill the buffer.
	long := `{"filler":"` + strings.Repeat(marker, 200) + `"}`
	testclient.SendHttpRequestWithClient(t, client,
		config.FEATURE_STORE_HTTP_VERB, url, long, "", http.StatusBadRequest)

	for name, body := range map[string]string{
		// Rejected in iterate(), before there is a document of this request.
		"truncated": `{"featureStoreName":"fsdb002","featureViewName":"sample`,
		// Rejected in the document, so the message has a location to quote.
		"wrong type": `{"featureStoreName":1}`,
	} {
		_, resp := testclient.SendHttpRequestWithClient(t, client,
			config.FEATURE_STORE_HTTP_VERB, url, body, "", http.StatusBadRequest)
		if strings.Contains(string(resp), marker) {
			t.Errorf("%s: the error message quotes an earlier request: %.300s",
				name, resp)
		}
	}
}
