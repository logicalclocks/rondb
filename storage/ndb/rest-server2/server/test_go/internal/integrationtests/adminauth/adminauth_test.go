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

package adminauth

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

const cleanupStmts = `
DELETE FROM hopsworks.api_key_scope WHERE api_key IN (88901, 88902, 88903);
DELETE FROM hopsworks.api_key WHERE id IN (88901, 88902, 88903);
DELETE FROM hopsworks.user_group WHERE uid IN (100000, 100001);
DELETE FROM hopsworks.bbc_group WHERE gid IN (1005, 1006);
`

// The groups, with the ids they have in Hopsworks. usera (100000) is an
// administrator, userb (100001) is not.
const groupStmts = `
INSERT INTO hopsworks.bbc_group (group_name, group_desc, gid) VALUES
  ('HOPS_ADMIN', 'System administrator', 1005),
  ('HOPS_USER', 'Registered users in the system', 1006);
INSERT INTO hopsworks.user_group (uid, gid) VALUES
  (100000, 1005), (100000, 1006), (100001, 1006);
`

// addKey creates an API key with the given scopes and returns it. The prefix
// is random because the server remembers a deleted prefix as invalid for a
// few seconds, which would fail a second run. The secret is that of the main
// test key.
func addKey(t *testing.T, id int, userID int, scopes ...string) string {
	t.Helper()
	prefix := "ADMN" + testutils.RandString(12) // must be 16 characters
	stmts := fmt.Sprintf(`
INSERT INTO hopsworks.api_key
  (id, prefix, secret, salt, created, modified, name, user_id, reserved)
  SELECT %d, '%s', secret, salt, created, modified, 'adminauth_%d', %d, 0
  FROM hopsworks.api_key WHERE id = 1;
`, id, prefix, id, userID)
	for _, scope := range scopes {
		stmts += fmt.Sprintf(
			"INSERT INTO hopsworks.api_key_scope (api_key, scope) VALUES (%d, '%s');\n",
			id, scope)
	}
	run(t, stmts)
	return prefix + "." + testdbs.HopsworksAPIKey_SECRET
}

func run(t *testing.T, stmts string) {
	t.Helper()
	if err := testutils.RunQueriesOnMetadataCluster(stmts); err != nil {
		t.Fatal(err)
	}
}

func send(t *testing.T, apiKey, method, path, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, testutils.NewAdminURL(path),
		strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if apiKey != "" {
		req.Header.Set(config.API_KEY_NAME, apiKey)
	}
	resp, err := testutils.SetupHttpClient(t).Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return resp.StatusCode, string(respBody)
}

// The ttl-purge and slow-scans endpoints act on, and name, the databases and
// tables of all projects, so they take only a key with the ADMIN scope whose
// owner is in the HOPS_ADMIN group. Any valid key used to be able to turn the
// purge off, and the other endpoints took no key at all.
//
// Reading ttl-purge is the exception: Hopsworks does it without a key, so it
// needs an admin key only with .TTLPurge.ReadRequiresAuth. The suite runs this
// test against a server with the setting and one without it.
func TestRequiresAdminKey(t *testing.T) {
	conf := config.GetAll()
	if !conf.REST.Enable || !conf.Security.APIKey.UseHopsworksAPIKeys {
		t.Skip("needs the REST server with API keys")
	}
	run(t, cleanupStmts)
	t.Cleanup(func() { run(t, cleanupStmts) })
	run(t, groupStmts)
	adminKey := addKey(t, 88901, 100000, "ADMIN", "PROJECT")
	otherScopeKey := addKey(t, 88902, 100000, "DATASET_VIEW", "JOB", "PROJECT")
	nonAdminKey := addKey(t, 88903, 100001, "ADMIN")

	const noTable = "ttl-purge/tables/no_such_db/no_such_table"
	requests := []struct {
		method, path, body string
		adminStatus        int
	}{
		{http.MethodGet, "ttl-purge", "", http.StatusOK},
		{http.MethodGet, "ttl-purge/config", "", http.StatusOK},
		{http.MethodGet, "ttl-purge/status", "", http.StatusOK},
		{http.MethodGet, "ttl-purge/metrics", "", http.StatusOK},
		{http.MethodGet, "ttl-purge/tables", "", http.StatusOK},
		{http.MethodGet, noTable, "", http.StatusNotFound},
		{http.MethodPut, "ttl-purge/config", `{"max_batch_size": 51}`, http.StatusOK},
		{http.MethodGet, "slow-scans", "", http.StatusOK},
		{http.MethodDelete, "slow-scans", "", http.StatusOK},
	}

	_, before := send(t, adminKey, http.MethodGet, "ttl-purge/config", "")

	// In the answer to a key that is valid, but not an admin key
	const notAdmin = "not authorized for cluster administration"
	for _, key := range []struct {
		name, apiKey string
		status       int
		message      string
	}{
		{"no key", "", http.StatusBadRequest, "the apikey is nil"},
		{"unknown key", strings.Repeat("X", 16) + "." + strings.Repeat("x", 64),
			http.StatusUnauthorized, ""},
		{"key without scopes", testutils.HOPSWORKS_TEST_API_KEY,
			http.StatusUnauthorized, notAdmin},
		{"admin's key without the ADMIN scope", otherScopeKey,
			http.StatusUnauthorized, notAdmin},
		{"ADMIN scope, owner not an admin", nonAdminKey,
			http.StatusUnauthorized, notAdmin},
	} {
		for _, r := range requests {
			wantStatus, wantMessage := key.status, key.message
			if !conf.TTLPurge.ReadRequiresAuth && r.method == http.MethodGet &&
				strings.HasPrefix(r.path, "ttl-purge") {
				// Open to all, and the key is not looked at
				wantStatus, wantMessage = r.adminStatus, ""
			}
			status, body := send(t, key.apiKey, r.method, r.path, r.body)
			if status != wantStatus || !strings.Contains(body, wantMessage) {
				t.Errorf("%s: %s %q: status %d, want %d with %q; body: %s",
					key.name, r.method, r.path, status, wantStatus,
					wantMessage, body)
			}
		}
	}

	if _, after := send(t, adminKey, http.MethodGet, "ttl-purge/config", ""); after != before {
		t.Errorf("a rejected request changed the configuration from %s to %s",
			before, after)
	}

	for _, r := range requests {
		status, body := send(t, adminKey, r.method, r.path, r.body)
		if status != r.adminStatus {
			t.Errorf("admin key: %s %q: status %d, want %d; body: %s",
				r.method, r.path, status, r.adminStatus, body)
		}
	}
	// Back to the default
	send(t, adminKey, http.MethodPut, "ttl-purge/config", `{"max_batch_size": 50}`)

	// The scope and the group are not cached: revoking either applies to the
	// next request
	run(t, `DELETE FROM hopsworks.user_group WHERE uid = 100000 AND gid = 1005;`)
	if status, body := send(t, adminKey, http.MethodGet, "slow-scans", ""); status != http.StatusUnauthorized {
		t.Errorf("owner no longer an admin: status %d, want %d; body: %s",
			status, http.StatusUnauthorized, body)
	}
	run(t, `INSERT INTO hopsworks.user_group (uid, gid) VALUES (100000, 1005);`)
	run(t, `DELETE FROM hopsworks.api_key_scope WHERE api_key = 88901 AND scope = 'ADMIN';`)
	if status, body := send(t, adminKey, http.MethodGet, "slow-scans", ""); status != http.StatusUnauthorized {
		t.Errorf("ADMIN scope revoked: status %d, want %d; body: %s",
			status, http.StatusUnauthorized, body)
	}
}
