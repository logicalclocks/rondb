/*
 * Copyright (C) 2026, 2026 Hopsworks AB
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

package batchwrite

import (
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"hopsworks.ai/rdrs2/internal/config"
	"hopsworks.ai/rdrs2/internal/integrationtests/testclient"
	"hopsworks.ai/rdrs2/internal/testutils"
	"hopsworks.ai/rdrs2/resources/testdbs"
)

// whileDeletesFail runs batch while every delete in the data nodes fails with
// error 1218, a temporary error, for the time given. It needs data nodes with
// error inserts, and the management client, which MTR sets in NDB_MGM.
func whileDeletesFail(t *testing.T, duration time.Duration, batch func()) {
	t.Helper()
	mgm := strings.Fields(os.Getenv("NDB_MGM"))
	if len(mgm) == 0 {
		t.Skip("NDB_MGM is not set")
	}
	run := func(command string) (string, error) {
		out, err := exec.Command(mgm[0], append(mgm[1:len(mgm):len(mgm)], "-e", command)...).CombinedOutput()
		return string(out), err
	}
	if help, err := run("help"); err != nil {
		t.Fatalf("%s: %v", help, err)
	} else if !strings.Contains(help, "debug compiled") {
		t.Skip("the data nodes have no error inserts")
	}
	if out, err := run("all error 5103"); err != nil {
		t.Fatalf("%s: %v", out, err)
	}
	cleared := make(chan struct{})
	go func() {
		defer close(cleared)
		time.Sleep(duration)
		if out, err := run("all error 0"); err != nil {
			t.Errorf("%s: %v", out, err)
		}
	}()
	defer func() { <-cleared }()
	batch()
}

// RONDB-1205: the pauses between retries add up to at most 1 + 2 + 4 seconds
// for the request, not for each round of 256 operations in it.
func TestBatchHasOneRetryBudget(t *testing.T) {
	const table = "retry_budget"
	createStored(t, table, "id INT NOT NULL PRIMARY KEY, v INT NOT NULL")
	whileDeletesFail(t, 10*time.Second, func() {
		start := time.Now()
		testclient.SendHttpRequest(t, config.BATCH_DELETE_HTTP_VERB, testutils.NewBatchDeleteURL(),
			storedOpsBody(t, batchOf(table, config.PK_DELETE_OPERATION, 600, nil)...),
			"code: 1218", http.StatusInternalServerError)
		if elapsed := time.Since(start); elapsed > 10*time.Second {
			t.Errorf("the batch gave up after %v, want 7 seconds", elapsed)
		}
	})
}

// A batch with a BLOB or TEXT column runs in one transaction. When a row gets
// a temporary error, nothing is committed and the whole batch runs again.
func TestBatchInOneTransactionRunsAgain(t *testing.T) {
	const table = "one_transaction"
	createStored(t, table, "id INT NOT NULL PRIMARY KEY, v TEXT")
	mysql, err := testutils.CreateMySQLConnectionDataCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer mysql.Close()
	mustStore(t, batchOf(table, config.PK_INSERT_OPERATION, 3, [][2]any{{"v", "seven"}})...)
	whileDeletesFail(t, 2*time.Second, func() {
		for i, code := range sendStoredOps(t, config.BATCH_DELETE_HTTP_VERB, testutils.NewBatchDeleteURL(),
			batchOf(table, config.PK_DELETE_OPERATION, 3, nil)...) {
			if code != http.StatusOK {
				t.Errorf("the delete of row %d is answered with %d", i+1, code)
			}
		}
	})
	if n := countRows(t, mysql, testdbs.DB004+"."+table); n != 0 {
		t.Errorf("%d rows after the deletes, want 0", n)
	}
}
