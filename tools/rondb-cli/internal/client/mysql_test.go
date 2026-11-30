/*
   Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is designed to work with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have either included with
   the program or referenced in the documentation.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

package client

import (
	"net/url"
	"strings"
	"testing"
)

// The data source name: the connection target, and after it the TLS
// configuration and the session variables as parameters, which the driver
// sets on every connection it opens.
func TestMySQLDSN(t *testing.T) {
	opts := MySQLOptions{Host: "db", Port: 3307, User: "tester", Password: "pw", Database: "tpch"}
	if dsn := opts.dsn(); dsn != "tester:pw@tcp(db:3307)/tpch" {
		t.Errorf("plain options give %q", dsn)
	}
	opts.Database = ""
	if dsn := opts.dsn(); dsn != "tester:pw@tcp(db:3307)/" {
		t.Errorf("options without a database give %q", dsn)
	}

	opts.TLS = true
	if dsn := opts.dsn(); dsn != "tester:pw@tcp(db:3307)/?tls=custom" {
		t.Errorf("TLS options give %q", dsn)
	}

	opts.Session = map[string]string{"ndb_join_pushdown_aggregate": "OFF", "sql_mode": "'ANSI,TRADITIONAL'"}
	target, query, found := strings.Cut(opts.dsn(), "?")
	params, err := url.ParseQuery(query)
	if !found || target != "tester:pw@tcp(db:3307)/" || err != nil || len(params) != 3 ||
		params.Get("tls") != "custom" || params.Get("ndb_join_pushdown_aggregate") != "OFF" ||
		params.Get("sql_mode") != "'ANSI,TRADITIONAL'" {
		t.Errorf("options with session variables give %q", opts.dsn())
	}
}
