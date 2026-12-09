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

package shell

// The registry of .bench_tpch: the 22 TPC-H queries, what RonSQL runs of
// each, and what it lacks for the rest (tpch_bench.go has the command).
//
// How the RonSQL forms are written.  RonSQL has no join optimizer: the
// FROM table is the root (scanned, or bounded through an index by its own
// WHERE conjuncts) and each JOIN is a primary key lookup, a unique key
// lookup or an ordered-index prefix scan from an earlier table, in the
// order written.  Comma joins (RONDB-1167) take the same order: each comma
// table joins, through its WHERE equalities, at the first point in FROM
// order where a table it joins to is placed.  The aggregation runs on the
// last table and reads only that table and the tables on its chain up to
// the root; RonSQL hangs the primary key lookups of a star below that
// chain (star_schema_chain_plan.md, Phase 1a), but not below a scan.  So
// every form:
//   - starts at the table whose filter leaves the fewest rows,
//   - puts every table the aggregation reads on one chain, and
//   - puts a filter before the joins it should save.
//
// Where the entries come from.  They were derived by reading the grammar
// (RonSQLParser.y), the preparer and the planner in November 2026, and
// had not been run when they were written.  In December 2026 they were
// brought up to RONDB-1167 (comma joins, DATE literals and INTERVAL,
// BETWEEN, SUBSTRING, derived tables, NOT EXISTS as an anti-join, ON
// filters): Q1, Q3, Q5 and Q22 run the official text, Q13 runs it with
// its ON equality turned around, and Q9's rewrite had the official FROM
// clause.  RONDB-1124 (an aggregate over an expression as a CTE output, a
// scalar subquery that reads a CTE, a comparison between the outputs of
// two CTEs) gave Q2, Q10, Q11, Q14 and Q17 their rewritten forms and Q15
// its original one, EXTRACT(YEAR FROM d) as a GROUP BY key gave Q7, Q8
// and Q9 rewrites with a row for each year, and arithmetic over
// aggregates in the SELECT list gave Q8 its quotient and Q19 its one sum.
// A derived table that selects EXTRACT and arithmetic over columns is
// merged into its query since then too, and Q8 and Q9 run the official
// text.  Each form was run before it was entered.
// .bench_tpch check and
// .bench_tpch verify test them against a cluster; a statement that fails
// there is a finding about this registry or about RonSQL, and Note says
// which shapes no MTR test covered.
//
// The literals are the TPC-H validation values.  .load_tpch fills the
// tables by the TPC-H data rules (tpch.go), so they select what they
// select on dbgen data; Q11's fraction 0.0001 is the value for scale
// factor 1.

import "strings"

// tpchFeature is something the official TPC-H text uses and RonSQL does
// not have.  Spelling features only change how a query is written (the
// original forms work around them); the others keep a query from running
// in its original form.
type tpchFeature struct {
	Key      string
	Text     string
	Spelling bool
}

var tpchFeatures = []tpchFeature{
	// What keeps a query from running in its original form.
	{Key: "select-arith",
		Text: "Arithmetic over an aggregate in the SELECT list of a subquery: (SELECT 0.5 * SUM(x) ...), (SELECT 0.2 * " +
			"AVG(y) ...). The main query computes it: 100.00 * SUM(a) / SUM(b), SUM(x) / 7.0"},
	{Key: "subquery-cap",
		Text: "IN / EXISTS / correlated subqueries that return more than 1000 rows: the result is put into the " +
			"outer query as a list of constants. NOT EXISTS runs as an anti-join when the query aggregates over " +
			"one table and the correlation is the leading part of an ordered index of the inner table; EXISTS " +
			"has no semi-join"},
	{Key: "subquery-correlation",
		Text: "Correlated subqueries with a join inside, with more than one correlation, with a correlation other than equality, or with arithmetic on the result"},
	{Key: "subquery-joined",
		Text: "A subquery condition on a column of a joined table (only the first table in FROM can have one)"},
	{Key: "or-across-tables",
		Text: "A WHERE disjunction of AND groups that reads two tables: (a.x = 1 AND b.y = 2) OR (a.x = 2 AND b.y = 1)"},
	{Key: "case-shape",
		Text: "LIKE, NOT and nested AND / OR in a CASE condition"},
	{Key: "count-distinct",
		Text: "COUNT(DISTINCT col)"},
	{Key: "fanout-agg",
		Text: "Aggregation that reads columns of sibling join branches (the tables it reads must lie on one chain)"},

	// Spelling the original forms write another way.
	{Key: "comma-join", Spelling: true,
		Text: "Comma joins written as JOIN ... ON, in the order to join: RonSQL has no join optimizer and joins " +
			"from the first table in FROM in the order written, a comma join too"},
	{Key: "on-order", Spelling: true,
		Text: "A qualified ON equality names the joined table's column first: ON o.o_custkey = c.c_custkey"},
	{Key: "const-arith", Spelling: true,
		Text: "Arithmetic on constants in WHERE (0.06 - 0.01): the value is written out"},
	{Key: "not-infix", Spelling: true,
		Text: "x NOT IN (...): NOT before IN is a syntax error (x NOT LIKE y parses)"},
	{Key: "alias-as", Spelling: true,
		Text: "A table alias without AS (nation n1): written as nation AS n1"},
	{Key: "keyword-alias", Spelling: true,
		Text: "An alias that is a MySQL keyword (value): backtick-quoted, as RonSQL takes no MySQL keyword as a plain identifier"},
	{Key: "subquery-factor", Spelling: true,
		Text: "Arithmetic on the aggregate inside a scalar subquery (SELECT SUM(x) * 0.0001): the factor moves out to the comparison"},
	{Key: "view", Spelling: true,
		Text: "CREATE VIEW (Q15): written as a CTE"},
}

func tpchFeatureText(key string) string {
	for _, f := range tpchFeatures {
		if f.Key == key {
			return f.Text
		}
	}
	return key
}

// tpchIndex is a secondary index beyond the .load_tpch DDL.  A required
// index is one a RonSQL form joins through (without it RonSQL refuses the
// statement); the others only let a filter bound the join's index scan.
//
// TPC-H clause 1.5.7 allows an index on one primary key, one foreign key
// (clauses 1.4.2.2 and 1.4.2.3) or one date column, and no index that
// combines two of them.  Every index of tpchExtraIndexes is one of these;
// tpchIndexesOutsideRules has what is not, and Outside says why not.
type tpchIndex struct {
	Name     string
	Table    string
	Columns  string // as in CREATE INDEX
	Why      string
	Required bool
	Outside  string
}

func (x tpchIndex) columnList() []string {
	var cols []string
	for _, c := range strings.Split(x.Columns, ",") {
		if c = strings.ToLower(strings.TrimSpace(c)); c != "" {
			cols = append(cols, c)
		}
	}
	return cols
}

var tpchExtraIndexes = []tpchIndex{
	{Name: "idx_lineitem_partkey_suppkey", Table: "lineitem", Columns: "l_partkey, l_suppkey", Required: true,
		Why: "joining lineitem from part (Q9, Q17, Q19, Q20)"},
	{Name: "idx_partsupp_suppkey", Table: "partsupp", Columns: "ps_suppkey", Required: true,
		Why: "joining partsupp from supplier (Q11 rewritten)"},
	{Name: "idx_nation_regionkey", Table: "nation", Columns: "n_regionkey", Required: true,
		Why: "joining nation from region (Q5 rewritten, Q8)"},
	{Name: "idx_lineitem_receiptdate", Table: "lineitem", Columns: "l_receiptdate",
		Why: "the receipt-date range of Q12 as an index range instead of a scan of lineitem"},
}

// tpchIndexesOutsideRules are indexes that help a query and that TPC-H
// clause 1.5.7 does not allow.  .bench_tpch indexes creates them only when
// asked to (tpchOutsideFlag), to show what they give; no form lists one.
// RonSQL and the MySQL server use an index that is there, so a database
// that has one runs other plans than a run by the rules, and a run says so
// (tpchWarnIndexesOutsideRules).
var tpchIndexesOutsideRules = []tpchIndex{
	{Name: "idx_orders_custkey_orderdate", Table: "orders", Columns: "o_custkey, o_orderdate",
		Why:     "the order-date range as an index bound when orders is joined from customer (Q3, Q5, Q8, Q10)",
		Outside: "a foreign key and a date column in one index, which TPC-H clause 1.5.7 does not allow"},
}

var tpchQueries = []tpchQuery{
	{
		Num:   1,
		Title: "Pricing summary report",
		Note: "RonSQL has no selectivity estimate: any index bound wins over a table scan, so the original form reads " +
			"98.7% of lineitem through idx_lineitem_shipdate. The rewritten form asks for the table scan.",
		Official: `SELECT l_returnflag, l_linestatus,
       SUM(l_quantity) AS sum_qty,
       SUM(l_extendedprice) AS sum_base_price,
       SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
       SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
       AVG(l_quantity) AS avg_qty,
       AVG(l_extendedprice) AS avg_price,
       AVG(l_discount) AS avg_disc,
       COUNT(*) AS count_order
FROM lineitem
WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus;`,
		Original: `SELECT l_returnflag, l_linestatus,
       SUM(l_quantity) AS sum_qty,
       SUM(l_extendedprice) AS sum_base_price,
       SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
       SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
       AVG(l_quantity) AS avg_qty,
       AVG(l_extendedprice) AS avg_price,
       AVG(l_discount) AS avg_disc,
       COUNT(*) AS count_order
FROM lineitem
WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus;`,
		Rewritten: `SELECT l_returnflag, l_linestatus,
       SUM(l_quantity) AS sum_qty,
       SUM(l_extendedprice) AS sum_base_price,
       SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
       SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
       AVG(l_quantity) AS avg_qty,
       AVG(l_extendedprice) AS avg_price,
       AVG(l_discount) AS avg_disc,
       COUNT(*) AS count_order
FROM lineitem USE INDEX ()
WHERE l_shipdate <= '1998-09-02'
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus;`,
	},
	{
		Num:   2,
		Title: "Minimum cost supplier",
		Blockers: []string{
			"the subquery condition is on partsupp, a joined table",
			"the correlated subquery joins four tables, which is not decorrelated",
			"decorrelated it would return one row per part, far over the 1000-row limit",
		},
		Missing: []string{"subquery-joined", "subquery-correlation", "subquery-cap"},
		Note: "The rewrite reads part once. The first CTE has a row per part and European supplier; it reads " +
			"supplier and nation for every row, so it carries the columns of the result as GROUP BY columns. The " +
			"second takes the lowest cost per part from it. The main query scans the first and looks up the " +
			"second, and the data nodes compare the two costs in the filter of that lookup (RONDB-1124: a " +
			"comparison between the outputs of two CTEs; ronsql_cte_dd_cte_vs_cte cc-02 has the shape). Until " +
			"that comparison existed, a third CTE put the two costs beside each other for the main query to " +
			"filter.",
		Official: `SELECT s.s_acctbal, s.s_name, n.n_name, p.p_partkey, p.p_mfgr,
       s.s_address, s.s_phone, s.s_comment
FROM part AS p, supplier AS s, partsupp AS ps, nation AS n, region AS r
WHERE p.p_partkey = ps.ps_partkey AND s.s_suppkey = ps.ps_suppkey
  AND p.p_size = 15 AND p.p_type LIKE '%BRASS'
  AND s.s_nationkey = n.n_nationkey AND n.n_regionkey = r.r_regionkey
  AND r.r_name = 'EUROPE'
  AND ps.ps_supplycost = (
    SELECT MIN(ps2.ps_supplycost)
    FROM partsupp AS ps2, supplier AS s2, nation AS n2, region AS r2
    WHERE p.p_partkey = ps2.ps_partkey AND s2.s_suppkey = ps2.ps_suppkey
      AND s2.s_nationkey = n2.n_nationkey AND n2.n_regionkey = r2.r_regionkey
      AND r2.r_name = 'EUROPE')
ORDER BY s.s_acctbal DESC, n.n_name, s.s_name, p.p_partkey
LIMIT 100;`,
		Rewritten: `WITH eu AS (
  SELECT ps1.ps_partkey AS pk, ps1.ps_suppkey AS sk, pt.p_mfgr AS mfgr,
         s1.s_acctbal AS acctbal, s1.s_name AS sname, s1.s_address AS addr,
         s1.s_phone AS phone, s1.s_comment AS scomment, n1.n_name AS nname,
         MIN(ps1.ps_supplycost) AS cost
  FROM part AS pt
  JOIN partsupp AS ps1 ON ps1.ps_partkey = pt.p_partkey
  JOIN supplier AS s1 ON s1.s_suppkey = ps1.ps_suppkey
  JOIN nation AS n1 ON n1.n_nationkey = s1.s_nationkey
  JOIN region AS r1 ON r1.r_regionkey = n1.n_regionkey
  WHERE pt.p_size = 15 AND pt.p_type LIKE '%BRASS' AND r1.r_name = 'EUROPE'
  GROUP BY ps1.ps_partkey, ps1.ps_suppkey, pt.p_mfgr, s1.s_acctbal, s1.s_name,
           s1.s_address, s1.s_phone, s1.s_comment, n1.n_name),
min_cost AS (
  SELECT eu.pk AS mpk, MIN(eu.cost) AS mc
  FROM eu
  GROUP BY eu.pk)
SELECT eu.acctbal AS s_acctbal, eu.sname AS s_name, eu.nname AS n_name,
       eu.pk AS p_partkey, eu.mfgr AS p_mfgr, eu.addr AS s_address,
       eu.phone AS s_phone, eu.scomment AS s_comment
FROM eu
JOIN min_cost ON min_cost.mpk = eu.pk
WHERE eu.cost = min_cost.mc
ORDER BY eu.acctbal DESC, eu.nname, eu.sname, eu.pk
LIMIT 100;`,
	},
	{
		Num:   3,
		Title: "Shipping priority",
		Note: "The official text runs as written: its FROM order is already the best chain, and RonSQL joins the " +
			"comma tables in that order through their WHERE equalities: customer, orders through " +
			"idx_orders_custkey, lineitem through its primary key prefix. All groups (one per order) reach RDRS " +
			"before the LIMIT.",
		Official: `SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
       o_orderdate, o_shippriority
FROM customer, orders, lineitem
WHERE c_mktsegment = 'BUILDING'
  AND c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND o_orderdate < DATE '1995-03-15'
  AND l_shipdate > DATE '1995-03-15'
GROUP BY l_orderkey, o_orderdate, o_shippriority
ORDER BY revenue DESC, o_orderdate
LIMIT 10;`,
		Original: `SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
       o_orderdate, o_shippriority
FROM customer, orders, lineitem
WHERE c_mktsegment = 'BUILDING'
  AND c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND o_orderdate < DATE '1995-03-15'
  AND l_shipdate > DATE '1995-03-15'
GROUP BY l_orderkey, o_orderdate, o_shippriority
ORDER BY revenue DESC, o_orderdate
LIMIT 10;`,
	},
	{
		Num:   4,
		Title: "Order priority checking",
		Blockers: []string{
			"the EXISTS runs first, as its own statement over all of lineitem, and returns one key per order " +
				"with a late line (about 1.4M at scale factor 1) against a limit of 1000: it prepares and then " +
				"fails. NOT EXISTS runs as an anti-join, EXISTS has no semi-join",
		},
		Missing: []string{"subquery-cap"},
		Note: "The rewrite holds the qualifying orders in a CTE and the main query regroups it by priority. The " +
			"CTE starts from the orders of the quarter (idx_orders_orderdate) and compares the two dates on " +
			"lineitem, the child, as MySQL reads the query; starting from lineitem, as the rewrite had to before a " +
			"CTE body could compare two columns of a table other than its first, read every lineitem and looked " +
			"up the order of each late one, about ten times slower.",
		Official: `SELECT o_orderpriority, COUNT(*) AS order_count
FROM orders
WHERE o_orderdate >= DATE '1993-07-01'
  AND o_orderdate < DATE '1993-07-01' + INTERVAL '3' MONTH
  AND EXISTS (
    SELECT * FROM lineitem
    WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate)
GROUP BY o_orderpriority
ORDER BY o_orderpriority;`,
		Rewritten: `WITH late AS (
  SELECT o.o_orderkey AS ok, o.o_orderpriority AS pri, COUNT(*) AS n
  FROM orders AS o
  JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey
  WHERE o.o_orderdate >= '1993-07-01'
    AND o.o_orderdate < '1993-10-01'
    AND l.l_commitdate < l.l_receiptdate
  GROUP BY o.o_orderkey, o.o_orderpriority)
SELECT late.pri AS o_orderpriority, COUNT(*) AS order_count
FROM late
GROUP BY late.pri
ORDER BY late.pri;`,
	},
	{
		Num:     5,
		Title:   "Local supplier volume",
		Indexes: []string{"idx_nation_regionkey"},
		Note: "c_nationkey = s_nationkey closes a cycle, so it stays in WHERE as a comparison of two tables, which " +
			"RonSQL evaluates at the last table: it saves no join. The original form, the official text joined in " +
			"its FROM order, therefore reads every customer's orders; the rewritten form starts at the region and " +
			"ends at supplier. " +
			"MTR tests that comparison between the last table and its parent only.",
		Official: `SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM customer, orders, lineitem, supplier, nation, region
WHERE c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND l_suppkey = s_suppkey
  AND c_nationkey = s_nationkey
  AND s_nationkey = n_nationkey
  AND n_regionkey = r_regionkey
  AND r_name = 'ASIA'
  AND o_orderdate >= DATE '1994-01-01'
  AND o_orderdate < DATE '1994-01-01' + INTERVAL '1' YEAR
GROUP BY n_name
ORDER BY revenue DESC;`,
		Original: `SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM customer, orders, lineitem, supplier, nation, region
WHERE c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND l_suppkey = s_suppkey
  AND c_nationkey = s_nationkey
  AND s_nationkey = n_nationkey
  AND n_regionkey = r_regionkey
  AND r_name = 'ASIA'
  AND o_orderdate >= DATE '1994-01-01'
  AND o_orderdate < DATE '1994-01-01' + INTERVAL '1' YEAR
GROUP BY n_name
ORDER BY revenue DESC;`,
		Rewritten: `SELECT n.n_name, SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue
FROM region AS r
JOIN nation AS n ON n.n_regionkey = r.r_regionkey
JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey
JOIN supplier AS s ON s.s_suppkey = l.l_suppkey
WHERE r.r_name = 'ASIA'
  AND o.o_orderdate >= '1994-01-01'
  AND o.o_orderdate < '1995-01-01'
  AND s.s_nationkey = c.c_nationkey
GROUP BY n.n_name
ORDER BY revenue DESC;`,
	},
	{
		Num:     6,
		Title:   "Forecasting revenue change",
		Dialect: []string{"const-arith"},
		Official: `SELECT SUM(l_extendedprice * l_discount) AS revenue
FROM lineitem
WHERE l_shipdate >= DATE '1994-01-01'
  AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR
  AND l_discount BETWEEN 0.06 - 0.01 AND 0.06 + 0.01
  AND l_quantity < 24;`,
		Original: `SELECT SUM(l_extendedprice * l_discount) AS revenue
FROM lineitem
WHERE l_shipdate >= DATE '1994-01-01'
  AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR
  AND l_discount BETWEEN 0.05 AND 0.07
  AND l_quantity < 24;`,
	},
	{
		Num:   7,
		Title: "Volume shipping",
		Blockers: []string{
			"the nation pair: an OR of two AND groups over two tables",
		},
		Missing: []string{"or-across-tables"},
		Dialect: []string{"alias-as"},
		Note: "One chain along the join graph, from the supplier's nation to the customer's. The nation pair is two " +
			"name filters and n2.n_nationkey != n1.n_nationkey (nation names are unique). The year of l_shipdate " +
			"is a GROUP BY key (RONDB-1124): lineitem is above the last table, so the date reaches it as a linked " +
			"value and the data nodes group by its year. Before, the rewrite had a revenue column for each year, " +
			"two CASE sums in every row; the form with the key took 66.03 against 69.20 ms (scale factor 0.2, " +
			"2026-12-08). MTR has the shape as ronsql_extract_key ek-17.",
		Official: `SELECT shipping.supp_nation, shipping.cust_nation, shipping.l_year, SUM(shipping.volume) AS revenue
FROM (
  SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation,
         EXTRACT(YEAR FROM l.l_shipdate) AS l_year,
         l.l_extendedprice * (1 - l.l_discount) AS volume
  FROM supplier AS s, lineitem AS l, orders AS o, customer AS c, nation AS n1, nation AS n2
  WHERE s.s_suppkey = l.l_suppkey
    AND o.o_orderkey = l.l_orderkey
    AND c.c_custkey = o.o_custkey
    AND s.s_nationkey = n1.n_nationkey
    AND c.c_nationkey = n2.n_nationkey
    AND ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
      OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE'))
    AND l.l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
) AS shipping
GROUP BY shipping.supp_nation, shipping.cust_nation, shipping.l_year
ORDER BY shipping.supp_nation, shipping.cust_nation, shipping.l_year;`,
		Rewritten: `SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation,
       EXTRACT(YEAR FROM l.l_shipdate) AS l_year,
       SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue
FROM nation AS n1
JOIN supplier AS s ON s.s_nationkey = n1.n_nationkey
JOIN lineitem AS l ON l.l_suppkey = s.s_suppkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
JOIN customer AS c ON c.c_custkey = o.o_custkey
JOIN nation AS n2 ON n2.n_nationkey = c.c_nationkey
WHERE (n1.n_name = 'FRANCE' OR n1.n_name = 'GERMANY')
  AND (n2.n_name = 'FRANCE' OR n2.n_name = 'GERMANY')
  AND n2.n_nationkey != n1.n_nationkey
  AND l.l_shipdate >= '1995-01-01'
  AND l.l_shipdate <= '1996-12-31'
GROUP BY n1.n_name, n2.n_name, l_year
ORDER BY n1.n_name, n2.n_name, l_year;`,
	},
	{
		Num:     8,
		Title:   "National market share",
		Indexes: []string{"idx_lineitem_partkey_suppkey"},
		Note: "The official text runs as written (RONDB-1124, 2026-12-08). Its derived table selects the year of " +
			"o_orderdate, an arithmetic expression and a column and only filters rows, so it is merged into the " +
			"query: the year is the GROUP BY key, the expression goes into the two sums, and mkt_share is their " +
			"quotient, computed in the REST server from the two aggregates of each year. The sums are over an " +
			"expression, so the quotient is a double and prints with all its digits where MySQL prints eight " +
			"decimals. The FROM order of the official text is the chain: part first, filtered by its type, " +
			"lineitem through idx_lineitem_partkey_suppkey, then supplier, orders, customer, the two nations and " +
			"region by their primary keys, which RonSQL chains below lineitem for the aggregation " +
			"(star_schema_chain_plan.md, Phase 1a). It took 9.45 ms (scale factor 0.2, one thread, 100 requests, " +
			"2 rows). There was a rewrite until then: it started at the region, reached lineitem through the " +
			"customers of the region and their orders of the two years, and filtered on the part type after " +
			"that; it took 88.60 ms on the same day, about nine times as long, and was removed. " +
			"ronsql_derived_expr dx-13 has the shape.",
		Official: `SELECT all_nations.o_year,
       SUM(CASE WHEN all_nations.nation = 'BRAZIL' THEN all_nations.volume ELSE 0 END)
         / SUM(all_nations.volume) AS mkt_share
FROM (
  SELECT EXTRACT(YEAR FROM o.o_orderdate) AS o_year,
         l.l_extendedprice * (1 - l.l_discount) AS volume,
         n2.n_name AS nation
  FROM part AS p, supplier AS s, lineitem AS l, orders AS o, customer AS c,
       nation AS n1, nation AS n2, region AS r
  WHERE p.p_partkey = l.l_partkey
    AND s.s_suppkey = l.l_suppkey
    AND l.l_orderkey = o.o_orderkey
    AND o.o_custkey = c.c_custkey
    AND c.c_nationkey = n1.n_nationkey
    AND n1.n_regionkey = r.r_regionkey
    AND r.r_name = 'AMERICA'
    AND s.s_nationkey = n2.n_nationkey
    AND o.o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
    AND p.p_type = 'ECONOMY ANODIZED STEEL'
) AS all_nations
GROUP BY all_nations.o_year
ORDER BY all_nations.o_year;`,
		Original: `SELECT all_nations.o_year,
       SUM(CASE WHEN all_nations.nation = 'BRAZIL' THEN all_nations.volume ELSE 0 END)
         / SUM(all_nations.volume) AS mkt_share
FROM (
  SELECT EXTRACT(YEAR FROM o.o_orderdate) AS o_year,
         l.l_extendedprice * (1 - l.l_discount) AS volume,
         n2.n_name AS nation
  FROM part AS p, supplier AS s, lineitem AS l, orders AS o, customer AS c,
       nation AS n1, nation AS n2, region AS r
  WHERE p.p_partkey = l.l_partkey
    AND s.s_suppkey = l.l_suppkey
    AND l.l_orderkey = o.o_orderkey
    AND o.o_custkey = c.c_custkey
    AND c.c_nationkey = n1.n_nationkey
    AND n1.n_regionkey = r.r_regionkey
    AND r.r_name = 'AMERICA'
    AND s.s_nationkey = n2.n_nationkey
    AND o.o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
    AND p.p_type = 'ECONOMY ANODIZED STEEL'
) AS all_nations
GROUP BY all_nations.o_year
ORDER BY all_nations.o_year;`,
	},
	{
		Num:     9,
		Title:   "Product type profit",
		Indexes: []string{"idx_lineitem_partkey_suppkey"},
		Note: "The official text runs as written (RONDB-1124, 2026-12-08). Its derived table selects a column, the year " +
			"of o_orderdate and an arithmetic expression and only filters rows, so it is merged into the query: the " +
			"year is a GROUP BY key and the expression the argument of the sum. Part comes first, filtered by its " +
			"LIKE, then lineitem through idx_lineitem_partkey_suppkey, then supplier, partsupp, orders and nation by " +
			"their primary keys. partsupp and orders take their keys from lineitem and nation from supplier, so they " +
			"would be branches; RonSQL chains them below supplier for the aggregation (star_schema_chain_plan.md, " +
			"Phase 1a), and nation, the last table, has every table it reads above it. It took 104.97 ms (scale " +
			"factor 0.2, one thread, 100 requests, 175 rows). The rewrite it replaced was the same statement without " +
			"the derived table (106.19 ms) and was removed. ronsql_derived_expr dx-12 has the shape. The rewritten " +
			"form of 2026-12-09 is the same join in another order: part, partsupp, supplier, nation, lineitem, " +
			"orders. In the official order supplier, partsupp and nation are read once for every lineitem of a green " +
			"part; here partsupp is scanned from part by its primary key, supplier and nation are read once for a " +
			"partsupp row, and lineitem takes both keys from partsupp through idx_lineitem_partkey_suppkey. lineitem " +
			"hangs below nation in the join tree, which an index scan can since that day (star_schema_chain_plan.md, " +
			"Phase 2(a)); before, the order was refused. It took 54.19 ms (p95 62.88, 175 rows; the official text was " +
			"not measured in the same run). ronsql_cte_dd_star_agg sa-10 has the shape.",
		Official: `SELECT profit.nation, profit.o_year, SUM(profit.amount) AS sum_profit
FROM (
  SELECT n.n_name AS nation,
         EXTRACT(YEAR FROM o.o_orderdate) AS o_year,
         l.l_extendedprice * (1 - l.l_discount) - ps.ps_supplycost * l.l_quantity AS amount
  FROM part AS p, supplier AS s, lineitem AS l, partsupp AS ps, orders AS o, nation AS n
  WHERE s.s_suppkey = l.l_suppkey
    AND ps.ps_suppkey = l.l_suppkey
    AND ps.ps_partkey = l.l_partkey
    AND p.p_partkey = l.l_partkey
    AND o.o_orderkey = l.l_orderkey
    AND s.s_nationkey = n.n_nationkey
    AND p.p_name LIKE '%green%'
) AS profit
GROUP BY profit.nation, profit.o_year
ORDER BY profit.nation, profit.o_year DESC;`,
		Original: `SELECT profit.nation, profit.o_year, SUM(profit.amount) AS sum_profit
FROM (
  SELECT n.n_name AS nation,
         EXTRACT(YEAR FROM o.o_orderdate) AS o_year,
         l.l_extendedprice * (1 - l.l_discount) - ps.ps_supplycost * l.l_quantity AS amount
  FROM part AS p, supplier AS s, lineitem AS l, partsupp AS ps, orders AS o, nation AS n
  WHERE s.s_suppkey = l.l_suppkey
    AND ps.ps_suppkey = l.l_suppkey
    AND ps.ps_partkey = l.l_partkey
    AND p.p_partkey = l.l_partkey
    AND o.o_orderkey = l.l_orderkey
    AND s.s_nationkey = n.n_nationkey
    AND p.p_name LIKE '%green%'
) AS profit
GROUP BY profit.nation, profit.o_year
ORDER BY profit.nation, profit.o_year DESC;`,
		Rewritten: `SELECT n.n_name AS nation,
       EXTRACT(YEAR FROM o.o_orderdate) AS o_year,
       SUM(l.l_extendedprice * (1 - l.l_discount) - ps.ps_supplycost * l.l_quantity) AS sum_profit
FROM part AS p
JOIN partsupp AS ps ON ps.ps_partkey = p.p_partkey
JOIN supplier AS s ON s.s_suppkey = ps.ps_suppkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
JOIN lineitem AS l ON l.l_partkey = ps.ps_partkey AND l.l_suppkey = ps.ps_suppkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
WHERE p.p_name LIKE '%green%'
GROUP BY n.n_name, o_year
ORDER BY n.n_name, o_year DESC;`,
	},
	{
		Num:     10,
		Title:   "Returned item reporting",
		Dialect: []string{"comma-join"},
		Note: "With lookups only in the chain, one order put the four tables on one chain: nation first. In the " +
			"official order nation is joined from customer and became a branch beside orders and lineitem, and the " +
			"aggregation was refused. Since 2026-12-09 an index scan joins the chain, and the original form is orders, " +
			"customer, nation, lineitem: it reads only the orders of the quarter (idx_orders_orderdate), where nation " +
			"first read every customer and every order (35.54 ms against 103.99 ms at scale factor 0.2 on " +
			"2026-12-09). The seven GROUP BY columns of customer and nation travel with the lineitem scan for every " +
			"order of a batch, and a scan takes less than 32768 words of attribute information, so the NDB API gives " +
			"the scan of orders a batch whose columns fit; before that this order failed with error 874. The " +
			"rewritten form has " +
			"the revenue per customer in a CTE that starts at the orders of the quarter (idx_orders_orderdate); the " +
			"20 largest are chosen in the CTE body, in the data nodes, and customer and nation are read by primary " +
			"key for those 20 (RONDB-1124: the revenue is an aggregate over an expression as a CTE output). o_custkey " +
			"stands for the seven GROUP BY columns, which it determines. ronsql_cte_dd_orderby_limit_cte obc-22 and " +
			"obc-23 have the shape.",
		Official: `SELECT c_custkey, c_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
       c_acctbal, n_name, c_address, c_phone, c_comment
FROM customer, orders, lineitem, nation
WHERE c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND o_orderdate >= DATE '1993-10-01'
  AND o_orderdate < DATE '1993-10-01' + INTERVAL '3' MONTH
  AND l_returnflag = 'R'
  AND c_nationkey = n_nationkey
GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
ORDER BY revenue DESC
LIMIT 20;`,
		Original: `SELECT c.c_custkey, c.c_name,
       SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue,
       c.c_acctbal, n.n_name, c.c_address, c.c_phone, c.c_comment
FROM orders AS o
JOIN customer AS c ON c.c_custkey = o.o_custkey
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey
WHERE o.o_orderdate >= DATE '1993-10-01'
  AND o.o_orderdate < DATE '1993-10-01' + INTERVAL '3' MONTH
  AND l.l_returnflag = 'R'
GROUP BY c.c_custkey, c.c_name, c.c_acctbal, c.c_phone, n.n_name,
         c.c_address, c.c_comment
ORDER BY revenue DESC
LIMIT 20;`,
		Rewritten: `WITH rev AS (
  SELECT o.o_custkey AS ck,
         SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue
  FROM orders AS o
  JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey
  WHERE o.o_orderdate >= DATE '1993-10-01'
    AND o.o_orderdate < DATE '1993-10-01' + INTERVAL '3' MONTH
    AND l.l_returnflag = 'R'
  GROUP BY o.o_custkey
  ORDER BY revenue DESC
  LIMIT 20)
SELECT c.c_custkey, c.c_name, rev.revenue, c.c_acctbal, n.n_name,
       c.c_address, c.c_phone, c.c_comment
FROM rev
JOIN customer AS c ON c.c_custkey = rev.ck
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
ORDER BY rev.revenue DESC;`,
	},
	{
		Num:     11,
		Title:   "Important stock identification",
		Dialect: []string{"comma-join", "keyword-alias", "subquery-factor"},
		Indexes: []string{"idx_partsupp_suppkey"},
		Note: "In the original form the scalar subquery runs first, as its own statement; HAVING takes arithmetic on " +
			"its result, a SELECT list does not, so the 0.0001 moves out of the subquery. Both of its joins start at " +
			"the nation since 2026-12-09: 80 suppliers and their partsupp rows through idx_partsupp_suppkey, 5.72 ms " +
			"at scale factor 0.2. In the official order, partsupp first, each join scanned partsupp and looked up " +
			"supplier and nation for every row, and the form took 221.86 ms. No MTR test has a join inside a scalar " +
			"subquery. The rewritten form runs the join once, in a CTE: the subquery reads the CTE, and the data " +
			"nodes compare each part with its result, so only the parts that pass leave them (RONDB-1124; " +
			"ronsql_cte_dd_subquery_cte has the shape). The columns are named pk and v. The comparison is made in " +
			"doubles, MySQL's in DECIMAL: a part exactly at the limit can fall on the other side.",
		Official: `SELECT ps.ps_partkey, SUM(ps.ps_supplycost * ps.ps_availqty) AS value
FROM partsupp AS ps, supplier AS s, nation AS n
WHERE ps.ps_suppkey = s.s_suppkey AND s.s_nationkey = n.n_nationkey
  AND n.n_name = 'GERMANY'
GROUP BY ps.ps_partkey
HAVING SUM(ps.ps_supplycost * ps.ps_availqty) > (
  SELECT SUM(ps2.ps_supplycost * ps2.ps_availqty) * 0.0001
  FROM partsupp AS ps2, supplier AS s2, nation AS n2
  WHERE ps2.ps_suppkey = s2.s_suppkey AND s2.s_nationkey = n2.n_nationkey
    AND n2.n_name = 'GERMANY')
ORDER BY value DESC;`,
		Original: "SELECT ps.ps_partkey, SUM(ps.ps_supplycost * ps.ps_availqty) AS `value`" + `
FROM nation AS n
JOIN supplier AS s ON s.s_nationkey = n.n_nationkey
JOIN partsupp AS ps ON ps.ps_suppkey = s.s_suppkey
WHERE n.n_name = 'GERMANY'
GROUP BY ps.ps_partkey
HAVING SUM(ps.ps_supplycost * ps.ps_availqty) > (
  SELECT SUM(ps2.ps_supplycost * ps2.ps_availqty)
  FROM nation AS n2
  JOIN supplier AS s2 ON s2.s_nationkey = n2.n_nationkey
  JOIN partsupp AS ps2 ON ps2.ps_suppkey = s2.s_suppkey
  WHERE n2.n_name = 'GERMANY') * 0.0001
` + "ORDER BY `value` DESC;",
		Rewritten: `WITH stock AS (
  SELECT ps.ps_partkey AS pk, SUM(ps.ps_supplycost * ps.ps_availqty) AS v
  FROM nation AS n
  JOIN supplier AS s ON s.s_nationkey = n.n_nationkey
  JOIN partsupp AS ps ON ps.ps_suppkey = s.s_suppkey
  WHERE n.n_name = 'GERMANY'
  GROUP BY ps.ps_partkey)
SELECT stock.pk, stock.v
FROM stock
WHERE stock.v > (SELECT SUM(v) FROM stock) * 0.0001
ORDER BY stock.v DESC;`,
	},
	{
		Num:     12,
		Title:   "Shipping modes and order priority",
		Dialect: []string{"comma-join"},
		Indexes: []string{"idx_lineitem_receiptdate"},
		Note: "lineitem first: every filter is on lineitem and orders is then a primary key lookup. Without " +
			"idx_lineitem_receiptdate lineitem is scanned with the filter pushed down.",
		Official: `SELECT l_shipmode,
       SUM(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH'
                THEN 1 ELSE 0 END) AS high_line_count,
       SUM(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH'
                THEN 1 ELSE 0 END) AS low_line_count
FROM orders, lineitem
WHERE o_orderkey = l_orderkey
  AND l_shipmode IN ('MAIL', 'SHIP')
  AND l_commitdate < l_receiptdate
  AND l_shipdate < l_commitdate
  AND l_receiptdate >= DATE '1994-01-01'
  AND l_receiptdate < DATE '1994-01-01' + INTERVAL '1' YEAR
GROUP BY l_shipmode
ORDER BY l_shipmode;`,
		Original: `SELECT l.l_shipmode,
       SUM(CASE WHEN o.o_orderpriority = '1-URGENT' OR o.o_orderpriority = '2-HIGH'
                THEN 1 ELSE 0 END) AS high_line_count,
       SUM(CASE WHEN o.o_orderpriority <> '1-URGENT' AND o.o_orderpriority <> '2-HIGH'
                THEN 1 ELSE 0 END) AS low_line_count
FROM lineitem AS l
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
WHERE l.l_shipmode IN ('MAIL', 'SHIP')
  AND l.l_commitdate < l.l_receiptdate
  AND l.l_shipdate < l.l_commitdate
  AND l.l_receiptdate >= DATE '1994-01-01'
  AND l.l_receiptdate < DATE '1994-01-01' + INTERVAL '1' YEAR
GROUP BY l.l_shipmode
ORDER BY l.l_shipmode;`,
	},
	{
		Num:       13,
		Title:     "Customer distribution",
		Dialect:   []string{"on-order"},
		Deviation: "the group c_count 0 is missing: the client adds it as the number of customers minus the sum of custdist",
		Note: "The original form is the official text with the ON equality turned around. Its derived table " +
			"aggregates, so it runs as a CTE: customer LEFT JOIN orders through idx_orders_custkey, the NOT LIKE " +
			"as the filter of orders, grouped by customer; the main query groups that CTE by c_count. The " +
			"rewritten form counts the orders per customer in a CTE over orders alone (its WHERE is the ON " +
			"condition) and groups that CTE again, without customer, so the customers with no counted order " +
			"are not in it. A LEFT JOIN of customer to that CTE would give them, at the cost of one CTE lookup " +
			"per customer, which made that form slower than the original one.",
		Official: `SELECT c_orders.c_count, COUNT(*) AS custdist
FROM (SELECT c.c_custkey, COUNT(o.o_orderkey) AS c_count
      FROM customer AS c LEFT OUTER JOIN orders AS o
        ON c.c_custkey = o.o_custkey AND o.o_comment NOT LIKE '%special%requests%'
      GROUP BY c.c_custkey) AS c_orders
GROUP BY c_orders.c_count
ORDER BY custdist DESC, c_orders.c_count DESC;`,
		Original: `SELECT c_orders.c_count, COUNT(*) AS custdist
FROM (SELECT c.c_custkey, COUNT(o.o_orderkey) AS c_count
      FROM customer AS c LEFT OUTER JOIN orders AS o
        ON o.o_custkey = c.c_custkey AND o.o_comment NOT LIKE '%special%requests%'
      GROUP BY c.c_custkey) AS c_orders
GROUP BY c_orders.c_count
ORDER BY custdist DESC, c_orders.c_count DESC;`,
		Rewritten: `WITH c_orders AS (
  SELECT o_custkey AS ck, COUNT(*) AS c_count
  FROM orders
  WHERE NOT (o_comment LIKE '%special%requests%')
  GROUP BY o_custkey)
SELECT c_orders.c_count, COUNT(*) AS custdist
FROM c_orders
GROUP BY c_orders.c_count
ORDER BY custdist DESC, c_orders.c_count DESC;`,
	},
	{
		Num:   14,
		Title: "Promotion effect",
		Blockers: []string{
			"LIKE in the CASE condition",
		},
		Missing: []string{"case-shape"},
		Note: "The two sums are two CTEs without GROUP BY (RONDB-1124: an aggregate over an expression as a CTE " +
			"output), and the main query divides them inside an aggregate, as a SELECT list took no arithmetic " +
			"over aggregates when it was written: MAX over the one row of promo and total. The LIKE is a filter on part in the first " +
			"CTE (a CASE condition takes none). The lineitems of the month are read twice, the second time " +
			"without part. The result is the official one, promo_revenue, in doubles, with 100 for 100.00. The " +
			"rewrite before had the two sums as columns, the first a CASE over the 25 types that start with " +
			"PROMO, for the client to divide; it took the same time. The value is printed as a double with all " +
			"its digits, as every aggregate over an expression in a main query is. ronsql_cte_dd_expr_agg ea-16 " +
			"has the shape.",
		Official: `SELECT 100.00 * SUM(CASE WHEN p_type LIKE 'PROMO%'
                         THEN l_extendedprice * (1 - l_discount)
                         ELSE 0 END)
       / SUM(l_extendedprice * (1 - l_discount)) AS promo_revenue
FROM lineitem, part
WHERE l_partkey = p_partkey
  AND l_shipdate >= DATE '1995-09-01'
  AND l_shipdate < DATE '1995-09-01' + INTERVAL '1' MONTH;`,
		Rewritten: `WITH promo AS (
  SELECT SUM(l.l_extendedprice * (1 - l.l_discount)) AS v
  FROM lineitem AS l
  JOIN part AS p ON p.p_partkey = l.l_partkey
  WHERE l.l_shipdate >= DATE '1995-09-01'
    AND l.l_shipdate < DATE '1995-09-01' + INTERVAL '1' MONTH
    AND p.p_type LIKE 'PROMO%'),
total AS (
  SELECT SUM(l.l_extendedprice * (1 - l.l_discount)) AS v
  FROM lineitem AS l
  WHERE l.l_shipdate >= DATE '1995-09-01'
    AND l.l_shipdate < DATE '1995-09-01' + INTERVAL '1' MONTH)
SELECT MAX(100 * promo.v / total.v) AS promo_revenue
FROM promo, total;`,
	},
	{
		Num:     15,
		Title:   "Top supplier",
		Dialect: []string{"comma-join", "view"},
		Note: "The original form has revenue0 first in FROM: a scalar subquery that reads a CTE is compared with " +
			"an output of the first table only (RONDB-1124). revenue0 is scanned, the data nodes compare each " +
			"supplier's revenue with the maximum, and supplier is read by primary key for what passes (two rows " +
			"leave the data nodes; ronsql_cte_dd_subquery_cte sq-11 to sq-13 have the shape). The revenues are " +
			"doubles where MySQL has DECIMAL: two suppliers that tie exactly there need not tie here. Until " +
			"the original form ran there was a " +
			"rewrite without a CTE (lineitem joined to supplier, ORDER BY total_revenue DESC LIMIT 1): it read " +
			"supplier once per lineitem row, took 3.8 times as long and returned one supplier also on a tie.",
		Official: `WITH revenue0 AS (
  SELECT l.l_suppkey AS supplier_no,
         SUM(l.l_extendedprice * (1 - l.l_discount)) AS total_revenue
  FROM lineitem AS l
  WHERE l.l_shipdate >= DATE '1996-01-01'
    AND l.l_shipdate < DATE '1996-01-01' + INTERVAL '3' MONTH
  GROUP BY l.l_suppkey)
SELECT s.s_suppkey, s.s_name, s.s_address, s.s_phone, r.total_revenue
FROM supplier AS s, revenue0 AS r
WHERE s.s_suppkey = r.supplier_no
  AND r.total_revenue = (SELECT MAX(r2.total_revenue) FROM revenue0 AS r2)
ORDER BY s.s_suppkey;`,
		Original: `WITH revenue0 AS (
  SELECT l.l_suppkey AS supplier_no,
         SUM(l.l_extendedprice * (1 - l.l_discount)) AS total_revenue
  FROM lineitem AS l
  WHERE l.l_shipdate >= DATE '1996-01-01'
    AND l.l_shipdate < DATE '1996-01-01' + INTERVAL '3' MONTH
  GROUP BY l.l_suppkey)
SELECT s.s_suppkey, s.s_name, s.s_address, s.s_phone, r.total_revenue
FROM revenue0 AS r
JOIN supplier AS s ON s.s_suppkey = r.supplier_no
WHERE r.total_revenue = (SELECT MAX(r2.total_revenue) FROM revenue0 AS r2)
ORDER BY s.s_suppkey;`,
	},
	{
		Num:      16,
		Title:    "Parts/supplier relationship",
		Blockers: []string{"COUNT(DISTINCT ps_suppkey): DISTINCT is not a RonSQL keyword"},
		Missing:  []string{"count-distinct"},
		Dialect:  []string{"not-infix"},
		Note: "COUNT(DISTINCT x) is a CTE grouped by the keys and x, regrouped by the keys. The NOT IN becomes a " +
			"primary key join to supplier with the negated condition.",
		Official: `SELECT p.p_brand, p.p_type, p.p_size, COUNT(DISTINCT ps.ps_suppkey) AS supplier_cnt
FROM partsupp AS ps, part AS p
WHERE p.p_partkey = ps.ps_partkey
  AND p.p_brand <> 'Brand#45'
  AND p.p_type NOT LIKE 'MEDIUM POLISHED%'
  AND p.p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
  AND ps.ps_suppkey NOT IN (
    SELECT s.s_suppkey FROM supplier AS s WHERE s.s_comment LIKE '%Customer%Complaints%')
GROUP BY p.p_brand, p.p_type, p.p_size
ORDER BY supplier_cnt DESC, p.p_brand, p.p_type, p.p_size;`,
		Rewritten: `WITH pgrp AS (
  SELECT p.p_brand AS b, p.p_type AS t, p.p_size AS sz, ps.ps_suppkey AS sk, COUNT(*) AS n
  FROM part AS p
  JOIN partsupp AS ps ON ps.ps_partkey = p.p_partkey
  JOIN supplier AS s ON s.s_suppkey = ps.ps_suppkey
  WHERE p.p_brand <> 'Brand#45'
    AND NOT (p.p_type LIKE 'MEDIUM POLISHED%')
    AND p.p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
    AND (s.s_comment IS NULL OR NOT (s.s_comment LIKE '%Customer%Complaints%'))
  GROUP BY p.p_brand, p.p_type, p.p_size, ps.ps_suppkey)
SELECT pgrp.b AS p_brand, pgrp.t AS p_type, pgrp.sz AS p_size, COUNT(*) AS supplier_cnt
FROM pgrp
GROUP BY pgrp.b, pgrp.t, pgrp.sz
ORDER BY supplier_cnt DESC, pgrp.b, pgrp.t, pgrp.sz;`,
	},
	{
		Num:   17,
		Title: "Small-quantity-order revenue",
		Blockers: []string{
			"0.2 * AVG(...) in the subquery's SELECT list",
			"the correlated subquery: its key is on part and the compared column on lineitem, and it would " +
				"return one row per part, far over the 1000-row limit",
		},
		Missing: []string{"select-arith", "subquery-correlation", "subquery-cap"},
		Indexes: []string{"idx_lineitem_partkey_suppkey"},
		Note: "The first CTE reads part and lineitem once and has a row per line of the parts, with the line's " +
			"quantity, five times it and its price over 7 (RONDB-1124: aggregates over an expression as CTE " +
			"outputs). The second takes the average quantity per part from it. The main query scans the first, " +
			"looks up the second and sums the lines where five times the quantity is below the average, which " +
			"is l_quantity < 0.2 * avg with an integer. The data nodes make that comparison in the filter of " +
			"the lookup (a comparison between the outputs of two CTEs; ronsql_cte_dd_cte_vs_cte cc-01 has the " +
			"shape). The result is the official one, avg_yearly, in doubles: SUM(price / 7) for SUM(price) / " +
			"7.0. A form with a third CTE that put the two values into one row took about 0.3 ms more (4.10 " +
			"against 3.87 ms). The rewrite before read part twice and returned a row per qualifying line for " +
			"the client to sum. The official form needs the same index on the MySQL server to finish.",
		Official: `SELECT SUM(l.l_extendedprice) / 7.0 AS avg_yearly
FROM lineitem AS l, part AS p
WHERE p.p_partkey = l.l_partkey
  AND p.p_brand = 'Brand#23' AND p.p_container = 'MED BOX'
  AND l.l_quantity < (
    SELECT 0.2 * AVG(l2.l_quantity) FROM lineitem AS l2
    WHERE l2.l_partkey = p.p_partkey);`,
		Rewritten: `WITH li AS (
  SELECT l.l_partkey AS pk, l.l_orderkey AS ok, l.l_linenumber AS ln,
         SUM(l.l_quantity) AS q,
         SUM(5 * l.l_quantity) AS q5,
         SUM(l.l_extendedprice / 7) AS yearly
  FROM part AS p
  JOIN lineitem AS l ON l.l_partkey = p.p_partkey
  WHERE p.p_brand = 'Brand#23' AND p.p_container = 'MED BOX'
  GROUP BY l.l_partkey, l.l_orderkey, l.l_linenumber),
part_avg AS (
  SELECT li.pk AS pk, AVG(li.q) AS aq
  FROM li
  GROUP BY li.pk)
SELECT SUM(li.yearly) AS avg_yearly
FROM li
JOIN part_avg ON part_avg.pk = li.pk
WHERE li.q5 < part_avg.aq;`,
	},
	{
		Num:   18,
		Title: "Large volume customer",
		Blockers: []string{
			"the IN subquery is on orders, a joined table in the official order",
			"with orders first, customer and lineitem are sibling branches and the aggregation reads both",
		},
		Missing: []string{"subquery-joined", "fanout-agg"},
		Note: "The quantity per order is a CTE, scanned with the filter on its sum, with orders and customer as " +
			"primary key lookups. The last column is named sum_qty. The CTE has one group per order (1.5M at scale " +
			"factor 1; MTR proves 100k).",
		Official: `SELECT c.c_name, c.c_custkey, o.o_orderkey, o.o_orderdate, o.o_totalprice, SUM(l.l_quantity)
FROM customer AS c, orders AS o, lineitem AS l
WHERE o.o_orderkey IN (
    SELECT l2.l_orderkey FROM lineitem AS l2
    GROUP BY l2.l_orderkey HAVING SUM(l2.l_quantity) > 300)
  AND c.c_custkey = o.o_custkey
  AND o.o_orderkey = l.l_orderkey
GROUP BY c.c_name, c.c_custkey, o.o_orderkey, o.o_orderdate, o.o_totalprice
ORDER BY o.o_totalprice DESC, o.o_orderdate
LIMIT 100;`,
		Rewritten: `WITH big AS (
  SELECT l_orderkey AS ok, SUM(l_quantity) AS sum_qty
  FROM lineitem
  GROUP BY l_orderkey)
SELECT c.c_name, c.c_custkey, o.o_orderkey, o.o_orderdate, o.o_totalprice, big.sum_qty
FROM big
JOIN orders AS o ON o.o_orderkey = big.ok
JOIN customer AS c ON c.c_custkey = o.o_custkey
WHERE big.sum_qty > 300
ORDER BY o.o_totalprice DESC, o.o_orderdate
LIMIT 100;`,
	},
	{
		Num:   19,
		Title: "Discounted revenue",
		Blockers: []string{
			"the WHERE is an OR of three AND groups, each reading part and lineitem",
		},
		Missing: []string{"or-across-tables"},
		Dialect: []string{"const-arith"},
		Indexes: []string{"idx_lineitem_partkey_suppkey"},
		Note: "The three groups have different brands, so the part side is one filter on part (an OR of ANDs on " +
			"one table is fine), the shared lineitem conditions are filters on lineitem, and each brand's quantity " +
			"range is a CASE condition. 'AIR REG' is the official text and matches nothing (the mode is REG AIR). " +
			"revenue is the sum of the three CASE sums, added in the REST server (RONDB-1124: arithmetic over " +
			"aggregates in the SELECT list); it is a double and prints with all its digits where MySQL prints " +
			"four decimals. Before, the three sums were three columns for the client to add; the present form " +
			"took a time within 5% of it, slightly less (2026-12-08). ronsql_select_arith sa-17 has three CASE " +
			"sums added; no MTR test has a CASE condition whose atoms are on two tables.",
		Official: `SELECT SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM lineitem, part
WHERE (p_partkey = l_partkey AND p_brand = 'Brand#12'
       AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
       AND l_quantity >= 1 AND l_quantity <= 1 + 10
       AND p_size BETWEEN 1 AND 5
       AND l_shipmode IN ('AIR', 'AIR REG')
       AND l_shipinstruct = 'DELIVER IN PERSON')
   OR (p_partkey = l_partkey AND p_brand = 'Brand#23'
       AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
       AND l_quantity >= 10 AND l_quantity <= 10 + 10
       AND p_size BETWEEN 1 AND 10
       AND l_shipmode IN ('AIR', 'AIR REG')
       AND l_shipinstruct = 'DELIVER IN PERSON')
   OR (p_partkey = l_partkey AND p_brand = 'Brand#34'
       AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
       AND l_quantity >= 20 AND l_quantity <= 20 + 10
       AND p_size BETWEEN 1 AND 15
       AND l_shipmode IN ('AIR', 'AIR REG')
       AND l_shipinstruct = 'DELIVER IN PERSON');`,
		Rewritten: `SELECT SUM(CASE WHEN p.p_brand = 'Brand#12' AND l.l_quantity >= 1 AND l.l_quantity <= 11
                THEN l.l_extendedprice * (1 - l.l_discount) ELSE 0 END)
     + SUM(CASE WHEN p.p_brand = 'Brand#23' AND l.l_quantity >= 10 AND l.l_quantity <= 20
                THEN l.l_extendedprice * (1 - l.l_discount) ELSE 0 END)
     + SUM(CASE WHEN p.p_brand = 'Brand#34' AND l.l_quantity >= 20 AND l.l_quantity <= 30
                THEN l.l_extendedprice * (1 - l.l_discount) ELSE 0 END) AS revenue
FROM part AS p
JOIN lineitem AS l ON l.l_partkey = p.p_partkey
WHERE ((p.p_brand = 'Brand#12'
        AND p.p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
        AND p.p_size >= 1 AND p.p_size <= 5)
    OR (p.p_brand = 'Brand#23'
        AND p.p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
        AND p.p_size >= 1 AND p.p_size <= 10)
    OR (p.p_brand = 'Brand#34'
        AND p.p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
        AND p.p_size >= 1 AND p.p_size <= 15))
  AND l.l_shipmode IN ('AIR', 'AIR REG')
  AND l.l_shipinstruct = 'DELIVER IN PERSON'
  AND l.l_quantity >= 1
  AND l.l_quantity <= 30;`,
	},
	{
		Num:   20,
		Title: "Potential part promotion",
		Blockers: []string{
			"0.5 * SUM(...) in the subquery's SELECT list",
			"the correlated subquery has two correlations (part and supplier)",
			"the IN lists exceed 1000 values",
		},
		Missing: []string{"select-arith", "subquery-correlation", "subquery-cap"},
		Indexes: []string{"idx_lineitem_partkey_suppkey"},
		Note: "The 1994 quantity per (part, supplier) of the forest parts is a CTE; the main query scans it and " +
			"reaches partsupp, supplier and nation by primary key. The IN becomes GROUP BY supplier and the " +
			"comparison a MAX in HAVING.",
		Official: `SELECT s.s_name, s.s_address
FROM supplier AS s, nation AS n
WHERE s.s_suppkey IN (
    SELECT ps.ps_suppkey FROM partsupp AS ps
    WHERE ps.ps_partkey IN (
        SELECT p.p_partkey FROM part AS p WHERE p.p_name LIKE 'forest%')
      AND ps.ps_availqty > (
        SELECT 0.5 * SUM(l.l_quantity) FROM lineitem AS l
        WHERE l.l_partkey = ps.ps_partkey AND l.l_suppkey = ps.ps_suppkey
          AND l.l_shipdate >= DATE '1994-01-01'
          AND l.l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR))
  AND s.s_nationkey = n.n_nationkey AND n.n_name = 'CANADA'
ORDER BY s.s_name;`,
		Rewritten: `WITH qty AS (
  SELECT l2.l_partkey AS pk, l2.l_suppkey AS sk, SUM(l2.l_quantity) AS sq
  FROM part AS pt
  JOIN lineitem AS l2 ON l2.l_partkey = pt.p_partkey
  WHERE pt.p_name LIKE 'forest%'
    AND l2.l_shipdate >= '1994-01-01' AND l2.l_shipdate < '1995-01-01'
  GROUP BY l2.l_partkey, l2.l_suppkey)
SELECT s.s_name, s.s_address
FROM qty
JOIN partsupp AS ps ON ps.ps_partkey = qty.pk AND ps.ps_suppkey = qty.sk
JOIN supplier AS s ON s.s_suppkey = ps.ps_suppkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
WHERE n.n_name = 'CANADA'
GROUP BY s.s_name, s.s_address
HAVING MAX(2 * ps.ps_availqty - qty.sq) > 0
ORDER BY s.s_name;`,
	},
	{
		Num:   21,
		Title: "Suppliers who kept orders waiting",
		Blockers: []string{
			"each EXISTS has a second correlation, l_suppkey <> l1.l_suppkey, which is not an equality",
			"the EXISTS conditions are on lineitem, a joined table",
			"each would return over 1000 keys",
		},
		Missing: []string{"subquery-correlation", "subquery-joined", "subquery-cap"},
		Dialect: []string{"alias-as"},
		Note: "Both subqueries are facts about the order of a waiting line: another supplier has a line when " +
			"MIN(l_suppkey) <> MAX(l_suppkey) over the order's lines, and no other supplier is late when MIN = " +
			"MAX over its late lines. Two CTEs hold them, with a group per waiting line: each goes from the " +
			"nation through supplier, the supplier's late lines and their orders with status F, and reads the " +
			"lines of each such order by the order key. The rewrite before grouped all of lineitem by order in " +
			"both CTEs (about 1.5M groups each at scale factor 1) and took twice as long (198 against 102 ms at " +
			"scale factor 0.2). A text scan found no MTR case with a CTE body that reads one table twice.",
		Official: `SELECT s.s_name, COUNT(*) AS numwait
FROM supplier AS s, lineitem AS l1, orders AS o, nation AS n
WHERE s.s_suppkey = l1.l_suppkey
  AND o.o_orderkey = l1.l_orderkey
  AND o.o_orderstatus = 'F'
  AND l1.l_receiptdate > l1.l_commitdate
  AND EXISTS (
    SELECT * FROM lineitem AS l2
    WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey)
  AND NOT EXISTS (
    SELECT * FROM lineitem AS l3
    WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey
      AND l3.l_receiptdate > l3.l_commitdate)
  AND s.s_nationkey = n.n_nationkey
  AND n.n_name = 'SAUDI ARABIA'
GROUP BY s.s_name
ORDER BY numwait DESC, s.s_name
LIMIT 100;`,
		Rewritten: `WITH os AS (
  SELECT l1.l_orderkey AS ok, l1.l_linenumber AS ln, s.s_name AS sname,
         MIN(l2.l_suppkey) AS mn, MAX(l2.l_suppkey) AS mx
  FROM nation AS n
  JOIN supplier AS s ON s.s_nationkey = n.n_nationkey
  JOIN lineitem AS l1 ON l1.l_suppkey = s.s_suppkey
  JOIN orders AS o ON o.o_orderkey = l1.l_orderkey
  JOIN lineitem AS l2 ON l2.l_orderkey = o.o_orderkey
  WHERE n.n_name = 'SAUDI ARABIA'
    AND l1.l_receiptdate > l1.l_commitdate
    AND o.o_orderstatus = 'F'
  GROUP BY l1.l_orderkey, l1.l_linenumber, s.s_name),
ls AS (
  SELECT l1.l_orderkey AS ok, l1.l_linenumber AS ln,
         MIN(l2.l_suppkey) AS lmn, MAX(l2.l_suppkey) AS lmx
  FROM nation AS n
  JOIN supplier AS s ON s.s_nationkey = n.n_nationkey
  JOIN lineitem AS l1 ON l1.l_suppkey = s.s_suppkey
  JOIN orders AS o ON o.o_orderkey = l1.l_orderkey
  JOIN lineitem AS l2 ON l2.l_orderkey = o.o_orderkey
  WHERE n.n_name = 'SAUDI ARABIA'
    AND l1.l_receiptdate > l1.l_commitdate
    AND o.o_orderstatus = 'F'
    AND l2.l_receiptdate > l2.l_commitdate
  GROUP BY l1.l_orderkey, l1.l_linenumber)
SELECT os.sname AS s_name, COUNT(*) AS numwait
FROM os
JOIN ls ON ls.ok = os.ok AND ls.ln = os.ln
WHERE os.mn <> os.mx
  AND ls.lmn = ls.lmx
GROUP BY os.sname
ORDER BY numwait DESC, s_name
LIMIT 100;`,
	},
	{
		Num:   22,
		Title: "Global sales opportunity",
		Note: "The official text runs as written. Its derived table only selects a SUBSTRING and a column and " +
			"filters rows, so it is merged into the query; the AVG subquery runs first, as its own statement; and " +
			"the NOT EXISTS runs as an anti-join against orders through idx_orders_custkey, pushed with the " +
			"aggregation, which needs data nodes of 26.10.1 or later (older ones get the key list, over 1000 " +
			"keys).",
		Official: `SELECT custsale.cntrycode, COUNT(*) AS numcust, SUM(custsale.c_acctbal) AS totacctbal
FROM (SELECT SUBSTRING(c.c_phone, 1, 2) AS cntrycode, c.c_acctbal
      FROM customer AS c
      WHERE SUBSTRING(c.c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
        AND c.c_acctbal > (
          SELECT AVG(c2.c_acctbal) FROM customer AS c2
          WHERE c2.c_acctbal > 0.00
            AND SUBSTRING(c2.c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17'))
        AND NOT EXISTS (
          SELECT * FROM orders AS o WHERE o.o_custkey = c.c_custkey)
      ) AS custsale
GROUP BY custsale.cntrycode
ORDER BY custsale.cntrycode;`,
		Original: `SELECT custsale.cntrycode, COUNT(*) AS numcust, SUM(custsale.c_acctbal) AS totacctbal
FROM (SELECT SUBSTRING(c.c_phone, 1, 2) AS cntrycode, c.c_acctbal
      FROM customer AS c
      WHERE SUBSTRING(c.c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
        AND c.c_acctbal > (
          SELECT AVG(c2.c_acctbal) FROM customer AS c2
          WHERE c2.c_acctbal > 0.00
            AND SUBSTRING(c2.c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17'))
        AND NOT EXISTS (
          SELECT * FROM orders AS o WHERE o.o_custkey = c.c_custkey)
      ) AS custsale
GROUP BY custsale.cntrycode
ORDER BY custsale.cntrycode;`,
	},
}
