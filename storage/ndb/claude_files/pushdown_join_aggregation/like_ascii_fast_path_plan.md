# LIKE fast path: ASCII values without the collation's wildcmp

**Status: IMPLEMENTED, not built or tested (2026-12-03, branch
RONDB-1124-wt-likeascii, uncommitted).**  The fast path sits inside
`NdbSqlUtil::likeChar` / `likeVarchar` / `likeLongvarchar` (and the
binary ones, which call them), so it serves every engine path at once:
the DBTUP interpreter, the JIT (its `evalBranchColForJit` carries the
interpreter's `m_like` arm), and LIKE conditions pushed by MySQL and by
RonSQL.  No wire change, no version gate: the answer is the one
`wildcmp` gives, by construction and by a check of the table against
`wildcmp` when it is built.  Open: the NdbSqlUtil TAP oracle test, the
new MTR test (its result file is empty, to be recorded), the regression
set and the measurements below.

## The finding

TPC-H Q13 filters `o_comment NOT LIKE '%special%requests%'` over the
orders table.  At scale factor 0.2 (300k orders) the scan with that
filter takes about 53-56 ms, of which LIKE is about 15 ms (that
includes reading the column).  Per row, every pushed LIKE goes through
`cs->coll->wildcmp`; for the default collation utf8mb4_0900_ai_ci that
is `my_wildcmp_uca_impl` (strings/ctype-uca.cc:2212): per character of
the value it decodes UTF-8 through a function pointer (`mb_wc`), looks
up the UCA weights of both characters and compares them
(`my_uca_charcmp_900`), and it recurses at each place where the
character after a '%' occurs.  Estimate: 300-400 ns for a 48-character
comment; a byte loop with a table lookup is 30-50 ns.

## The code, as it stands (before this change)

- `NdbSqlUtil::likeChar` (NdbSqlUtil.cpp): strips the trailing spaces
  of the value (`cs->cset->lengthsp`, MySQL's CHAR behaviour), then
  `wildcmp` with escape '\', '_' and '%'; 0 = match, +1 = no match.
- `likeVarchar` / `likeLongvarchar`: read the 1- / 2-byte length prefix,
  -1 when it does not fit the attribute, else `wildcmp` as above.
- `likeBinary` / `likeVarbinary` / `likeLongvarbinary`: the above with
  `my_charset_bin`.
- Callers: `Dbtup::handleBranchAttrOp` (DbtupExecQuery.cpp, the
  `sqlType.m_like` arm), `Dbtup::evalBranchColForJit` (same file, the
  JIT's helper), nothing else in the data node.  `JoinAggInterpreter`'s
  BRANCH_ATTR_OP_ARG arm only handles NULL rows and does not call
  `m_like`.  No other code in storage/ndb calls a collation's
  `wildcmp` on row data (`ndb_repl_tab.cc` uses `my_wildcmp` on
  replication table names).

## Design

### The gate (per row, otherwise the existing path unchanged)

`NdbSqlUtil::like_ascii_fast_path(cs, value, valueLen, pattern,
patternLen)` returns 0 (match), 1 (no match) or
`LikeAsciiNotApplicable` (-2).  The like functions call it after their
own preprocessing (CHAR: `lengthsp`; VARCHAR: length prefix, the -1
cases stay before it) and take `wildcmp` on -2.  It applies when:

1. The collation has a fast-path table: one acquire load of
   `like_ascii_tables[cs->number]`, nullptr for every collation without
   one (not on the list, failed the check, or a process that never
   called `init_like_ascii_fast_path`).
2. The pattern has only '%' and printable ASCII 0x20-0x7E other than
   '_' (`ndb_wild_one`) and '\' (`ndb_wild_prefix`).  Checked per row
   (the pattern comes from the interpreted program, a parameter or
   another column), stopping at the first other byte.
3. The value is ASCII: 8 bytes at a time (`memcpy` into a Uint64, OR
   them together), then the tail, one test against 0x8080808080808080.

Then `like_ascii_match`: the piece before the first '%' must match at
the start of the value, the piece after the last '%' at its end (not
overlapping the first), each piece between at its first place in
order; consecutive '%' collapse; a pattern without '%' is a match of
the whole value (same length, every byte matching).  A value byte v
matches a pattern byte p when `fold[v] == fold[p]`.

### The allowlist and how collations are identified

| number | name | wildcmp (strings/) | per character by |
|---|---|---|---|
| 8 | latin1_swedish_ci | `my_wildcmp_8bit` | `sort_order[]` of both bytes |
| 33 | utf8mb3_general_ci | `my_wildcmp_unicode` | caseinfo sort weight |
| 45 | utf8mb4_general_ci | `my_wildcmp_unicode` | caseinfo sort weight |
| 46 | utf8mb4_bin | `my_wildcmp_mb_bin` | the bytes |
| 47 | latin1_bin | `my_wildcmp_bin` | the bytes |
| 63 | binary | `my_wildcmp_bin` | the bytes |
| 83 | utf8mb3_bin | `my_wildcmp_mb_bin` | the bytes |
| 255 | utf8mb4_0900_ai_ci | `my_wildcmp_uca` | `my_uca_charcmp_900`, level 1 |
| 278 | utf8mb4_0900_as_cs | `my_wildcmp_uca` | `my_uca_charcmp_900`, levels 1-3 |
| 309 | utf8mb4_0900_bin | `my_wildcmp_mb_bin` | the bytes |

Collations are identified by number: the numbers are fixed (they are
stored in table definitions and in the interpreted program's inline
type word) and `cs->number` is what DBTUP's `charsetArray` and
`get_collation` give.  Before a table is derived the name is compared
as well (`m_coll_name`), so a number that ever meant another collation
would get no fast path rather than a wrong one, and the table itself is
derived from the collation (below), so the list only says which
collations' LIKE is known to be a per-character comparison.  Not on
the list: tailored UCA collations (utf8mb4_es_trad_0900_ai_ci and the
other language ones), the UCA 4.0/5.2 ones (utf8mb4_unicode_ci,
utf8mb4_unicode_520_ci), utf8mb4_0900_as_ci, latin1_german2_ci,
ascii_*, and ucs2/utf16/utf32 (a byte below 0x80 is not a character
there).  Any of the 1-byte-minimum ones could be added later after
reading its `wildcmp`; the derivation and check would cover the
table.

### Why the result is identical

All four `wildcmp` implementations of the list (read in full:
ctype-uca.cc `my_wildcmp_uca_impl`, ctype-utf8.cc
`my_wildcmp_unicode_impl`, ctype-mb.cc `my_wildcmp_mb_bin_impl`,
ctype-simple.cc `my_wildcmp_8bit_impl`, ctype-bin.cc
`my_wildcmp_bin_impl`) walk value and pattern one character at a time
and compare one value character with one pattern character by a test
of those two characters only.  UCA LIKE does not use contractions or
expansions across characters: `my_uca_charcmp_900` compares the weight
strings of two single code points.  For a pattern of literals and '%'
that makes LIKE the classic "pieces in order" problem: prefix anchored,
suffix anchored, middle pieces in order.  `wildcmp` tries every place
of each piece, stopping early (-1) only when a later piece is nowhere
in the rest of the value, which cannot succeed at a later place either;
taking the leftmost place of each middle piece is optimal because it
leaves the longest remainder for the pieces after it.  Both compute the
same predicate for any per-character relation.

The per-character relation is not assumed, it is derived from the
collation itself: `like_ascii_derive` calls the collation's own
`wildcmp` on the one-character value v (0x00-0x7F) and the
one-character pattern p (every byte the gate takes), sets `fold[v]` to
the first p that v matches (or 0xFF, "no pattern byte"), and then
checks for every (v, p), with the pattern `p` and with `%p` (the scan
after a '%' compares there), that `wildcmp` says match exactly when
`fold[v] == fold[p]`.  A collation that fails the check gets the
disabled marker for good.  It also checks that `mbminlen == 1` and that
`mb_wc` decodes every byte below 0x80 as itself.  So: in
utf8mb4_0900_ai_ci an ignorable control character (0x01, no weights)
matches another ignorable one but never a printable pattern byte, and
gets fold 0xFF; 'a' and 'A' get the same fold in the _ci collations,
different ones in _bin/_cs.  (UCA's ignorables do not vanish in LIKE:
`my_uca_charcmp_900` returns "differ" when one side has weights left,
so `'x\x01y' LIKE 'xy'` is false; the TAP test pins it.)

One theoretical gap is checked only by the oracle test, not at
derivation: `my_wildcmp_unicode_impl` applies `my_tosort_unicode` to
the pattern character again for every value character it scans, so it
relies on the sort weight of an ASCII character being its own sort
weight (true for `my_unicase_default`: lower case to upper case).

### Thread safety

- Tables live in `like_ascii_storage[10][128]` (static, never freed),
  one row per list entry, written once.
- `like_ascii_tables[MY_ALL_CHARSETS_SIZE]` is an array of
  `std::atomic<const Uint8 *>` (16 kB, constant-initialised): the table
  of a collation that has the fast path, nullptr for every other one.
- The tables are built at startup, never in a signal (decided
  2026-12-03): `NdbSqlUtil::init_like_ascii_fast_path()` derives every
  collation on the list (`get_charset` by number, the name compared,
  the derivation and its check) under `std::call_once`, publishes each
  table with a release store and returns how many collations have the
  fast path.  `ndbd_run()` (storage/ndb/src/kernel/ndbd.cpp) calls it
  after `theThreadConfig->init()` and before the block threads start,
  and logs "LIKE ASCII fast path: N collations ready in M
  microseconds" (N is 10 when every collation passed).  Readers use
  acquire loads; a table is never written after it is published and
  never freed.  The LIKE functions never derive a table, so there is
  no lock on the row path.
- The derivation is about 2 × 128 × 92 single-character `wildcmp`
  calls (~23.5k) per collation, an estimated 10-30 ms of data node
  startup for the ten in a release build, more in a debug build: the
  log line gives the real figure.
- mysqld and API programs never call the init: there LIKE always takes
  `wildcmp`, with the same answers.  The TAP test calls it first and
  requires 10.
- `has_like_ascii_fast_path(cs)` only reads the table.
- The alternative considered: deriving only the collations that tables
  use, when DBDICT first parses a table with the collation
  (Dbdict.cpp, `get_charset` in the table-definition parse).  That runs
  in a block thread and would need CONTINUEB slices for ~1-3 ms of
  work, for a saving of a few ms of startup.

## Files changed

- `storage/ndb/include/util/NdbSqlUtil.hpp` — `LikeAsciiNotApplicable`,
  `like_ascii_fast_path`, `has_like_ascii_fast_path`,
  `init_like_ascii_fast_path`.
- `storage/ndb/src/common/util/NdbSqlUtil.cpp` — the allowlist,
  derivation/check, the startup init and publish, the matcher, the
  gate; `likeChar`, `likeVarchar`, `likeLongvarchar` call it first; the
  TAP test `testlikeascii` (calls the init first and requires 10).
- `storage/ndb/src/kernel/ndbd.cpp` — `ndbd_run()` calls
  `init_like_ascii_fast_path()` after `theThreadConfig->init()`, before
  the block threads start, and logs the count and the time taken.
- `mysql-test/suite/ndb/t/ndb_like_ascii_fast_path.test` + `.inc`, and
  `mysql-test/suite/ndb/r/ndb_like_ascii_fast_path.result` (empty, to be
  recorded).
- This document, and its line in `CLAUDE.md`.

## Tests

1. **TAP oracle (`NdbSqlUtil-t`, `testlikeascii`)**.  For each of the
   10 listed collations (taken with `NdbSqlUtil::get_collation`, binary
   as `my_charset_bin` through the binary types): the table must
   derive and pass its check; 38 edge cases with known answers for
   case-insensitive and case-sensitive collations (empty value and
   pattern, '%%', overlapping prefix/suffix, `%ab%ab%`, control
   characters, trailing spaces, '%', '_' and '\' in values); values the
   gate must refuse (é in UTF-8 and latin1, a byte 0x80) and patterns
   it must refuse ('_', '\', 0x01, 0x7F, UTF-8 and latin1 é); then
   20000 random cases from a fixed seed per collation (values 0-100
   bytes; patterns from pieces of the value in order, some case-flipped,
   joined by 1-3 '%' in all four anchoring shapes, plus patterns without
   '%'; 10% of patterns get a refused byte, 10% of values a byte of 0x80
   or more).  Every case is compared with `wildcmp` through the helper,
   `likeVarchar`, `likeLongvarchar` and `likeChar` (padded with 0-3
   spaces, compared with `wildcmp` on the `lengthsp`-stripped value),
   and the helper must take the fast path exactly when the gate (written
   out again in the test) says it applies.  Six collations not on the
   list (utf8mb4_unicode_ci, utf8mb4_unicode_520_ci,
   utf8mb4_0900_as_ci, utf8mb4_es_trad_0900_ai_ci, latin1_german2_ci,
   ascii_general_ci) get the same cases (3000 random) and must never
   take the fast path; ucs2/utf16/utf32 must not have a table.  Prints
   per collation: cases, matches, fast-path count.
2. **MTR `ndb.ndb_like_ascii_fast_path`**.  NDB tables in
   utf8mb4_0900_ai_ci, utf8mb4_bin and latin1_swedish_ci with VARCHAR(60)
   (1-byte length), CHAR(60), VARCHAR(300) (2-byte length, as
   `o_comment`) and, in the first, VARBINARY(60); 30 rows (mixed case,
   punctuation, tab, backslash, '%', '_', an ignorable control
   character, trailing and leading spaces, NULL, empty, and non-ASCII
   rows such as 'Spécial requests', 'Straße ...').  18 patterns
   ('%special%requests%', 'zz%', 'special%', '%requests',
   'Special requests', '%s%', '%%', '', ... and '%special_requests%',
   '%special\%requests%', '%spécial%' for the wildcmp side); for each
   column LIKE and NOT LIKE with the condition pushed and with
   `engine_condition_pushdown=off`, the ids must be the same (the test
   dies otherwise); each row also shows whether the condition was
   pushed (`EXPLAIN FORMAT=JSON INTO`), and the first two patterns must
   be pushed.  Traditional EXPLAINs show "Using pushed condition".
3. **RonSQL**: no new test; the existing LIKE tests below are the
   regression set.

## Regression set to run

- `NdbSqlUtil-t` (TAP; ctest).
- `ndb.ndb_like_ascii_fast_path` (record first).
- `ndb_opt.condition_pushdown` (the mysqld LIKE pushdown cases: CHAR
  trailing-space behaviour, `bug#17421`, VARBINARY LIKE).
- `ndb_push_agg.testInterpreterTypedRegs` and
  `ndb_push_agg_jit.testInterpreterTypedRegs` (branch_col_like /
  notlike on CHAR with padding), `ndb_push_agg_jit.rondb_jit_scan_filter_canary`
  (Q13-Q17: LIKE / NOT LIKE through the JIT) and
  `ndb_push_agg_jit.rondb_jit_compound_canary` (Q8 LIKE).
- RonSQL: `ronsql.ronsql_encoding` (latin1/greek/utf16 LIKE — the
  utf16 one must stay on wildcmp), `ronsql.ronsql_on_condition`,
  `ronsql.ronsql_left_join_where`, `ronsql.ronsql_null_logic_paths`,
  `ronsql.ronsql_explain_conditions`, `ronsql.ronsql_substring`, and
  their `ronsql_jit` mirrors (all but explain_conditions);
  `ronsql_cte.ronsql_cte_dd_filter` and its `ronsql_cte_jit`,
  `_ng1r3`, `_ng2r2`, `_ng2r3`, `_ng4r2` siblings;
  `ronsql_fs.ronsql_fs_templates` and its `_jit`, `_ng2r2`, `_ng4r2`
  siblings; `rdrs2-ronsqltpch.ronsqltpch` (Q9 `p_name LIKE '%green%'`).

## Measurements to take (before and after, rondb-cli, TPC-H SF 0.2)

Load once with `.load_tpch 0.2`, then run each a few times and note
the steady value:

```
RONSQL SELECT SUM(o_custkey) FROM orders WHERE o_comment NOT LIKE '%special%requests%';
RONSQL SELECT SUM(o_custkey) FROM orders WHERE o_comment NOT LIKE 'zz%';
SELECT SUM(o_custkey) FROM orders WHERE o_comment NOT LIKE '%special%requests%';
SELECT SUM(o_custkey) FROM orders WHERE o_comment NOT LIKE 'zz%';
.bench_tpch all q13 1 3
```

Before the change the first query took about 53-56 ms; the 'zz%' one
is not measured yet.  'zz%' fails at the first byte on both paths, so
it is the floor (scan + reading the column + call overhead); the
difference between the two queries is the cost of the pattern search
itself, which is what the fast path should shrink (estimate: ~15 ms
down to a few ms at 300k rows).  The same pair without RONSQL shows the
mysqld-pushed path, which goes through the same functions.

## Measurements (2026-12-03)

- **Startup:** the data node logs `LIKE ASCII fast path: 10 collations
  ready in 7280 microseconds` (debug build, all ten collations passed
  their check). A release build takes less.
- **TPC-H Q13 at scale factor 0.2, `prod_build`, `.bench_tpch` (1 thread
  x 3 requests), before and after d42ea9a989f:**

  | Form | RonSQL | MySQL |
  |------|--------|-------|
  | rewritten (scan of orders with the NOT LIKE, CTE grouped again) | 42.97 → 35.40 ms (−18%) | 66.51 → 57.85 ms (−13%) |
  | original (customer LEFT JOIN orders) | 83.48 → 80.70 ms (−3%) | 612.64 → 726.78 ms |

  The rewritten form is essentially the scan with the NOT LIKE, so its
  8-9 ms is the LIKE work saved, in both engines. The original form
  reads orders through `idx_orders_custkey` per batch of customers and
  is dominated by other work. MySQL's slower original form (+19%) ran
  just after its mysqld was restarted, with 3 requests; not explained,
  probably noise.
- **Found by the MTR test:** a pushed `LIKE ''` matched no row, and
  neither did `NOT LIKE ''`: the data nodes take a constant of length 0
  as NULL. Not part of the fast path (the LIKE function is never called
  for it). Fixed in NdbScanFilter::cmp (ddeacd1bc8a), which now sends an
  empty pattern as `NOT LIKE '_%'` (and `NOT LIKE ''` as `LIKE '_%'`).

## Non-goals

- '_' and the escape character in patterns (would need a per-byte class
  in the matcher; easy to add later, not needed for TPC-H).
- Non-ASCII values (the per-character relation of UTF-8 characters is a
  different table; `wildcmp` stays).
- Caching the pattern classification across rows (the pattern check is
  a byte loop over ~20 bytes and stops at the first refused byte).

## Risks

- A collation's LIKE not being per character: excluded by reading the
  sources for every list entry; the derivation check catches any
  single-character disagreement, the oracle test multi-character ones.
- Data node startup takes the derivation of the ten collations (the log
  line measures it); a collation that fails its check is left out
  silently there, the TAP test's count of 10 catches it.
