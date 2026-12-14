/*
   Copyright (c) 2024, 2024, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is also distributed with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have included with MySQL.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

#ifndef STORAGE_NDB_SRC_RONSQL_RONSQLCOMMON_HPP
#define STORAGE_NDB_SRC_RONSQL_RONSQLCOMMON_HPP 1

#include <atomic>
#include <cstring>
#include <ostream>
#include <string>
#include <NdbTick.h>
#include "Ndb.hpp"
#include "NdbOperation.hpp"
#include "mysql_time.h"
#include "storage/ndb/plugin/ndb_require.h"
using ndbcluster::ndbrequire;

#include "ArenaMalloc.hpp"
#include "LexString.hpp"

#define ARRAY_LEN(x) (sizeof(x) / sizeof(x[0]))

typedef Int32 TokenKind; /* The type of the T_* values used to indicate token
                          * type. These values are also used in the parse tree.
                          */

class RdrsSchemaCache;  // Forward declaration — optional, for index list caching
class CappedOStream;    // RDRS's response buffer (capped_ostream.hpp), X-7

/*
 * Per-request phase timing statistics.  All *_us values are microseconds
 * from a monotonic clock.  A phase that did not run for the given query
 * shape stays 0.  On internal retries (ronsql_op), values reflect the LAST
 * attempt; attempts counts how many attempts ran (1 = no retry), and
 * retry_ndb is the NDB error code of the last attempt that failed with a
 * retryable error (0 = none, or a retry without an NDB error).  Capture
 * sites are compiled in only under RONSQL_PHASE_STATS (RonSQLPerf.hpp,
 * default on) and additionally require this sink to be non-NULL on
 * RonSQLExecParams::phase_stats.
 *
 * Phase meanings per execution path:
 * - join/CTE aggregate path: ndbprep = NdbQueryBuilder::prepare;
 *   send = trans->execute; firstbatch = wait for the first result row
 *   (data-node execution incl. CTE materialization); drain = remaining
 *   rows; print = ResultPrinter.
 * - pass-through (non-aggregate) path: send = trans->execute;
 *   firstbatch = first nextResult; drain = remaining rows; print stays 0
 *   (rows are printed inside the drain loop).
 * - single-table path: ndbprep = scan-op definition (bounds, filter,
 *   aggregation code); firstbatch = DoAggregation (the NDB API fuses
 *   send + execute + drain); send/drain stay 0.
 * - single-table pass-through scan arm: like the pass-through path
 *   (ndbprep = scan-op definition + getValue wiring; send / firstbatch /
 *   drain split; rows printed inside the drain, print stays 0).
 * - single-table pass-through PK-lookup arm: ndbprep = lookup-op
 *   definition; firstbatch = execute(Commit) (the NDB API fuses send +
 *   read); send/drain stay 0; rows is 0 or 1.
 *
 * rows (rows_drained) is what RonSQL consumed; fetched (rows_fetched) is
 * what the data nodes shipped for it, on every path.  An ordered LIMIT
 * scan drains LIMIT rows but fetches up to one batch per fragment, so
 * fetched / rows shows batch over-read (m3_run6_plan.md C3).
 */
struct RonSQLPhaseStats
{
  Uint64 parse_us = 0;      // lex + parse + ORDER BY alias resolution
  Uint64 analyze_us = 0;    // CTE / subquery / SELECT-subquery analysis
  Uint64 load_us = 0;       // NDB dictionary access (schema load)
  Uint64 plan_us = 0;       // CTE shape validation + index/filter planning
  Uint64 compile_us = 0;    // agg-program compile + linked projections
  Uint64 prepare_us = 0;    // RonSQLPreparer constructor total
  Uint64 subquery_us = 0;   // execute_subqueries + result substitution
  Uint64 ndbprep_us = 0;    // NdbQueryBuilder::prepare / scan-op definition
  Uint64 send_us = 0;       // transaction execute (send + first wait)
  Uint64 firstbatch_us = 0; // wait for the first result row / DoAggregation
  Uint64 drain_us = 0;      // drain of the remaining result rows
  Uint64 print_us = 0;      // result formatting into the output stream
  Uint64 close_us = 0;      // scan / query close and closeTransaction,
                            // summed: an early close (LIMIT reached with
                            // fragment scans still open) waits for the
                            // data nodes; part of execute_us
  Uint64 execute_us = 0;    // RonSQLPreparer::execute total
  Uint64 rows_drained = 0;  // rows pulled from the NDB API (aggregate
                            // records on the agg path, result rows on the
                            // pass-through path; 0 on the fused
                            // single-table path)
  Uint64 rows_fetched = 0;  // rows the NDB API received for the last
                            // attempt: the Ndb::ReadRowCount delta (one
                            // per TRANSID_AI, i.e. per scanned or read
                            // row; mysqld's ndb_api_read_row_count)
  Uint32 attempts = 0;      // ronsql_op attempts (1 = no retry)
  Uint32 retry_ndb = 0;     // NDB error code that made the last retry
                            // (0 = no retry, or one without an NDB code)
};

/*
 * RONDB-1135: AVRO(column) in the SELECT list of a pass-through query.
 * Hopsworks stores complex features (arrays, structs) Avro-encoded in
 * BINARY / VARBINARY columns.  A plain projection of such a column prints
 * the raw bytes (base64 under JSON); AVRO(column) instead prints the JSON
 * value the Avro decoding gives, the same value the RDRS feature_store and
 * batch_feature_store endpoints return for the feature.
 *
 * The table of the column names the Hopsworks feature group, whose Avro
 * schema RDRS has in its feature store metadata cache, and the decoder is
 * a Go library linked into RDRS, so RonSQL leaves both to its embedder
 * through this interface.  Without one (RonSQLExecParams::avro_decoder ==
 * NULL, e.g. ronsql_cli) a query using AVRO() fails as unsupported.
 *
 * Both methods report a failure by throwing RonSQLPermanentError (declared
 * below) with a message naming the column.
 */
class RonSQLAvroDecoder
{
public:
  virtual ~RonSQLAvroDecoder() {}
  /*
   * Prepare time: find the Avro schema of `column` of table `table` in
   * `database`.  Returns a handle for decode(), valid until this decoder is
   * destroyed.
   */
  virtual const void* prepare_column(const char* database,
                                     const char* table,
                                     const char* column) = 0;
  /*
   * Print time: decode one non-NULL value of a prepared column, replacing
   * `json` with the JSON text of the decoded value (UTF-8).
   */
  virtual void decode(const void* column_handle,
                      const unsigned char* bytes,
                      size_t len,
                      std::string& json) = 0;
};

// Request-local allocation fault injection for C++ tests. A zero fail_on only
// counts allocations; otherwise exactly that matching allocation returns NULL.
// Keep counting after the failure so tests can detect an unexpected retry.
struct RonSQLAllocationTestHook
{
  enum class Site
  {
    DECIMAL_BUFFER,
    PARSER_STACK,
    LEXER,
#ifdef ERROR_INSERT
    // Every allocation from the request arena (RonSQLExecParams::amalloc),
    // the three sites above included: while a RonSQLPreparer lives, the
    // arena asks the hook first (RonSQLArenaTestHookScope).  ERROR_INSERT
    // builds only, as ArenaMalloc's fail hook.
    ARENA,
#endif
  };
  Site site;
  size_t fail_on = 0;
  size_t attempts = 0;

  bool should_fail(Site allocation_site) noexcept
  {
    if (allocation_site != site) return false;
    ++attempts;
    return fail_on != 0 && attempts == fail_on;
  }

#ifdef ERROR_INSERT
  // The ArenaMalloc::FailHook of Site::ARENA; ctx is the hook.
  static bool arena_should_fail(void* ctx) noexcept
  {
    return static_cast<RonSQLAllocationTestHook*>(ctx)->should_fail(
        Site::ARENA);
  }
#endif
};

#ifdef ERROR_INSERT
// Site::ARENA: makes the arena call the hook before each allocation, from
// construction to destruction.  RonSQLPreparer holds one, so the hook
// covers each attempt from parsing to the end of execution, an attempt
// whose constructor throws included.  Does nothing for another site or
// without a hook.
class RonSQLArenaTestHookScope
{
public:
  RonSQLArenaTestHookScope(ArenaMalloc* arena,
                           RonSQLAllocationTestHook* hook) noexcept
    : m_arena(NULL)
  {
    if (arena != NULL && hook != NULL &&
        hook->site == RonSQLAllocationTestHook::Site::ARENA)
    {
      arena->set_fail_hook(&RonSQLAllocationTestHook::arena_should_fail,
                           hook);
      m_arena = arena;
    }
  }
  ~RonSQLArenaTestHookScope()
  {
    if (m_arena != NULL) m_arena->set_fail_hook(NULL, NULL);
  }
  RonSQLArenaTestHookScope(const RonSQLArenaTestHookScope&) = delete;
  RonSQLArenaTestHookScope& operator=(const RonSQLArenaTestHookScope&) =
      delete;
private:
  ArenaMalloc* m_arena;
};
#endif

struct RonSQLExecParams
{
  char* sql_buffer = NULL;
  size_t sql_len = 0;
  ArenaMalloc* amalloc = NULL;
  Ndb* ndb = NULL;
  // Optional C++ test hook; not exposed through SQL or HTTP. The caller owns
  // the hook and keeps it alive throughout preparation, execution and retries.
  RonSQLAllocationTestHook* allocation_test_hook = NULL;
  enum class ExplainMode
  {
             // SELECT causes: | EXPLAIN SELECT causes: | Ndb connection required:
    ALLOW,   // SELECT         | EXPLAIN SELECT         | Yes
    FORBID,  // SELECT         | Exception              | Yes
    REQUIRE, // Exception      | EXPLAIN SELECT         | No
    REMOVE,  // SELECT         | SELECT                 | Yes
    FORCE,   // EXPLAIN SELECT | EXPLAIN SELECT         | No
  };
  ExplainMode explain_mode = ExplainMode::ALLOW;
  std::basic_ostream<char>* out_stream = NULL;
  // X-6: the caller discards out_stream when the statement fails, as
  // execute_subqueries does with the private buffer of a subquery.  A
  // retryable error then stays retryable after output was written: the
  // retry cannot repeat anything that reached a client.  X-7: RDRS's
  // ronsql_op sets it when it rewinds rewindable_out_stream between
  // attempts; ronsql_cli leaves it false (stdout cannot be taken back).
  bool output_discardable = false;
  // X-7, only used with RDRS: out_stream, when it is RDRS's response
  // buffer, which sends nothing before ronsql_op returns.  ronsql_op
  // rewinds it to its size before the first attempt when it retries the
  // statement, and sets output_discardable.
  CappedOStream* rewindable_out_stream = nullptr;
  enum class OutputFormat
  {
    JSON,          // Output a JSON representation of the result set or EXPLAIN
                   // output. Characters with code point U+00a0 and above are
                   // encoded as UTF-8.
    JSON_ASCII,    // Output a JSON representation of the result set or EXPLAIN
                   // output. Characters with code point U+00a0 and above are
                   // encoded using \u escape sequences, meaning the output stream
                   // will only contain ASCII characters 0x0a, 0x20 -- 0x7e.
    TEXT,          // For query output, mimic mysql tab-separated output with
                   // headers. For EXPLAIN output, use a plain text format.
    TEXT_NOHEADER, // Same as TEXT, except suppress the header line for query
                   // output.
  };
  // Binary pass-through values (BINARY / VARBINARY columns projected as
  // they are, RONDB-1124 M1.4): under JSON and JSON_ASCII a base64 string
  // (RFC 4648 with padding, no line breaks — the RDRS pk-read convention);
  // under TEXT the raw bytes with the mysql client's batch-mode escaping
  // (NUL, tab, newline and backslash as \0 \t \n \\).  BLOB / TEXT
  // columns are not supported in pass-through results.
  OutputFormat output_format = OutputFormat::JSON;
  // O-11: under JSON and JSON_ASCII each result row is an object keyed by
  // the output names, so a statement with two outputs of the same name is
  // refused (a JSON reader keeps one of the two values).  The caller sets
  // this when it reads the values of a row by position instead, as
  // execute_subqueries does with the output of a subquery.
  bool outputs_read_by_position = false;
  std::basic_ostream<char>* err_stream = NULL;
  const char* operation_id = NULL; // Only used with RDRS
  // Rate limit identity (RONDB-978), only used with RDRS: when set, every
  // NdbTransaction the executor starts is tagged via setUserId() so the
  // data nodes account the query's usage against this user's rate limits.
  const char* rate_limit_identity = NULL;
  Uint32 rate_limit_identity_len = 0;
  bool* do_explain = NULL; // If not NULL, use this to inform the caller whether
                           // we EXPLAIN. This is needed by RDRS to determine
                           // content type.
  RdrsSchemaCache* schema_cache = nullptr;  // Optional: avoids dict->listIndexes()
  RonSQLPhaseStats* phase_stats = nullptr;  // Optional: per-phase timing sink
                                            // (captured only when non-NULL and
                                            // RONSQL_PHASE_STATS is compiled in)
  RonSQLAvroDecoder* avro_decoder = NULL;   // Optional: enables AVRO() in the
                                            // SELECT list (RONDB-1135), only
                                            // used with RDRS
  // RONDB-1124 (dynamic_first_match_plan.md): dynamic first match on the
  // leaf of a NOT EXISTS joined to the inner table, for a statement
  // without the DYN_FIRST_MATCH hint.  RDRS sets it from
  // RonSQL.DynamicFirstMatch.
  bool dynamic_first_match = true;
  // RONDB-1124 (output): set by ronsql_op when the statement fails
  // permanently, so the HTTP layer can report the error class (status code,
  // X-RonSQL-Error-Class) and the NDB error code (X-RonSQL-NDB-Error)
  // without parsing the message.
  const char* error_class = NULL;
  int error_ndb_code = 0;
  /*
   * RONDB-1124 (ronsql_release_plan.md B2): the statement's limits.
   *  - deadline_ms: when the statement must end, on the clock of
   *    NdbTick_CurrentMillisecond(); 0 means none.  The caller starts the
   *    clock (RDRS when it accepts the request, so time in the queue
   *    counts).
   *  - timeout_ms: the timeout the deadline came from, for messages only.
   *  - cancel: when set by another thread, the statement is cancelled
   *    (RDRS: the client went away; ronsql_cli: SIGINT).
   * RonSQLPreparer::execute() installs the deadline and the flag on the
   * Ndb object while it executes (Ndb::setStatementLimits), so a wait for
   * scan results ends with NDB error 4043 or 4044, and RonSQL checks them
   * between its phases, before each subquery and every 1024 rows.  The
   * statement then fails with a TIMEOUT or CANCELLED error, which is
   * never retried.  A subquery runs with its statement's limits.
   */
  Uint64 deadline_ms = 0;
  Uint32 timeout_ms = 0;
  const std::atomic<bool>* cancel = nullptr;
  static const Uint32 ARENA_MALLOC_PAGE_SIZE = 2048;
};

// Forward declaration used in struct Outputs below
class AggregationAPICompiler_Expr;

// structs for parse tree

struct ConditionalExpression;  // an EXPRESSION output holds one

struct Outputs
{
  enum class Type
  {
    COLUMN,
    AGGREGATE,
    AVG,
    SUBQUERY_AGG,
    // RONDB-1124: arithmetic over aggregates and constants, as in
    // SUM(a) / SUM(b) or 100.00 * SUM(a) / COUNT(*).  The data nodes
    // compute the aggregates; the result printer computes the value of
    // each group from them.
    EXPRESSION,
    // RONDB-1124: arithmetic over columns, as in a * (1 - b).  An output
    // of the body of a derived table only: merge_derived_table() puts the
    // expression where the query on the derived table loads the output
    // in an aggregate function.
    COLUMN_EXPRESSION,
  };
  Type type;
  LexString output_name;
  union
  {
    struct
    {
      Uint32 col_idx;
      // SUBSTRING(column, substr_pos [, substr_len]) of the column, a
      // GROUP BY key of an aggregate query (RONDB-1167).  substr_pos 0 is
      // the column itself; substr_len 0 a substring to the end of the
      // value.  col_idx is the column in both cases.
      Uint32 substr_pos;
      Uint32 substr_len;
      // EXTRACT(unit FROM column) of the column, a GROUP BY key of an
      // aggregate query (RONDB-1124): the unit as NdbAggregator takes it
      // (AGG_GB_EXTRACT_YEAR), or 0 when the output is not an EXTRACT.
      // An output is a SUBSTRING or an EXTRACT of its column, not both.
      Uint32 extract_unit;
    } column;
    struct
    {
      TokenKind fun;
      AggregationAPICompiler_Expr* arg;
      Uint32 agg_index;
      bool implicit_scalar_pair_op;
    } aggregate;
    struct
    {
      AggregationAPICompiler_Expr* arg;
      Uint32 agg_index_sum;
      Uint32 agg_index_count;
    } avg;
    struct
    {
      struct SelectStatement* stmt;  // parsed inner SELECT
      Uint32 agg_index;             // assigned during compilation
    } subquery_agg;
    struct
    {
      // The tree HAVING uses for arithmetic: T_PLUS, T_MINUS (unary with
      // a NULL left side), T_MULTIPLY and T_SLASH over T_INT and T_FLOAT
      // constants and aggregates.  An aggregate is a T_SUM, T_MIN, T_MAX,
      // T_COUNT or T_AVG node with having_agg, registered with the
      // aggregate compiler when it was parsed.
      struct ConditionalExpression* expr;
    } expression;
    struct
    {
      // The expression, and the aggregate compiler of the derived table's
      // body that it was built in.  The compiler is kept here: the parser
      // has one slot for the compiler of an inner statement, which a
      // subquery in the body's WHERE takes over.
      AggregationAPICompiler_Expr* arg;
      class AggregationAPICompiler* agg;
    } column_expression;
  };
  struct Outputs* next;
};

struct SelectStatement;  // forward declaration for subquery support

struct ConditionalExpression
{
  // Original SQL for a WHERE root or an operand of AND, set by the grammar.
  // Read only for original WHERE conjuncts, before inner-query rewrites.
  // Other nodes, including synthetic nodes, need not have a valid span.
  LexString conjunct_sql;
  TokenKind op;
  union
  {
    struct
    {
      struct ConditionalExpression* left;
      struct ConditionalExpression* right;
    } args;
    Uint32 col_idx;
    Int64 constant_integer;
    struct
    {
      double dbl;
      LexString ls;
    } constant_float;
    struct
    {
      struct ConditionalExpression* arg;
      bool null;
    } is;
    struct
    {
      struct ConditionalExpression* arg;
      TokenKind interval_type;
    } interval;
    struct
    {
      TokenKind interval_type;
      struct ConditionalExpression* arg;
    } extract;
    // op == T_SUBSTRING: SUBSTRING(arg, pos, len), built by
    // RonSQLPreparer::Context::substring().
    struct
    {
      struct ConditionalExpression* arg;  // The column, a T_IDENTIFIER
      Uint32 pos;                         // First character, from 1
      Uint32 len;                         // Characters; 0: up to the end
    } substring;
    LexString string;
    MYSQL_TIME mysql_time;
    struct
    {
      Uint32 agg_index;   // register in m_regs_a (SUM, COUNT, MIN, MAX, or AVG sum)
      Uint32 agg_index2;  // only for AVG: the count register
      // O-8: SUM, COUNT, MIN, MAX and AVG: the argument, from whose
      // column ResultPrinter takes the type HAVING compares the result
      // as; NULL for COUNT(*).  Not set for an output alias
      // (T_IDENTIFIER), whose output has it.
      AggregationAPICompiler_Expr* arg;
    } having_agg;
    struct
    {
      SelectStatement *stmt;  // op == T_EXISTS or I_SUBQUERY; for
                              // op == I_CTE_SCALAR the body of the CTE
                              // that the subquery became
    } subquery;
    struct
    {
      struct ConditionalExpression *expr;
      SelectStatement *stmt;  // op == I_IN_SUBQUERY
    } in_subquery;
    struct
    {
      TokenKind cmp_op;                        // Original comparison operator
      struct ConditionalExpression* cmp_expr;   // Outer column being compared
      struct ConditionalExpression* key_expr;   // Outer correlation key column
      SelectStatement* stmt;                    // Rewritten inner query
    } corr_scalar;
  };
};

struct GroupbyColumns
{
  Uint32 col_idx;
  // GROUP BY SUBSTRING(column, substr_pos [, substr_len]), as for
  // Outputs::column: substr_pos 0 is GROUP BY the column itself.
  Uint32 substr_pos;
  Uint32 substr_len;
  // GROUP BY EXTRACT(unit FROM column), as for Outputs::column: 0 is no
  // EXTRACT.
  Uint32 extract_unit;
  struct GroupbyColumns* next;
};

struct OrderbyColumns
{
  enum class Kind { TABLE_COLUMN, OUTPUT_REF };
  Kind kind;
  union {
    Uint32 col_idx;      // TABLE_COLUMN: index into m_columns
    Uint32 output_idx;   // OUTPUT_REF: index into SELECT outputs list
  };
  bool ascending;
  struct OrderbyColumns* next;
};

/* A single index name in a FORCE/USE/IGNORE INDEX hint list. */
struct IndexHintList
{
  LexCString index_name;
  struct IndexHintList* next;
};

struct TableRef
{
  LexCString database;     /* database name, or {NULL, 0} if unqualified */
  LexCString name;         /* table name */
  LexCString alias;        /* alias, or same as name if no alias */
  /* MySQL-style index hint attached to this table reference.  Honored only
   * for root-table scans (main-query root and CTE-body root); a hint on a
   * joined table is rejected at prepare time.  USE with an empty
   * hint_indexes list means "use no index" (force a table scan). */
  /* Enumerator names are prefixed to avoid clashing with NONE / FORCE /
   * USE / IGNORE preprocessor macros pulled in by MySQL/NDB headers. */
  enum class HintKind : Uint8 { HINT_NONE = 0, HINT_FORCE, HINT_USE, HINT_IGNORE };
  HintKind hint_kind = HintKind::HINT_NONE;
  IndexHintList* hint_indexes = NULL;
};

struct JoinCondition
{
  LexCString child_table;  /* child table alias/name */
  LexCString child_column; /* child column name */
  LexCString parent_table; /* parent table alias/name */
  LexCString parent_column;/* parent column name */
  struct JoinCondition *next;  /* for multi-column ON conditions */
};

struct JoinClause
{
  /* ANTI_JOIN (RONDB-1167) and SEMI_JOIN are not written in SQL:
   * RonSQLPreparer::exists_as_join() makes one of a NOT EXISTS or an
   * EXISTS subquery.  The result has the rows of the tables before it
   * that have no match (ANTI_JOIN) or a match (SEMI_JOIN, once each) in
   * `table`; `table` gives it no column. */
  enum JoinType { INNER_JOIN, LEFT_OUTER_JOIN, ANTI_JOIN, SEMI_JOIN };
  JoinType join_type;
  TableRef table;
  JoinCondition *conditions;  /* linked list of ON conditions */
  struct JoinClause *next;
  /* RONDB-1167: what the ON clause has beside `conditions`, ANDed: an
   * equality of two columns of which one is written without its table, and
   * conditions that are no equality of two columns (TPC-H Q13:
   * ON c_custkey = o_custkey AND o_comment NOT LIKE '...').  NULL for an ON
   * clause of qualified equalities only.
   * RonSQLPreparer::link_on_conditions() resolves it once the tables are
   * known: an equality between the joined table and a table before it
   * becomes a JoinCondition, and what is left is moved to the WHERE (INNER
   * JOIN) or stays here as the filter on the joined table (LEFT JOIN). */
  struct ConditionalExpression* on_expression = NULL;
};

struct CteDefinition;
class AggregationAPICompiler;

/* One name of the column list of a derived table, (SELECT ...) AS x (a, b). */
struct DerivedColumnName
{
  LexCString name;
  struct DerivedColumnName* next;
};

struct SelectStatement
{
  bool do_explain = false;
  CteDefinition* cte_list = NULL;  // Linked list of CTE definitions (WITH clause)
  Outputs* outputs = NULL;
  LexCString table = LexCString{NULL, 0};
  TableRef *root_table = NULL;
  JoinClause *joins = NULL;
  struct ConditionalExpression* where_expression = NULL;
  struct GroupbyColumns* groupby_columns = NULL;
  struct ConditionalExpression* having_expression = NULL;
  struct OrderbyColumns* orderby_columns = NULL;
  Int64 limit = -1; // -1 means no limit
  Int64 frags_per_worker = 0; // FRAGS_PER_WORKER hint: root fragments bundled
                              // per SPJ worker for aggregate pushed queries.
                              // 0 = unset; the NDB API normalizes and clamps.
  Int64 parallel_scans = 0; // PARALLEL_SCANS hint: fragment scans
                                 // the statement may run at once.  0 = unset.
  Int64 dynamic_first_match = -1; // DYN_FIRST_MATCH hint: 1 or 0, -1 =
                                  // unset (RonSQLExecParams decides).
  Int32 sentinel_agg_slot = -1; // Hidden COUNT slot for cross-table filter
                                // semantics: groups where this is 0 had no
                                // rows pass the filter and must be suppressed.
  // Single-row key-lookup CTE body (cte_single_row_kernel_plan.md).
  // Meaningful only on a CTE body statement: a non-aggregating
  // single-table body whose WHERE binds the full primary key by
  // equality with constants (enforced at plan time in
  // enforce_single_row_cte_body).  Emitted with the CTE_SINGLE_ROW
  // kernel mode: every projected column a GROUP BY column, zero
  // aggregate slots, subset-key CTE_LOOKUP consumers.  Set by
  // detect_single_row_ctes() during parse(); no AST rewrite.
  bool is_single_row_cte = false;
  // RONDB-1124: this statement was a scalar subquery of the main WHERE
  // that reads a CTE, and is now the body of a CTE at the end of the WITH
  // list (RonSQLPreparer::rewrite_cte_scalar_subqueries()).  The CTE is
  // emitted with CTE_EXPORT_SCALAR, so that the filter of the main
  // query's CTE scan reads its result as a linked column.
  bool is_scalar_subquery_cte = false;
  // The scope of the authorization inventory this statement was parsed in
  // (RonSQLPreparer::m_access_scopes); 0 for the main statement.
  Uint32 access_scope = 0;
  char* sql_begin = NULL;  // Start of inner query SQL (points into original buffer)
  char* sql_end = NULL;    // End of inner query SQL
  // Original SELECT list, retained for subquery decorrelation.
  LexString select_list_sql = {NULL, 0};

  // Aggregator program compiled while parsing this SELECT body. Populated
  // by the cte_def / subquery grammar actions via the value returned from
  // Context::leave_subquery(). The main query's aggregator lives on
  // QueryScope::agg and is not stored here.
  AggregationAPICompiler* agg = NULL;

  // RONDB-1167: FROM (SELECT ...) [AS] alias [(name, ...)], a derived
  // table.  Only the main statement has one: its body, its alias and the
  // names the column list gives its outputs (NULL without one), with
  // root_table NULL.  RonSQLPreparer::rewrite_derived_table() folds the
  // body into the statement, or makes it a CTE, during parse() and sets
  // derived_table back to NULL.
  SelectStatement* derived_table = NULL;
  LexCString derived_alias = LexCString{NULL, 0};
  DerivedColumnName* derived_columns = NULL;
};

struct CteDefinition
{
  LexCString name;              // CTE alias (e.g., "purchase_agg")
  SelectStatement* stmt;        // The CTE's SELECT statement
  struct CteDefinition* next;   // Linked list
};

/*
 * One value of a subquery result (X-4): NULL, an integer that fits Int64
 * (int_val), a string (is_string: its UTF-8 bytes in text), or any other
 * number (is_float: float_val, and in text its exact digits as
 * [-]digits[.digits] with no trailing fractional zero, such as the
 * DECIMAL 1.005 or the BIGINT UNSIGNED 18446744073709551615).  text is
 * in the statement's arena.
 */
struct SubqueryResult {
  bool is_null = true;
  Int64 int_val = 0;
  double float_val = 0.0;
  bool is_float = false;
  bool is_string = false;
  LexString text = LexString{NULL, 0};
};

struct CorrelatedPair {
  SubqueryResult key;
  SubqueryResult val;
};

/* RonSQL uses 6 types of exceptions:
 * - RonSQLRetryableError indicates that the RonSQL query might be worth
 *   retrying.
 * - RonSQLPermanentError indicates that the RonSQL query is not worth retrying.
 * - RonSQLRateLimitError indicates that the query was rejected because the
 *   caller is over its USER rate limit or quota (RONDB-978). Kept apart from
 *   RonSQLRetryableError even though the underlying Ndb errors are classified
 *   temporary: retrying only adds load to a bucket that is already
 *   overflowing, and the caller has to report throttling distinctly from a
 *   server failure (RDRS answers HTTP 429). Thrown ONLY when
 *   rate_limit_identity below was set, so a caller that does not tag its
 *   transactions never has to handle this type.
 * - RonSQLMaybeStaleSchema is used internally to communicate errors from
 *   operations that depend on the schema. This will cause a schema unload and
 *   reload. Then, if the schema version was stale, it will be rethrown as a
 *   RetryableError, otherwise as a PermanentError. In particular, this is used
 *   for operations that can fail due to stale schema without causing any Ndb
 *   errors, such as RonSQL type checking.
 * - RonSQLDictionaryError is used internally when a dictionary call failed. It
 *   carries the dictionary's error, which decides whether it is rethrown as a
 *   RetryableError or a PermanentError (X-9).
 * - std::runtime_error is used internally to indicate errors where it's unknown
 *   whether they should be retried. This will cause an investigation of the
 *   open transaction's Ndb error code. Then, it will be rethrown as a
 *   RetryableError, a RateLimitError or a PermanentError. With no open
 *   transaction there is no error of this statement to investigate, and it is
 *   an internal PermanentError (X-9).
 */
class RonSQLRetryableError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
  // X-8: the NDB error code of the failed attempt (0 if none), so that the
  // caller can report it, and RDRS reconnect after a lost cluster, when
  // the retries run out.
  RonSQLRetryableError(const std::string& msg, int ndb_error_code)
    : std::runtime_error(msg), m_ndb_error_code(ndb_error_code) {}
  int ndb_error_code() const { return m_ndb_error_code; }
 private:
  int m_ndb_error_code = 0;
};

/*
 * RONDB-1124 (ronsql_release_plan.md B3): the NDB errors that say the data
 * nodes ran out of query memory for the statement:
 *  - 20008, "Query aborted due to out of query memory"
 *    (DbspjErr::OutOfQueryMemory, also a refused JOIN_AGG_SETUP_REQ);
 *  - 1870, "Failed to allocate memory", for example a group of a CTE
 *    materialization, which cannot evict groups.
 *
 * NDB classes both as temporary, and a concurrent query may indeed have
 * held the memory.  But a statement that needs more query memory than the
 * data nodes have fails the same way every time.  Each attempt first takes
 * the free query memory from every other query, RonSQL's and mysqld's
 * pushed joins alike, and ten attempts did that ten times.
 *
 * So the retry loops (RDRS ronsql_op, ronsql_cli) give such an error
 * RONSQL_QUERY_MEMORY_ATTEMPTS attempts in all, one retry, and then report
 * it with ronsql_query_memory_message.  1250, out of join aggregation
 * state records, is a pool that concurrent queries share; it keeps the
 * normal retries.
 */
static constexpr int RONSQL_QUERY_MEMORY_ATTEMPTS = 2;

inline bool ronsql_is_query_memory_error(int ndb_error_code) {
  return ndb_error_code == 20008 || ndb_error_code == 1870;
}

inline std::string ronsql_query_memory_message(int ndb_error_code,
                                               int attempts) {
  return "The statement ran out of query memory on the data nodes (NDB "
         "error " + std::to_string(ndb_error_code) + ") in each of its " +
         std::to_string(attempts) + " attempts.  It needs more query "
         "memory than the data nodes have free.  Fewer groups need less: "
         "filter inside the CTE body, or group by fewer columns.";
}

/*
 * RONDB-1124: the class of a permanent RonSQL error decides how the caller
 * reports it - RDRS maps it to an HTTP status (400 for syntax / semantic /
 * unsupported, 413 for a result that exceeds a size limit, 503 for an
 * exhausted resource, 504 for a statement past its deadline, 500 for an
 * internal error) and prefixes the message with the class name.  A site
 * that knows its class passes it; the one-argument constructor classifies
 * by message text (ronsql_classify_message), which covers the
 * require_prm() sites.  TIMEOUT and CANCELLED are only ever given
 * explicitly.
 */
enum class RonSQLErrorClass {
  SYNTAX,       // the statement does not parse
  SEMANTIC,     // valid SQL that refers to nothing, or mistyped operands
  UNSUPPORTED,  // valid SQL that RonSQL does not run
  LIMIT,        // a RonSQL or configured limit is exceeded
  RESOURCE,     // the server ran out of a resource; retry later
  INTERNAL,     // a bug: the statement should have worked
  TIMEOUT,      // B2: the statement passed its deadline
  CANCELLED     // B2: the statement was cancelled (its client is gone)
};

inline const char* ronsql_error_class_name(RonSQLErrorClass c) {
  switch (c) {
  case RonSQLErrorClass::SYNTAX:      return "syntax";
  case RonSQLErrorClass::SEMANTIC:    return "semantic";
  case RonSQLErrorClass::UNSUPPORTED: return "unsupported";
  case RonSQLErrorClass::LIMIT:       return "limit";
  case RonSQLErrorClass::RESOURCE:    return "resource";
  case RonSQLErrorClass::INTERNAL:    return "internal";
  case RonSQLErrorClass::TIMEOUT:     return "timeout";
  case RonSQLErrorClass::CANCELLED:   return "cancelled";
  }
  return "internal";
}

/*
 * Classify a permanent-error message by its wording.  Rules are ordered:
 * an explicit bug marker wins, then syntax, resource and limit markers,
 * then the "not supported" family, then the user-error vocabulary.  Anything
 * unrecognized stays INTERNAL (a 500, today's behaviour), so a wrongly
 * worded user error is visible as "[internal]" rather than hidden as a 400.
 */
inline RonSQLErrorClass ronsql_classify_message(const char* msg) {
  if (msg == nullptr) return RonSQLErrorClass::INTERNAL;
  auto has = [msg](const char* needle) { return strstr(msg, needle) != nullptr; };
  auto starts = [msg](const char* prefix) { return strncmp(msg, prefix, strlen(prefix)) == 0; };
  if (has("Please report a bug") || starts("Bug in ") || has("INTERNAL"))
    return RonSQLErrorClass::INTERNAL;
  if (starts("Syntax error") || has("Parser stack exceeded") || has("Empty input"))
    return RonSQLErrorClass::SYNTAX;
  if (has("Out of memory") || has("No NDB object"))
    return RonSQLErrorClass::RESOURCE;
  if (has("too large") || has("Too many") || has("too many") || has("more than 1000") ||
      has("exceeded") || has("exceeds"))
    return RonSQLErrorClass::LIMIT;
  if (has("not supported") || has("not yet supported") || has("feature not implemented") ||
      has("not implemented") || has("Unsupported") || has("unsupported") ||
      has("only supported") || has("supports only") || has("support only") ||
      has("cannot be used") || has("is not a single-row key lookup") ||
      has("cannot be projected") || has("cannot be applied"))
    return RonSQLErrorClass::UNSUPPORTED;
  if (has("not found") || has("Could not find") || has("could not find") ||
      has("explain mode") || has("Tried to ") ||
      has("Unknown") || has("Ambiguous") || has("Not unique") ||
      has("Duplicate") || has("requires") || has("mismatch") || has("compared to") ||
      has("must ") || has("references") || has("Non-boolean") || has("Expected") ||
      has("Failed converting") || has("Failed to convert") || has("non-numeric") ||
      has("Failed to get table") || has("Failed to get index") || has("does not") ||
      has("is not a") || has("is not in") || has("invalid") || has("Invalid") ||
      has("contradiction") || has("without") || has("no FROM") || has("no aggregate") ||
      has("Not an aggregate") || has("Ungrouped") || has("not in GROUP BY") ||
      has("not a body output") || has("LIMIT 0") || has("failed") || has("Failed to execute") ||
      has("string literal") || has("String literal"))
    return RonSQLErrorClass::SEMANTIC;
  return RonSQLErrorClass::INTERNAL;
}

class RonSQLPermanentError : public std::runtime_error {
 public:
  explicit RonSQLPermanentError(const std::string& msg)
    : std::runtime_error(msg),
      m_class(ronsql_classify_message(msg.c_str())) {}
  explicit RonSQLPermanentError(const char* msg)
    : std::runtime_error(msg),
      m_class(ronsql_classify_message(msg)) {}
  RonSQLPermanentError(RonSQLErrorClass c, const std::string& msg,
                       int ndb_error_code = 0)
    : std::runtime_error(msg), m_class(c), m_ndb_error_code(ndb_error_code) {}
  RonSQLErrorClass error_class() const { return m_class; }
  const char* error_class_name() const { return ronsql_error_class_name(m_class); }
  int ndb_error_code() const { return m_ndb_error_code; }
 private:
  RonSQLErrorClass m_class;
  int m_ndb_error_code = 0;
};

/*
 * RONDB-1124 (ronsql_release_plan.md B2): the statement limits of
 * RonSQLExecParams (deadline_ms, timeout_ms, cancel).
 *
 * The NDB errors of a wait that a limit ended: 4043 "Statement deadline
 * expired" and 4044 "Statement cancelled" (Ndb::setStatementLimits).  The
 * NDB API classes them as permanent application errors; RonSQL reports
 * them as TIMEOUT and CANCELLED, and never retries them.
 */
static constexpr int RONSQL_NDB_STATEMENT_DEADLINE = 4043;
static constexpr int RONSQL_NDB_STATEMENT_CANCELLED = 4044;

inline bool ronsql_statement_limit_error_class(int ndb_error_code,
                                               RonSQLErrorClass* cls) {
  if (ndb_error_code == RONSQL_NDB_STATEMENT_DEADLINE) {
    *cls = RonSQLErrorClass::TIMEOUT;
    return true;
  }
  if (ndb_error_code == RONSQL_NDB_STATEMENT_CANCELLED) {
    *cls = RonSQLErrorClass::CANCELLED;
    return true;
  }
  return false;
}

inline std::string ronsql_statement_limit_message(RonSQLErrorClass cls,
                                                  Uint32 timeout_ms) {
  if (cls == RonSQLErrorClass::CANCELLED) {
    return "The statement was cancelled.";
  }
  if (timeout_ms == 0) {
    return "The statement passed its deadline.";
  }
  return "The statement exceeded its timeout of " +
         std::to_string(timeout_ms) + " ms.";
}

/*
 * Whether a limit has passed, or will have passed after_ms more
 * milliseconds (a retry that would start after its deadline is a
 * timeout already).  A set cancel flag wins over the deadline.
 */
inline bool ronsql_statement_limit_passed(const RonSQLExecParams& params,
                                          Uint64 after_ms,
                                          RonSQLErrorClass* cls) {
  if (params.cancel != nullptr &&
      params.cancel->load(std::memory_order_acquire)) {
    *cls = RonSQLErrorClass::CANCELLED;
    return true;
  }
  if (params.deadline_ms != 0 &&
      NdbTick_CurrentMillisecond() + after_ms >= params.deadline_ms) {
    *cls = RonSQLErrorClass::TIMEOUT;
    return true;
  }
  return false;
}

// Fail the statement if a limit has passed.
inline void ronsql_check_statement_limits(const RonSQLExecParams& params) {
  RonSQLErrorClass cls;
  if (likely(!ronsql_statement_limit_passed(params, 0, &cls))) return;
  throw RonSQLPermanentError(
      cls, ronsql_statement_limit_message(cls, params.timeout_ms));
}

/*
 * RONDB-1124 (ronsql_release_plan.md B4): stop the statement when its
 * output refuses more rows.  RDRS writes the response into a CappedOStream
 * (Internal.MaxRespSize), which sets badbit at the cap and drops every
 * later write.  The printers did not look, so a statement over the cap
 * scanned and formatted its whole result into nothing, holding a worker,
 * and RDRS answered 413 only at the end.  The row printers
 * (ResultPrinter::print_passthrough_row, print_record, print_registers)
 * call this before each row; the error closes the transaction, and with
 * it the scans (handle_ronsql_exception).  "Response too large" makes it
 * a 413 (ronsql_http_code_for).  A subquery's output stream throws on
 * badbit by itself (SubqueryOutputBuf).
 */
inline void ronsql_check_output(const std::ostream& out) {
  if (out.bad()) {
    throw RonSQLPermanentError(
        RonSQLErrorClass::LIMIT,
        "Response too large: the output refused more rows (in RDRS the "
        "response reached Internal.MaxRespSize), so the statement was "
        "stopped.");
  }
}
/*
 * Carries the Ndb error code because the transaction is closed before the
 * exception escapes the executor, so the caller can no longer read it off the
 * transaction. The caller maps the code to its own error reporting.
 */
class RonSQLRateLimitError : public std::runtime_error {
 public:
  RonSQLRateLimitError(const std::string& msg, int ndb_error_code)
    : std::runtime_error(msg), m_ndb_error_code(ndb_error_code) {}
  int get_ndb_error_code() const { return m_ndb_error_code; }
 private:
  int m_ndb_error_code;
};
class RonSQLMaybeStaleSchema : public std::runtime_error {
  using std::runtime_error::runtime_error;
};
/*
 * X-9: a dictionary call (getTable, getIndex, listIndexes) failed.  It
 * carries the dictionary's own error, read right after the call, so that
 * handle_ronsql_exception classifies the error of the call that failed, not
 * one the transaction or the Ndb object holds: a temporary error or an
 * unavailable cluster is retried, an unknown result is a resource error,
 * and any other error (723, no such table) fails the statement with the
 * class its message gives and the NDB code.
 */
class RonSQLDictionaryError : public std::runtime_error {
 public:
  RonSQLDictionaryError(const std::string& msg, const NdbError& ndb_error)
    : std::runtime_error(msg), m_ndb_error(ndb_error) {
    // The details can point into storage the dictionary owns.
    m_ndb_error.details = nullptr;
  }
  const NdbError& ndb_error() const { return m_ndb_error; }
 private:
  NdbError m_ndb_error;
};

/*
 * X-14: a broken invariant of RonSQL is a bug, but RonSQL runs inside RDRS,
 * where ndbrequire() and abort() would stop every request in flight.  Fail
 * only the statement: a permanent INTERNAL error whose message says what
 * broke, with " Please report a bug." appended.  Keep ndbrequire() where a
 * throw is unsafe (destructors, noexcept functions, code called from C) or
 * memory is already corrupt.  Named so as not to clash with the require_bug
 * macro of RonSQLPreparer.cpp and the bug macro of ResultPrinter.cpp.
 */
[[noreturn]] static inline void
ronsql_bug(const char* msg)
{
  throw RonSQLPermanentError(RonSQLErrorClass::INTERNAL,
                             std::string(msg) + " Please report a bug.");
}

static inline void
ronsql_require_bug(bool condition, const char* msg)
{
  if (likely(condition)) return;
  ronsql_bug(msg);
}

#endif
