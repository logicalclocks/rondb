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

#ifndef STORAGE_NDB_SRC_RONSQL_RONSQLPREPARER_HPP
#define STORAGE_NDB_SRC_RONSQL_RONSQLPREPARER_HPP 1

#include <cstddef>
#include <cstdint>
#include <type_traits>

#include <NdbApi.hpp>

#include "AggregationAPICompiler.hpp"
#include "ArenaMalloc.hpp"
#include "DynamicArray.hpp"
#include "LexString.hpp"
#include "QueryPlanner.hpp"
#include "ResultPrinter.hpp"
#include "RonSQLCommon.hpp"

// Definitions from RonSQLLexer.l.hpp that are needed here. We can't include
// the whole file because it would create a circular dependency.
typedef void* yyscan_t;
typedef struct yy_buffer_state *YY_BUFFER_STATE;
struct yy_buffer_state;

// NdbQueryBuilder.hpp is an internal (src-side) header, not pulled in via
// <NdbApi.hpp>, so forward-declare the handful of types we reference from
// this header. Full definitions are included in RonSQLPreparer.cpp.
class NdbQueryBuilder;
class NdbQueryOperand;
class NdbQueryOperationDef;
class NdbQueryOptions;

struct LexLocation
{
  char* begin = NULL;
  char* end = NULL;
};

struct raw_value
{
  const void* val = NULL;
  size_t len = 0;
};

// Parser-only construction state; the nodes remain owned by the arena.
// Keep this trivial so Bison can copy semantic values with memcpy. Initialize
// both pointers before use; append accepts one node whose next pointer is NULL.
template <typename Node>
struct RonSQLListBuilder
{
  Node* head;
  Node* tail;

  void append(Node* node)
  {
    ronsql_require_bug((head == NULL) == (tail == NULL),
                       "A parse tree list has a head without a tail or a "
                       "tail without a head.");
    ronsql_require_bug(node != NULL && node->next == NULL,
                       "A parse tree list got a NULL node or a node that "
                       "is already linked.");
    if (tail == NULL)
      head = node;
    else
      tail->next = node;
    tail = node;
  }
};

static_assert(std::is_trivial<RonSQLListBuilder<IndexHintList>>::value,
              "Bison semantic values must remain trivial.");
static_assert(std::is_trivial<RonSQLListBuilder<JoinCondition>>::value,
              "Bison semantic values must remain trivial.");
static_assert(std::is_trivial<RonSQLListBuilder<GroupbyColumns>>::value,
              "Bison semantic values must remain trivial.");
static_assert(std::is_trivial<RonSQLListBuilder<OrderbyColumns>>::value,
              "Bison semantic values must remain trivial.");
static_assert(std::is_trivial<RonSQLListBuilder<Outputs>>::value,
              "Bison semantic values must remain trivial.");
static_assert(std::is_trivial<RonSQLListBuilder<CteDefinition>>::value,
              "Bison semantic values must remain trivial.");
static_assert(std::is_trivial<RonSQLListBuilder<JoinClause>>::value,
              "Bison semantic values must remain trivial.");

// Phase I.5 v2b: linked list of operands for an n-ary GREATEST / LEAST.
// Built bottom-up by the parser via mk_arg_list / append_arg_list.
struct ArithExprList
{
  AggregationAPICompiler::Expr* head;
  ArithExprList* next;
};

static_assert(std::is_trivial<RonSQLListBuilder<ArithExprList>>::value,
              "Bison semantic values must remain trivial.");

/*
  NdbAPI is not consistent wrt to the datatype used for attrId. For example,
    int NdbDictionary::Column::getAttrId() const
  returns a signed attrId while
    inline const NdbColumnImpl *NdbTableImpl::getColumn(unsigned attrId) const
  requires an unsigned attrId. There are also
    int NdbScanFilter::cmp(BinaryCondition cond, int ColId, const void *val,
                           Uint32 len)
    int NdbScanFilter::isnotnull(int AttrId)
  that require a signed attrId and
    bool NdbAggregator::GroupBy(Int32 col_id)
    bool NdbAggregator::LoadColumn(Int32 col_id, Uint32 reg_id)
  that require Int32. Here we use a typedef to label, but not solve, this
  particular mess. This allows us to handle negative return values indicating
  failure.
 */
// todo Change to Uint32 and handle int return values by checking non-negative and then convert
typedef Int32 NdbAttrId;

class RonSQLPreparer
{
  // T-16: EncodeConstantUnitTest and ProgramSizeUnitTest each define this
  // class to run encode_constant() and the aggregation program emitters
  // without a cluster.
  friend class RonSQLPreparerTestAccess;
public:
  enum class ErrState
  {
    NONE,
    LEX_NUL,
    LEX_U_ILLEGAL_BYTE,
    LEX_U_ENC_ERR,
    LEX_U_OVERLONG,
    LEX_U_TOOHIGH,
    LEX_U_SURROGATE,
    LEX_NONBMP_IDENTIFIER,
    LEX_UNIMPLEMENTED_KEYWORD,
    LEX_TOO_LONG_IDENTIFIER,
    LEX_INCOMPLETE_ESCAPE_SEQUENCE_IN_SINGLE_QUOTED_STRING,
    LEX_UNEXPECTED_EOI_IN_SINGLE_QUOTED_STRING,
    LEX_ILLEGAL_TOKEN,
    LEX_UNEXPECTED_EOI_IN_QUOTED_IDENTIFIER,
    LEX_LITERAL_INTEGER_TOO_BIG,
    LEX_LITERAL_FLOAT_INVALID,
    TOO_LONG_UNALIASED_OUTPUT,
    INVALID_FRAGS_PER_WORKER,
    INVALID_PARALLEL_SCANS,
    INVALID_DYN_FIRST_MATCH,
    UNKNOWN_FUNCTION,
    PARSER_ERROR,
  };
  /*
   * The context class is used to expose parser internals to flex and bison code
   * without making them public.
   */
  class Context
  {
    friend class RonSQLPreparer;
  private:
    RonSQLPreparer& m_parser;
    ErrState m_err_state = ErrState::NONE;
    const char* m_err_pos = NULL;
    size_t m_err_len = 0;
    int m_subquery_depth = 0;
    // The subquery depth of the body of the derived table being parsed
    // (enter_derived_table()); 0 outside one.
    int m_derived_depth = 0;
    AggregationAPICompiler* m_inner_agg = NULL;
    // Lexer state for the AND of BETWEEN ... AND (lex_and_ends_between()):
    // the parenthesis depth, and for each BETWEEN whose AND is not yet read
    // the depth it was read at, the innermost first.
    struct PendingBetween
    {
      Uint32 paren_depth;
      PendingBetween* outer;
    };
    Uint32 m_lex_paren_depth = 0;
    PendingBetween* m_lex_pending_between = NULL;
    // Authorization inventory (see m_access_scopes): recording is on only
    // while bison runs, so post-parse AST rewrites add nothing to it.
    bool m_collect_access = false;
    Uint32 m_access_scope = 0;       // scope being parsed
    Uint32 m_access_ctes_done = 0;   // CTE bodies parsed so far
    // Registry lookup only; the public wrappers record every reference.
    // Unqualified lookup requires a NULL qualifier; qualified lookup uses
    // LexCString equality, including its empty-string semantics.
    Uint32 intern_column(LexCString table_qualifier, LexCString col_name,
                         bool qualified);
  public:
    Context(RonSQLPreparer& parser):
      m_parser(parser)
    {}
    void set_err_state(ErrState state, char* err_pos, size_t err_len);
    AggregationAPICompiler* get_agg();
    ArenaMalloc* get_allocator();
    // Nonthrowing allocation at the sites covered by fault-injection tests.
    // The caller retains its NULL check and exception translation.
    void* alloc_bytes(RonSQLAllocationTestHook::Site site,
                      size_t bytes, size_t alignment) noexcept;
    // Allocate an arena-owned statement with its default member initializers.
    SelectStatement* make_select_statement();
    // The statement of a subquery, a CTE body or a derived table body, from
    // the parts the grammar parsed.  `outputs` is NULL for the subquery of
    // EXISTS written with `*` or a constant; `select_list_sql` is the source
    // text of the SELECT list, and sql_begin to sql_end that of the whole
    // statement.
    SelectStatement* inner_select(
        Outputs* outputs, LexString select_list_sql,
        TableRef* table, JoinClause* joins,
        struct ConditionalExpression* where,
        struct GroupbyColumns* groupby,
        struct ConditionalExpression* having,
        struct OrderbyColumns* orderby,
        Int64 limit, char* sql_begin, char* sql_end);
    // Callers attach index hints and record authorization after construction.
    TableRef* make_table_ref(
        LexCString database, LexCString name, LexCString alias);
    // ON-condition validation remains with the caller.
    JoinClause* make_join_clause(
        JoinClause::JoinType join_type, const TableRef& table,
        JoinCondition* conditions);
    Uint32 column_name_to_idx(LexCString);
    Uint32 qualified_column_name_to_idx(LexCString table, LexCString column);
    // Returns `e` for use as an operand of arithmetic or as an arm of a
    // CASE.  Throws (UNSUPPORTED) when `e` is a CASE, which compiles only
    // as the whole argument of an aggregate function.
    AggregationAPICompiler::Expr* non_case_operand(
        AggregationAPICompiler::Expr* e);
    // Returns `ce` for use as the condition of a CASE.  Throws
    // (UNSUPPORTED) when `ce` has a subquery, which is never executed
    // there.
    struct ConditionalExpression* case_condition(
        struct ConditionalExpression* ce);
    // The lexer calls these for ( and ), for BETWEEN, and for AND.
    // lex_and_ends_between() returns true for the AND of a BETWEEN ... AND,
    // which the lexer then returns as T_BETWEEN_AND: the first AND after
    // the BETWEEN that is not inside a parenthesis opened after it.
    void lex_left_paren();
    void lex_right_paren();
    void lex_between();
    bool lex_and_ends_between();
    // DATE 'text': returns the string constant 'text'.  Throws (SEMANTIC)
    // unless the text is a date without a time part.
    struct ConditionalExpression* date_literal(LexString text);
    // SUBSTRING(value, pos) and SUBSTRING(value, pos, len), len NULL for
    // the form without a length: returns a T_SUBSTRING node.  Throws
    // (UNSUPPORTED) unless `value` is a column name and `pos` and `len` are
    // integer constants of at least 1.
    struct ConditionalExpression* substring(
        struct ConditionalExpression* value,
        struct ConditionalExpression* pos,
        struct ConditionalExpression* len);
    // `spec`, from substring(), as a SELECT output or a GROUP BY key.
    // Throws (UNSUPPORTED) inside a subquery or a CTE body.  The body of a
    // derived table takes it: merge_derived_table() makes it an output or a
    // key of the query around the derived table, and derived_table_to_cte()
    // refuses it in a body that becomes a CTE.
    void substring_key(const struct ConditionalExpression* spec);
    // ORDER BY SUBSTRING(...): always throws (UNSUPPORTED).  ORDER BY
    // takes the alias of the SELECT output instead.
    void orderby_substring(const struct ConditionalExpression* spec,
                           bool ascending);
    // EXTRACT(interval_type FROM column) as a SELECT output or a GROUP BY
    // key (RONDB-1124): returns the unit as NdbAggregator takes it.
    // Throws (UNSUPPORTED) for a unit other than YEAR, and inside a
    // subquery or a CTE body.  The body of a derived table takes it, as it
    // takes a SUBSTRING (substring_key()).
    Uint32 extract_key(TokenKind interval_type);
    // ORDER BY EXTRACT(...): always throws (UNSUPPORTED).  ORDER BY takes
    // the alias of the SELECT output instead.
    void orderby_extract();
    // `expr` as a SELECT output that is arithmetic over aggregates and
    // constants (RONDB-1124).  Throws (UNSUPPORTED) inside a subquery, a
    // CTE body or a derived table, and when it has no aggregate.
    void expression_output(const struct ConditionalExpression* expr);
    // A SELECT output that is arithmetic over columns (RONDB-1124).
    // Throws (UNSUPPORTED) unless it is in the body of a derived table.
    void column_expression_output();
    // value BETWEEN low AND high: returns value >= low AND value <= high,
    // or value < low OR value > high when `negated` (NOT BETWEEN).  `sql`
    // is the source text of the whole condition.  Throws (UNSUPPORTED) when
    // `value` has a subquery.
    struct ConditionalExpression* between(
        struct ConditionalExpression* value,
        struct ConditionalExpression* low,
        struct ConditionalExpression* high,
        bool negated, LexString sql);
    // Throws (UNSUPPORTED) unless the left-hand side of every ON equality
    // in `conditions` is qualified with the alias of the joined `table`.
    void check_join_conditions(const struct TableRef& table,
                               const struct JoinCondition* conditions);
    // RONDB-1167: `ce` as JoinClause::on_expression, what an ON clause has
    // beside its qualified equalities (NULL for nothing).  Returns `ce`.
    // Throws (UNSUPPORTED) for a subquery or an aggregate function in it.
    struct ConditionalExpression* on_expression(
        struct ConditionalExpression* ce);
    // Phase I.5 v2b — n-ary GREATEST / LEAST.  Operands are folded
    // left-associative into a chain of Greatest2 / Least2 SVM ops.
    // Each operand must be a Load (column ref) or LoadConstantInteger.
    // At least one column operand required.  Nullable column operands
    // rejected post-resolution via m_greatest_least_pair_loads.
    AggregationAPICompiler::Expr* lower_greatest_least_nary(
        struct ArithExprList* args,
        bool is_greatest);
    // Build a two-element list (the smallest the n-ary grammar
    // accepts).
    RonSQLListBuilder<ArithExprList> mk_arg_list(
        AggregationAPICompiler::Expr* a,
        AggregationAPICompiler::Expr* b);
    // Append one operand in source order and return the updated head/tail.
    RonSQLListBuilder<ArithExprList> append_arg_list(
        RonSQLListBuilder<ArithExprList> list,
        AggregationAPICompiler::Expr* x);
    // RONDB-1135: `output` was parsed from `function_name(column)` in a
    // SELECT list.  Records it as an AVRO() output and returns true, or sets
    // an UNKNOWN_FUNCTION error state and returns false when the name is not
    // AVRO.  Throws when AVRO() is used inside a CTE body or subquery.
    bool avro_output(LexCString function_name, LexLocation name_loc,
                     Outputs* output);
    // is_cte_body: the body is a WITH-list entry rather than a subquery.
    void enter_subquery(bool is_cte_body = false);
    // The body of a derived table, FROM (SELECT ...) alias, of the main
    // statement.  A scope of its own, as a CTE body is: it does not see the
    // tables of the query around it.  leave_derived_table() returns what
    // leave_subquery() does.
    void enter_derived_table();
    AggregationAPICompiler* leave_derived_table();
    // Record a table reference / a column reference that is not registered
    // through (qualified_)column_name_to_idx (ON conditions) for
    // authorization.
    void note_table_ref(const TableRef* ref);
    void note_column_ref(LexCString qualifier, LexCString column);
    // Returns the AggregationAPICompiler that was active inside the
    // subquery/CTE body just exited (or NULL if none was created because
    // the body had no aggregate expressions). Callers save the pointer on
    // the corresponding SelectStatement before the next subquery begins.
    AggregationAPICompiler* leave_subquery();
    SelectStatement ast_root;
  };
private:
  // m_conf is a value rather than a pointer to prevent the caller from altering
  // it during the lifetime of RonSQLPreparer.
  RonSQLExecParams m_conf;
  enum class Status
  {
    BEGIN,
    PARSED,
    PREPARED,
    FAILED,
  };
  Status m_status = Status::BEGIN;
  bool m_parse_only = false;
  LexString m_sql = {NULL, 0};
  ArenaMalloc* m_amalloc;
#ifdef ERROR_INSERT
  // T-17: allocation_test_hook with Site::ARENA fails m_amalloc's
  // allocations while this preparer lives (C++ tests, ERROR_INSERT builds).
  RonSQLArenaTestHookScope m_arena_test_hook;
#endif
  Context m_context;
  DynamicArray<LexCString> m_columns;
  DynamicArray<LexCString> m_column_qualifiers; /* table qualifier per col_idx */
  DynamicArray<bool> m_col_is_inner; /* true for columns from inner subqueries */
  DynamicArray<bool> m_col_is_alias; /* true for ORDER BY alias references */
  DynamicArray<Outputs*> m_avro_outputs; /* AVRO(column) outputs, RONDB-1135 */
  /*
   * Authorization inventory: every table and column reference exactly as
   * written, recorded by the grammar actions while bison runs, i.e. before
   * any AST rewrite. Scope 0 is the main SELECT; every CTE body and
   * subquery opens a new scope. resolve_access() turns it into
   * m_accessed_tables / m_accessed_columns.
   */
  struct AccessScope
  {
    Uint32 enclosing;     // scope parsing returns to; the main SELECT: 0
    bool is_cte_body;     // a CTE body cannot see its enclosing scope
    Uint32 visible_ctes;  // leading WITH-list entries visible in this scope
    // The body of a derived table: scoped as a CTE body (is_cte_body is
    // set too), but not an entry of the WITH list.
    bool is_derived_table;
  };
  struct AccessTableRef
  {
    Uint32 scope;
    LexCString database;  // {NULL, 0} if unqualified
    LexCString name;
    LexCString alias;
  };
  struct AccessColumnRef
  {
    Uint32 scope;
    LexCString qualifier; // {NULL, 0} if unqualified
    LexCString column;
  };
  DynamicArray<AccessScope> m_access_scopes;
  DynamicArray<AccessTableRef> m_access_table_refs;
  DynamicArray<AccessColumnRef> m_access_column_refs;
  DynamicArray<LexCString> m_access_cte_names; /* WITH list, in order */
  const NdbDictionary::Dictionary* m_dict = NULL;

  // Cross-table WHERE filters (e.g., WHERE l.price > o.min_price).
  // These reference columns from two different tables and cannot be
  // pushed as scan filters.  For aggregation queries, they are compiled
  // into embedded normal-interpreter predicates before aggregate updates.
  struct CrossTableFilter {
    ConditionalExpression* ce;
    Uint32 child_table_idx;   // table index of the "inner" side
    Uint32 parent_table_idx;  // table index of the "outer" side
  };

  // Forward decl so QueryScope can carry a chosen scan config pointer.
  // Phase I.9: CTE bodies need per-scope scan-config state; the existing
  // m_scan_config_candidates / m_scan_config / m_indexes fields belong
  // to the main query and would corrupt across CTEs if reused.
  class ScanConfig;

  // QueryScope groups the per-join-plan state that the planner, filter
  // compiler and NdbQueryBuilder emit path all read. One instance per
  // query body — the outer SELECT uses m_main_scope; CTE bodies carry
  // their own scopes so they can be planned and emitted independently.
  struct QueryScope {
    struct ResolvedColumnRef {
      enum class Kind : uint8_t {
        Unresolved = 0,
        StoredColumn,
        CteResultColumn,
        AliasOnly
      };

      Kind kind = Kind::Unresolved;
      Uint32 join_op_idx = 0;

      // StoredColumn
      NdbAttrId attr_id = -1;
      const NdbDictionary::Column* dict_column = NULL;

      // CteResultColumn
      Uint32 cte_def_idx = 0;
      Uint32 cte_result_idx = 0;
      const Outputs* cte_output = NULL;
    };

    enum class MinMaxKind : uint8_t {
      NONE = 0,
      MIN_ASC,
      MAX_DESC
    };

    JoinPlan join_plan;
    ConditionalExpression* join_where_ce[MAX_SPJ_TREE_NODES];
    // The WHERE conjuncts an ANTI_JOIN promotion removed from
    // join_where_ce, kept for check_deferred_anti_joins().
    const ConditionalExpression* anti_join_where_ce[MAX_SPJ_TREE_NODES];
    DynamicArray<CrossTableFilter> cross_table_where_filters;

    ResolvedColumnRef* resolved_columns = NULL;
    const NdbDictionary::Table* table = NULL;
    AggregationAPICompiler* agg = NULL;

    // Phase I.9: per-scope scan-config state.  `body_indexes`,
    // `body_toplevel_conditions`, and `body_scan_config_candidates`
    // mirror the single-table members `m_indexes`,
    // `m_toplevel_conditions`, and `m_scan_config_candidates`, but
    // scoped per query body so multi-CTE queries don't trample each
    // other.  Used by CTE bodies (Phase I.9) and, since
    // join_root_index_scan_plan.md, by the main scope of join queries
    // (the single-table `m_*` fields still serve non-join queries).
    // `body_scan_config` is the chosen candidate (NULL when the
    // selector didn't run or found no useful index, in which case the
    // scope falls back to the existing TABLE_SCAN emit).
    DynamicArray<const NdbDictionary::Index*> body_indexes;
    DynamicArray<ConditionalExpression*> body_toplevel_conditions;
    DynamicArray<ScanConfig> body_scan_config_candidates;
    ScanConfig* body_scan_config = NULL;
    MinMaxKind body_minmax_kind = MinMaxKind::NONE;

    // RONDB-1124: set by emit_root_op.  The first table is a CTE that is
    // scanned, not looked up by its GROUP BY columns.  A comparison
    // between the outputs of two CTEs takes a column of the first table
    // only then (upper_cte_filter_column()).
    bool root_is_scanned_cte = false;

    QueryScope(ArenaMalloc* amalloc)
      : join_plan(),
        join_where_ce(),
        anti_join_where_ce(),
        cross_table_where_filters(amalloc),
        body_indexes(amalloc),
        body_toplevel_conditions(amalloc),
        body_scan_config_candidates(amalloc) {}
  };
  QueryScope m_main_scope;

  DynamicArray<const NdbDictionary::Index*> m_indexes;
  // X-10: load_single_table found an index in the table's index list (the
  // RDRS schema cache's, or listIndexes()) that the dictionary no longer
  // has, so the list is older than the schema; unload_schema reports a
  // schema change.
  bool m_load_found_dropped_index = false;
  NdbTransaction* m_trans = NULL;
  yyscan_t m_scanner;
  YY_BUFFER_STATE m_buf;
  bool m_do_explain = false;

  // Index/table scan config
  class ScanConfig
  {
  public:
    // If index == NULL, do a table scan.
    const NdbDictionary::Index* index = NULL;
    // condition_handling_map[i] is -1 if m_toplevel_conditions[i] should be
    // included in the filter, or the column number in the index if it should be
    // applied as a bound.
    int* condition_handling_map = NULL;
    // An estimate of how performant the scan configuration will be.
    int goodness = 0;
    // Phase 4b (ronsql_orderby_limit_plan.md): the ordered index of this
    // candidate delivers the query's ORDER BY order directly (ORDER BY
    // list == the index columns after any leading equality-bound
    // columns, uniform direction), so the pass-through scan runs with
    // SF_OrderBy [| SF_Descending] — the NDB API merge-sorts the
    // per-fragment ordered scans — and streams rows in global index
    // order with the Phase 2 LIMIT cutoff instead of buffering for the
    // Phase 3 client-side sort.  Only ever set on the single-table
    // pass-through path (index == NULL candidates never qualify).
    bool index_order = false;
    bool index_order_desc = false;
    // WP-F F2 (m3_wpf_plan.md §2.4): an IN-shaped conjunct consumed as
    // an equality bound with several values — one index range per
    // distinct value (SF_MultiRange), every other bound repeated in
    // each range.  in_cond_idx is the conjunct's index in the caller's
    // conjunct list (-1 = no IN list), in_col_idx its column (m_columns
    // index), in_values the literals in list order after
    // de-duplication (in_count of them; in_total before).
    int in_cond_idx = -1;
    Uint32 in_col_idx = 0;
    struct ConditionalExpression** in_values = NULL;
    Uint32 in_count = 0;
    Uint32 in_total = 0;
  };
  enum class CteKeyCoverage {
    ExactOrdered,
    ExactPermuted,
    Partial,
    WrongColumns,
    ScalarDummy,
    // Single-row CTE (cte_single_row_kernel_plan.md): the bound keys
    // name ANY SUBSET of the CTE's outputs, including none (comma
    // cross join = existence probe).  pk_index_for_key[k] carries the
    // OUTPUT POSITION each key binds; emit passes them to
    // NdbQueryOptions::setCteKeyColumns.
    SingleRowSubset
  };
  struct CteKeyCoverageResult {
    CteKeyCoverage state = CteKeyCoverage::WrongColumns;
    int pk_index_for_key[MAX_JOIN_KEY_COLS];
    bool pk_covered[MAX_JOIN_KEY_COLS];
    Uint32 num_keys = 0;
    Uint32 num_pk_cols = 0;
    Uint32 first_wrong_key = 0;
    Uint32 first_missing_pk = 0;
  };
  DynamicArray<ConditionalExpression*> m_toplevel_conditions;
  // Phase I.5 v2b: column-Load Expr nodes that appeared as direct
  // operands of an n-ary GREATEST / LEAST.  Validated at compile()
  // time against the appropriate scope's resolved descriptors.
  DynamicArray<AggregationAPICompiler::Expr*> m_greatest_least_pair_loads;
  DynamicArray<ScanConfig> m_scan_config_candidates;
  ScanConfig* m_scan_config = NULL;
  // Phase 1 (non_aggregate_phase_1.md, W2): single-row PK lookup for
  // non-aggregate single-table queries whose WHERE covers the full
  // primary key with equalities.  When set, m_scan_config stays NULL
  // and m_pk_lookup_const holds one constant per PK column (in PK
  // order, arena-allocated).  Aggregate queries never set this —
  // single-table aggregation needs the scan protocol (SO_AGGREGATION);
  // a plain readTuple has no aggregator path (the single-table twin of
  // the Phase 0 lookup-root rule).
  // PK+residual follow-up (non_aggregate_pk_residual_lookup.md):
  // residual conjuncts no longer force the scan fallback — they ride
  // the lookup as an NdbRecord OO_INTERPRETED filter program.
  // m_pk_lookup_cond_map maps each m_toplevel_conditions entry to the
  // PK ordinal it binds, or -1 for a residual filter conjunct (same
  // idiom as ScanConfig::condition_handling_map, so EXPLAIN prints in
  // the same format).  The scan fallback remains for residuals whose
  // program exceeds the lookup word cap or uses types apply_filter /
  // encode_constant cannot emit (trial build at detection time).
  bool m_pk_lookup = false;
  bool m_pk_lookup_has_residual = false;
  struct ConditionalExpression** m_pk_lookup_const = NULL;
  int* m_pk_lookup_cond_map = NULL;
  // WP-F F1a (m3_wpf_plan.md §2.3): an IN-shaped conjunct on one PK
  // column turns the single-row lookup into N lookups in one
  // transaction.  m_pk_lookup_in_col is that column's PK ordinal (-1 =
  // plain single-row lookup), m_pk_lookup_in_cond_idx the conjunct's
  // index in m_toplevel_conditions, m_pk_lookup_in_values the literals
  // in list order after de-duplication by the column's comparison
  // (arena array, m_pk_lookup_in_count entries; m_pk_lookup_in_total is
  // the count before de-duplication, for EXPLAIN).  m_pk_lookup_const
  // holds the first value for that column as a placeholder; the
  // execute arm substitutes per operation.
  int m_pk_lookup_in_col = -1;
  int m_pk_lookup_in_cond_idx = -1;
  struct ConditionalExpression** m_pk_lookup_in_values = NULL;
  Uint32 m_pk_lookup_in_count = 0;
  Uint32 m_pk_lookup_in_total = 0;
  // WP-F F3: QueryTree words the IN ranges of this query's SPJ roots
  // (CTE body roots, join root) take so far; capped by
  // SPJ_IN_RANGE_WORDS_MAX (select_root_scan_config).
  Uint32 m_spj_in_range_words = 0;

  // SELECT-list subquery aggregation (multi-leaf pushdown)
  struct SelectSubqueryLeaf {
    SelectStatement* inner_stmt;       // parsed inner SELECT
    Outputs* output_node;              // the SUBQUERY_AGG output
    Uint32 output_idx;                 // position in output list
    LexCString inner_table_name;       // inner table name
    LexCString inner_table_alias;      // inner table alias
    LexCString inner_join_col;         // inner side of correlation
    LexCString outer_join_col;         // outer correlation column name
    LexCString outer_join_table;       // outer correlation table qualifier
    TokenKind agg_fun;                 // T_SUM, T_COUNT, T_MIN, T_MAX
    LexCString inner_agg_col;          // aggregated column name
    Uint32 inner_agg_col_idx;          // col_idx of aggregated column (in m_columns)
    Uint32 combined_agg_slot;          // slot in combined result
    Uint32 merged_leaf_idx;            // index into m_merged_leaves
    bool use_inner_join;               // true=INNER, false=LEFT OUTER
    bool is_count_star;                // COUNT(*) — no inner column needed
    ConditionalExpression *inner_filter;       // inner-only WHERE filter
    ConditionalExpression *cross_table_filter; // filter referencing outer columns
  };
  struct MergedLeaf {
    Uint32 first_subquery_idx;         // first SelectSubqueryLeaf in this group
    Uint32 num_aggs;                   // number of aggregates in this leaf
    Uint32 plan_op_idx;                // index in JoinPlan::ops after rewriting
  };
  DynamicArray<SelectSubqueryLeaf> m_select_subquery_leaves;
  DynamicArray<MergedLeaf> m_merged_leaves;
  bool m_has_select_subqueries = false;

  // Subquery orchestration
  struct SubqueryInfo {
    ConditionalExpression* ce_node;  // The SubqueryExpr node in outer AST
    SelectStatement* inner_stmt;     // For sql_begin/sql_end access
    SubqueryResult result;           // Populated during execution (scalar)
    bool is_in_subquery = false;     // true for I_IN_SUBQUERY
    ConditionalExpression* in_expr = NULL; // LHS expression (col IN (...))
    DynamicArray<SubqueryResult>* in_values = NULL; // Multi-value results
    bool from_exists = false;        // I_IN_SUBQUERY made from [NOT] EXISTS
    bool is_corr_scalar = false;     // true for I_CORR_SCALAR
    bool corr_count = false;         // I_CORR_SCALAR over COUNT: 0, not
                                     // NULL, for a key without inner rows
    DynamicArray<CorrelatedPair>* corr_values = NULL; // (key,val) pairs
  };
  DynamicArray<SubqueryInfo> m_subquery_infos;
  bool m_has_subqueries = false;
  // X-4: the nodes that hold a scalar subquery result after
  // substitution (the subquery's own node, a unary minus folded over
  // it), and whether substitute_subquery_results() is in the WHERE,
  // where exact_subquery_comparison() applies, or in HAVING, which
  // compares in DOUBLE.
  DynamicArray<const ConditionalExpression*>* m_subquery_values = NULL;
  bool m_substituting_where = false;
  // X-3: set by fold_where_after_substitution() when a scalar subquery
  // result makes the WHERE TRUE for no row.  The plan's keys and bounds
  // may then hold a NULL, so execution reads no row through them.
  bool m_where_never_true = false;
  bool m_has_ctes = false;
  // RONDB-1124 M1.3: name of the CTE collapse_collect_cte() folded into the
  // single-table pass-through statement ({NULL, 0} when no collapse ran);
  // reported by EXPLAIN.
  LexCString m_collapsed_cte = LexCString{NULL, 0};
  // RONDB-1124 (m3_run6_plan.md C2): name of the single-group CTE
  // flatten_single_group_cte() folded into a single-table aggregate
  // ({NULL, 0} when no flatten ran); reported by EXPLAIN.
  LexCString m_flattened_cte = LexCString{NULL, 0};
  // RONDB-1167: alias of the derived table merge_derived_table() folded
  // into the statement ({NULL, 0} when the statement has none); reported
  // by EXPLAIN.
  LexCString m_merged_derived_table = LexCString{NULL, 0};
  // RONDB-1167: alias of the derived table derived_table_to_cte() made a
  // CTE of that name ({NULL, 0} when the statement has none); reported by
  // EXPLAIN.
  LexCString m_derived_table_cte = LexCString{NULL, 0};
  // RONDB-1167: alias of the inner table of the NOT EXISTS subquery that
  // exists_as_join() made an anti-join ({NULL, 0} when the statement has
  // none); reported by EXPLAIN.
  LexCString m_anti_join_exists = LexCString{NULL, 0};
  // Alias of the inner table of the EXISTS subquery that exists_as_join()
  // made a join ({NULL, 0} when the statement has none), and whether that
  // join is an inner join through a lookup (the correlation columns are a
  // whole primary key or unique index) rather than a semi-join; reported
  // by EXPLAIN.
  LexCString m_semi_join_exists = LexCString{NULL, 0};
  bool m_semi_join_lookup = false;
  // RONDB-1121 F18: alias of the original root that
  // maybe_rewrite_partial_key_cte_root() demoted to a child of the
  // promoted CTE ({NULL, 0} when no rewrite ran); names the partial
  // key in validate_cte_execution_shapes()' rejection.
  LexCString m_partial_key_demoted_alias = LexCString{NULL, 0};
  // RONDB-1124 WP-J J1: CTEs rewrite_lastn_cte_bodies() turned into
  // one-group-per-row bodies (the first MAX_LASTN_CTES_REPORTED are kept,
  // for EXPLAIN; m_num_lastn_ctes counts all of them).
  static constexpr Uint32 MAX_LASTN_CTES_REPORTED = 16;
  const CteDefinition* m_lastn_ctes[MAX_LASTN_CTES_REPORTED] = {};
  Uint32 m_num_lastn_ctes = 0;
  // RONDB-1124 WP-J J5: set by route_lastn_aggregate_to_api() when the main
  // aggregates are computed in RonSQL over the rows of the body's ORDER BY /
  // LIMIT scan.  The root then carries the body's table, WHERE, ORDER BY and
  // LIMIT (they drive the scan, not the one result row), and
  // m_api_agg_cte names the folded CTE for EXPLAIN ({NULL, 0} otherwise).
  bool m_api_side_aggregation = false;
  LexCString m_api_agg_cte = LexCString{NULL, 0};
  // The main aggregation program's per-row step run in RonSQL (defined in
  // RonSQLPreparer.cpp).
  class ApiRowAggregation;
  // True for aggregating queries (the only ones RonSQL fully supports).
  // Set to false in parse() for the narrow projection-only-over-CTE_SCAN
  // shape that Phase E.3 enables — drives the pass-through delivery
  // path in execute_join() and skips ResultPrinter::compile() (which
  // requires every SELECT-list column to appear in GROUP BY).
  bool m_is_aggregate_query = true;
  /* Set once execute() has written, or is about to write, to out_stream.
   * The stream cannot be rewound, so a failure after that point must not
   * be retried unless the caller discards the output: a transparent retry
   * repeats what was already delivered (RONDB-1120 finding F-6).
   * X-13: every site that hands out_stream to a printer, or writes to it
   * itself, sets this first (the streaming drains when they print their
   * header). */
  bool m_output_started = false;
  // X-6: true when output went out and the caller keeps it
  // (RonSQLExecParams::output_discardable is false), so that a retry
  // would repeat it.
  bool retry_would_repeat_output() const;

  // One QueryScope per CTE in ast_root.cte_list, in declaration order.
  // Pointers because QueryScope holds a DynamicArray — non-trivially-copyable.
  // Allocated from m_amalloc (arena), so no explicit delete is needed.
  DynamicArray<QueryScope*> m_cte_scopes;

  ResultPrinter* m_resultprinter = NULL;
  LexCString column_idx_to_name(uint);
  void (*m_print_json_string)(std::basic_ostream<char>& out, const char* str) = NULL;

  // Functions used in preparation phase
public:
  RonSQLPreparer(RonSQLExecParams conf);
  /*
   * Parse-only construction: lexes and parses the SQL but never touches NDB
   * (conf.ndb may be NULL). Exposes every table and column the statement
   * reads via the getters below so the REST layer can authorize the query
   * before full preparation. execute() cannot be called on a parse-only
   * instance. `database` is the database the statement will run in; a table
   * qualified with any other database is rejected.
   */
  struct ParseOnly
  {
    const char* database;
  };
  RonSQLPreparer(RonSQLExecParams conf, ParseOnly parse_only);
  /*
   * Every base table the statement reads - FROM, JOIN, CTE bodies and
   * subqueries; CTE references are not tables - each once, all in the
   * database the statement runs in. get_accessed_columns() lists the
   * columns read from each, possibly none (e.g. COUNT(*)). A column is
   * listed under every table it may belong to, so that no read escapes
   * authorization; see resolve_access().
   */
  struct AccessedColumn
  {
    Uint32 table_idx;   // index into get_accessed_tables()
    LexCString column;
  };
  const DynamicArray<LexCString>& get_accessed_tables();
  const DynamicArray<AccessedColumn>& get_accessed_columns();
private:
  DynamicArray<LexCString> m_accessed_tables;
  DynamicArray<AccessedColumn> m_accessed_columns;
  void check_table_qualifiers(const char* database);
  void reject_qualified_cte_references();
  void reject_cte_references_in_subqueries();
  // RONDB-1124: a scalar subquery of the main WHERE that reads a CTE
  // becomes a CTE of its own, and its node an I_CTE_SCALAR.
  void rewrite_cte_scalar_subqueries();
  static bool ce_has_cte_scalar(const ConditionalExpression* ce);
  static const ConditionalExpression* find_cte_scalar(
      const ConditionalExpression* ce);
  Uint32 cte_scalar_def_idx(const ConditionalExpression* node) const;
  void emit_cte_scalar_comparison(NdbInterpretedCode& code,
                                  QueryScope& scope, Uint32 op_idx,
                                  NdbDictionary::Table* virtTab,
                                  ConditionalExpression* atom,
                                  Uint32 linked_base, Uint32 fail_label);
  // Set by emit_root_op around the filter of a scanCte root whose WHERE
  // has an I_CTE_SCALAR: the index of the CTE the node stands for (-1
  // elsewhere) and the number of its outputs, which DBLQH puts in front
  // of the scanned CTE's own columns in the filter's linked buffer.
  Int32 m_filter_linked_cte = -1;
  Uint32 m_filter_linked_cte_cols = 0;
  void resolve_access();
  bool access_is_cte(const LexCString& name, Uint32 scope) const;
  bool access_is_derived_table(const LexCString& name) const;
  void add_accessed_column(Uint32 table_idx, const LexCString& column);
  void configure();
  AggregationAPICompiler* make_aggregation_compiler();
  void parse();
  bool register_main_outputs();
  void register_cte_outputs();
  void prepare_projection_only_query();
  [[noreturn]] void throw_parse_error(int parse_result);
  void resolve_orderby_aliases();
  void canonicalize_orderby_columns();
  // SUBSTRING(col, pos [, len]) as a SELECT output or a GROUP BY key of
  // the main statement (RONDB-1167): throws (UNSUPPORTED) for a statement
  // that is not an aggregate query of one table without a WITH clause.
  // check_substring_keys() runs on the statement as parsed,
  // check_substring_key_columns() once the columns are resolved: it also
  // needs a CHAR or VARCHAR column and data nodes that group by a
  // SUBSTRING.
  void check_substring_keys();
  void check_substring_key_columns();
  // RONDB-1124: the same for the columns of EXTRACT outputs and keys.
  void check_extract_key_columns();
  // A GROUP BY name that is the alias of a column or SUBSTRING output
  // becomes that output's key, unless a table of the statement has a
  // column of that name (MySQL groups by the column then).  have_tables
  // is false when there is no dictionary (EXPLAIN without a cluster
  // connection): the alias is taken.
  void resolve_groupby_aliases(bool have_tables);
  // True if the table of a single-table statement, or a table of the
  // join plan of a join, has a column `name`.
  bool from_tables_have_column(const char* name) const;
  static bool same_resolved_column(const QueryScope::ResolvedColumnRef& a,
                                   const QueryScope::ResolvedColumnRef& b);
  bool has_width(size_t pos);
  void load();
  void load_single_table();
  void load_join();
  /*
   * Plan the joins of one SELECT body, the main query's or a CTE's, into
   * `plan`.  visible_ctes are the CTEs the body can name.  The body is
   * planned as written first.  Only when QueryPlanner::plan refuses a table
   * that is joined with a comma (FROM a, b WHERE a.x = b.y) does
   * link_comma_joins() rewrite the body, which is then planned again; a
   * body it cannot rewrite fails with the error of the first attempt.  A
   * statement that writes its joins with JOIN ... ON never reaches the
   * rewrite.
   */
  void plan_joins(SelectStatement& stmt, JoinPlan& plan,
                  const CteDefinition* visible_ctes,
                  Uint32 num_injected_joins);
  /*
   * Give the tables that `stmt` joins with a comma the ON conditions of an
   * explicit join, taken from the WHERE clause, and order the join list so
   * that each table follows the one it is joined to:
   *  - A join key is a top-level WHERE conjunct `column = column` between
   *    two stored tables, qualified or not, whose columns plan() can link
   *    (QueryPlanner::linkableColumns).
   *  - The first table in FROM stays the root.  After it comes, each time,
   *    the first table in FROM order that can be joined to the tables
   *    already placed: a comma table that has a key to one of them, or a
   *    table with ON conditions whose tables are all placed.  The order in
   *    FROM therefore steers the plan, the last table placed being the one
   *    the aggregation runs on.
   *  - A comma table is joined to one placed table, the one whose
   *    equalities give it the best access (QueryPlanner::selectJoinKey):
   *    its whole primary key, else a whole unique index, else the longest
   *    leading part of an ordered index.  Of equal ones the table placed
   *    last wins, which continues a chain instead of forking it.
   *  - The equalities used leave the WHERE clause; the others stay in it
   *    as conditions between two tables.
   *  - A comma table that has equalities to a placed table but no index
   *    for them gets them all as ON conditions, so that plan() reports
   *    the missing index or the type mismatch.
   * The last num_injected_joins joins (the SELECT-list subqueries of the
   * main query, which load_join() expects last) keep their place.  A CTE
   * without GROUP BY that is joined with a comma stays as it is.
   * Returns false, with `stmt` unchanged, when no comma table got a
   * condition: there is no equality for it (a cross join), or one of the
   * comma operands is a grouped CTE.
   */
  bool link_comma_joins(SelectStatement& stmt,
                        const CteDefinition* visible_ctes,
                        Uint32 num_injected_joins);
  // The state and the steps of link_comma_joins() (defined in
  // RonSQLPreparer.cpp).
  class CommaJoinLinker;
  /*
   * RONDB-1167: resolve JoinClause::on_expression of every join of `stmt`,
   * what its ON clause has beside equalities of two qualified columns
   * (TPC-H Q13: ON c_custkey = o_custkey AND o_comment NOT LIKE '...').
   * Run before the body is planned, when the dictionary tells which table
   * has a column that is written without one.  For each top-level conjunct:
   *  - `column = column` between the joined table and a table before it,
   *    in either order, becomes a JoinCondition of the join, as if written
   *    <joined>.<column> = <earlier>.<column>;
   *  - any other conjunct of an INNER JOIN is moved to the WHERE clause,
   *    where it means the same;
   *  - any other conjunct of a LEFT JOIN stays in on_expression and becomes
   *    the filter of the joined table (attach_on_filters()): a row of it
   *    that fails the filter is no match, and a row of the tables before it
   *    without a match is NULL-extended.  It must name columns of the
   *    joined table only.
   * The joined table must be a stored table: a join with a CTE takes
   * qualified equalities only.  A table before it can be a CTE.
   * Throws for that, for a column that no table or more than one table has,
   * for a LEFT JOIN left without a JoinCondition, and for a conjunct of a
   * LEFT JOIN that is neither.  Returns true when a join got a JoinCondition:
   * the caller runs promote_left_joins() again.  A statement without
   * on_expression is not touched and no table is looked up.
   */
  bool link_on_conditions(SelectStatement& stmt,
                          const CteDefinition* visible_ctes);
  // The state and the steps of link_on_conditions() (defined in
  // RonSQLPreparer.cpp).
  class OnConditionLinker;
  /* RONDB-1167: AND what link_on_conditions() left in on_expression of a
   * join of `stmt` into the filter of the join's operation in the plan of
   * `scope` (join_where_ce).  After promote_left_to_inner_for_where(),
   * which takes every condition on a LEFT-joined table for a WHERE
   * condition, as the filters of the SELECT-list subqueries are. */
  void attach_on_filters(QueryScope& scope, const SelectStatement& stmt);
  // Phase I.16b/c partial-key-CTE root rewrite, extracted from
  // load_join() (non_aggregate_phase_6.md): also called from parse()
  // ahead of the projection-only gate for non-aggregate queries, so
  // the gate's coverage check evaluates the post-rewrite tree.
  // Idempotent — a second call bails on the promoted CTE root.
  void maybe_rewrite_partial_key_cte_root();
  /* Single-row key-lookup CTE bodies (cte_single_row_kernel_plan.md):
   * parse-time candidacy marking (no AST rewrite — the kernel's
   * CTE_SINGLE_ROW mode materializes the row natively), and the
   * plan-time enforcement that the body WHERE binds every primary key
   * column by equality with a constant (<= 1 row). */
  void detect_single_row_ctes();
  /* RONDB-1124 M1.3 (RONDB-1121 F0): fold the Hopsworks collect form —
   * a projection-only main over one non-aggregating single-table CTE
   * body with ORDER BY and LIMIT — into the body, so the single-table
   * pass-through ORDER BY scan serves it.  Parse-time AST rewrite; a
   * no-op for every other shape. */
  void collapse_collect_cte();
  /* RONDB-1124 WP-J J1: rewrite a non-aggregating CTE body with LIMIT that
   * selects its table's whole primary key (the last N rows of an entity,
   * aggregated or joined by the main query) into GROUP BY every output
   * plus a hidden COUNT(*), so each row is one group and the kernel's
   * grouped-CTE ORDER BY / LIMIT keeps the last N.  Parse-time AST
   * rewrite with a dictionary lookup of the body's table; a no-op for
   * every other shape, in ParseOnly mode and without a connection. */
  void rewrite_lastn_cte_bodies();
  /* RONDB-1124 WP-J J5: aggregates over one last-N CTE read alone by the
   * main query run as the body's single-table ORDER BY / LIMIT scan, with
   * the main aggregates computed in RonSQL over the delivered rows
   * (m_api_side_aggregation).  Parse-time AST rewrite, run before the main
   * aggregates are bound to their compiler and before
   * rewrite_lastn_cte_bodies(); a no-op for every other shape. */
  void route_lastn_aggregate_to_api();
  /* RONDB-1124 (m3_run6_plan.md C2): fold MIN / MAX over one single-group
   * CTE (the fs_point form) into the single-table aggregate over the
   * body's table and WHERE.  Parse-time AST rewrite, run before the main
   * aggregates are bound to their compiler; a no-op for every other
   * shape. */
  void flatten_single_group_cte();
  /* RONDB-1167: rewrite the derived table of the main statement,
   * FROM (SELECT ...) alias [(name, ...)], away: the column list names its
   * outputs (name_derived_table_outputs()), then a body that only selects
   * columns and filters rows is folded into the statement
   * (merge_derived_table()) and any other body becomes a CTE
   * (derived_table_to_cte()).  Parse-time AST rewrite, run before every
   * other; a no-op for a statement without a derived table.  Each of the
   * three throws for what it does not support. */
  void rewrite_derived_table();
  void name_derived_table_outputs();
  /* The derived table becomes the last CTE of the WITH list, named by its
   * alias, and the statement reads that CTE as its root table. */
  void derived_table_to_cte();
  /* Fold the derived table into the statement: the tables and the WHERE
   * of its body become the statement's, and the names of its outputs
   * become the columns and SUBSTRINGs they stand for. */
  void merge_derived_table();
  /* The output of the derived table `body`, with alias `alias`, that the
   * column reference col_idx of the query around it names; NULL when it
   * names none.  Throws (SEMANTIC) when the reference has another
   * qualifier than `alias`, and when `required` and it names no output. */
  const Outputs* derived_table_output(const SelectStatement& body,
                                      const LexCString& alias,
                                      Uint32 col_idx, bool required) const;
  /* A column, or a SUBSTRING or an EXTRACT of one, of the query around a
   * derived table that names the output `out` of the derived table
   * becomes what `out` is.  Throws (UNSUPPORTED) for a SUBSTRING or an
   * EXTRACT of an output that is one already, and for an output that is
   * an arithmetic expression. */
  static void take_derived_table_output(const Outputs* out, Uint32& col_idx,
                                        Uint32& substr_pos,
                                        Uint32& substr_len,
                                        Uint32& extract_unit);
  /* RONDB-1124, a derived table with outputs that are arithmetic over
   * columns.  The aggregate functions of the query around it load such
   * an output; merge_derived_table() gives the main query a new aggregate
   * compiler, in which every aggregate argument is built again with the
   * expression of the output in place of the load.
   * `expr_output` has, for each column reference, the output it names
   * when that is such an expression, else NULL. */
  void rebuild_main_aggregates_for_merge(const Outputs* const* expr_output);
  /* The expression `e` of the compiler `from`, built in `to`.  With
   * `expr_output` a load of an expression output becomes that expression;
   * NULL when `e` is such an expression itself. */
  AggregationAPICompiler_Expr* copy_merged_expr(
      AggregationAPICompiler* to, AggregationAPICompiler* from,
      const AggregationAPICompiler_Expr* e,
      const Outputs* const* expr_output);
  /* The aggregates in `ce`, an expression output or a HAVING, registered
   * in `to` with their arguments built there. */
  void reregister_merged_aggregates(AggregationAPICompiler* to,
                                    AggregationAPICompiler* from,
                                    ConditionalExpression* ce,
                                    const Outputs* const* expr_output);
  /* Mark the columns that the conditions of the CASEs in `e`, and in the
   * arguments of the aggregates in `ce`, name. */
  void mark_case_condition_refs_expr(
      bool* refs, const AggregationAPICompiler_Expr* e) const;
  void mark_case_condition_refs_ce(bool* refs,
                                   const ConditionalExpression* ce) const;
  /* The column names in `ce`, a condition of the query around the derived
   * table `body`, become what the outputs they name are.  `outer` gets the
   * columns that were named, `done` the nodes that are rewritten (the left
   * operand of an IN list is one node under every comparison). */
  void merge_derived_table_condition(
      const SelectStatement& body, const LexCString& alias,
      ConditionalExpression* ce, bool* outer,
      DynamicArray<const ConditionalExpression*>& done);
  /* Mark the columns that the aggregate functions in a HAVING load. */
  void mark_having_aggregate_refs(bool* refs,
                                  const ConditionalExpression* ce) const;
  /* Mark the columns that the subqueries in `ce` name, and for
   * mark_statement_column_refs() those that `stmt` and the subqueries in
   * it name: all of them, at any depth. */
  void mark_subquery_column_refs_ce(bool* refs,
                                    const ConditionalExpression* ce) const;
  void mark_statement_column_refs(bool* refs,
                                  const SelectStatement& stmt) const;
  bool where_binds_name_to_literal(const ConditionalExpression* ce,
                                   const LexCString& name,
                                   const LexCString& alias) const;
  static bool ce_has_subquery(const ConditionalExpression* ce);
  void enforce_single_row_cte_body(const CteDefinition* cte,
                                   QueryScope& scope);
  /* Phase I.17h: synthesise a FROM clause from qualified column refs
   * to scalar CTEs when the parser produced a NULL root_table.  No-op
   * when an explicit FROM was given. */
  void synthesize_from_for_scalar_ctes();
  const CteDefinition* find_cte_definition(const LexCString& name) const;
  bool cte_key_coverage(const CteDefinition* cte,
                        const LexCString* bound_cte_side_names,
                        Uint32 num_keys,
                        CteKeyCoverageResult& out) const;
  bool cte_key_coverage(const CteDefinition* cte,
                        const char* const* bound_cte_side_names,
                        Uint32 num_keys,
                        CteKeyCoverageResult& out) const;
  bool join_conditions_reference_only_parent(
      const JoinCondition* conditions,
      const LexCString& parent_alias) const;
  void reorder_cte_join_conditions_to_pk_order(
      JoinClause* join,
      const CteKeyCoverageResult& r);
  void normalize_cte_join_key_order();
  Int32 classify_ce_table_resolved(const QueryScope& scope,
                                   const ConditionalExpression* ce) const;
  void classify_where_by_table(QueryScope& scope,
                                ConditionalExpression* where_ce);
  // Phase i26: register linked projections for ancestor columns in
  // routed CTE-op filters.  Runs after load_join's GROUP BY
  // linked-projection block (GB projections must keep slots 0..n-1 —
  // GroupByLinked positions are a sequential counter over the GROUP BY
  // list); dedups via find_or_add_linked_proj.
  void register_cte_filter_linked_projs(QueryScope& scope);
  void promote_left_to_inner_for_where(QueryScope& scope);
  // F-colvscol W2 (cte_body_colvscol_plan.md): gate for col-vs-col
  // comparisons in a CTE-body WHERE.  Accepts identical-type pairs
  // (NdbDictionary::Column::isBindable — the emit-side predicate) of
  // stored columns on the body root op; refined permanent errors
  // otherwise.
  void check_cte_body_col_vs_col(const QueryScope& scope,
                                 const ConditionalExpression* ce) const;
  bool is_anti_join_promotable(const QueryScope& scope,
                               Uint32 op_idx,
                               const ConditionalExpression* ce) const;
  // Whether a CTE-body SUM argument is never NULL in a group: an integer
  // constant, or a NOT NULL column of the body's root table or of a table
  // it INNER JOINs.
  bool cte_sum_arg_never_null(const QueryScope& body,
                              const AggregationAPICompiler::Expr* arg) const;
  // Child-op index bounds (child_bounds feature, next_steps.md items
  // 2+3; formerly assign_cross_table_index_bounds): per non-root
  // INDEX_SCAN op, walk index columns after the join-key prefix and
  // bind consecutive columns from cross-table WHERE filters
  // (parent-linked bounds) and child-local constant conjuncts
  // (RangeBound::const_cond); consumed local conjuncts leave
  // join_where_ce[op].  Re-selects the op's index when another
  // join-key-prefix candidate binds strictly more columns.  Called
  // for the main scope (load_join) and each CTE-body scope
  // (build_cte_scopes); no-op for single-op plans.
  void assign_child_index_bounds(QueryScope& scope);
  // The normalized (child-side) comparison op if `ctf` provides a
  // bound on column idx_col_name of op op_idx; (TokenKind)0 otherwise.
  // Outputs child/parent column names + the parent op index.
  TokenKind cross_table_bound_op(QueryScope& scope, Uint32 op_idx,
                                 CrossTableFilter& ctf,
                                 const char* idx_col_name,
                                 const char** out_child_col,
                                 const char** out_parent_col,
                                 Uint32* out_parent_op);
  // The comparison op if `ce` is a bound-eligible child-local constant
  // conjunct (IDENT op CONST, identifier = column idx_col_name of op
  // op_idx, constant in the encode_constant-servable set, column NOT
  // NULL — the v1 nullability guard); (TokenKind)0 otherwise.
  TokenKind child_const_bound_op(QueryScope& scope, Uint32 op_idx,
                                 ConditionalExpression* ce,
                                 const char* idx_col_name,
                                 const NdbDictionary::Table* table);
  // Dry-run of the assign walk for index re-selection scoring:
  // EQ-bound column = +3 (walk continues), range-bound = +1 (walk
  // stops), unmatched column stops.
  Uint32 score_child_index_bounds(QueryScope& scope, Uint32 op_idx,
                                  const NdbDictionary::Index* idx,
                                  ConditionalExpression** local_conjuncts,
                                  Uint32 num_local,
                                  Uint32 num_key_cols,
                                  const NdbDictionary::Table* table);
  void plan_index_and_filter();
  void collect_toplevel_conditions(ConditionalExpression* ce);
  // Phase 1 W2 + PK+residual follow-up: returns true (and sets
  // m_pk_lookup, m_pk_lookup_const, m_pk_lookup_cond_map,
  // m_pk_lookup_has_residual) when the top-level WHERE conjuncts cover
  // the full primary key with equalities.  Conjuncts not consumed as
  // keys become residual filters carried by the lookup's interpreted
  // program; a trial build gates on the lookup word cap and on
  // emit-supported types, falling back to the scan-config path
  // (always correct) when the program cannot be carried.
  bool detect_pk_lookup();
  // Every RonSQL query requires all data nodes to be 26.10.0 or later
  // (ndbd_support_ronsql); throws a 503-class error otherwise.
  void check_data_node_version();
  // WP-F F1b: an aggregate over an IN list on the primary key as N
  // committed key reads carrying the aggregation program (OO_AGGREGATION),
  // merged into `aggregator` like per-fragment scan partials.
  void execute_pk_lookup_aggregate(NdbAggregator* aggregator);
  // WP-F: raise one key read's own error (the transaction error may
  // belong to another read of the batch, e.g. 626 for a missing key).
  [[noreturn]] void throw_key_read_error(const NdbError& op_err,
                                         const char* what);
  // Raise the error of one failed operation or pushed query by its NDB
  // classification, as handle_ronsql_exception does for a transaction
  // error: rate limit (RLE), retryable (RRE, unless rows were already
  // streamed) or permanent with its error class and code (RPE).  Only a
  // temporary error or an unavailable cluster (X-8) is retried; an
  // internal error is not.  `where` labels the err-stream line.  Callers
  // route schema errors first.
  [[noreturn]] void throw_classified_ndb_error(const NdbError& err,
                                               const char* what,
                                               const char* where);
  // J-6: raise the error a failed NdbQueryBuilder call left on the
  // builder (the transaction does not see it): a stale index (4809)
  // reloads the schema, a too large definition (4812) is a limit error,
  // out of memory a resource error, anything else internal.
  [[noreturn]] void throw_query_builder_error(const NdbQueryBuilder* qb,
                                              const char* what);
  // J-6: unless `condition`, throw_query_builder_error(qb, msg).
  void require_qb(const NdbQueryBuilder* qb, bool condition,
                  const char* msg);
  // WP-F: recognise `col IN (…)` (an OR tree of `col = literal` leaves
  // on one column); see the definition for the contract.
  bool match_in_shape(struct ConditionalExpression* ce, Uint32* col_idx,
                      struct ConditionalExpression** out, Uint32 cap,
                      Uint32* count);
  // WP-F: de-duplicate IN-list literals by the column's comparison
  // (type + charset), keeping list order; false when a literal cannot
  // be encoded for the column or the type has no comparator.
  bool dedup_in_values(const NdbDictionary::Column* col,
                       struct ConditionalExpression** values, Uint32 total,
                       Uint32* count);
  // `defer_force_check` (Phase 4b): skip build_scan_config_candidates'
  // FORCE INDEX satisfiability throws so the ORDER BY index pass can
  // still qualify the forced index; plan_index_and_filter then runs
  // validate_force_hint_after_orderby().
  void generate_scan_config_candidates(bool defer_force_check = false);
  // Phase 4b (ronsql_orderby_limit_plan.md): ORDER BY-driven index-order
  // candidates for single-table pass-through queries.  Resolves the ORDER
  // BY list to stored columns + a uniform direction, then for every
  // ordered index admitted by the table's index hint: an existing
  // bound-based candidate whose index serves the order is tagged
  // index_order and gets ORDERBY_INDEX_BONUS goodness (a tie-breaker
  // below any bound's value — WHERE-selected indexes keep priority); an
  // index with no bound candidate that serves the order is pushed as a
  // bonus-only candidate (all conjuncts residual filters) so it beats
  // the goodness-0 table scan.  No-op when any ORDER BY target is not a
  // stored column, directions mix, or no index matches (the query then
  // takes the Phase 3 buffered sort).
  void add_orderby_scan_config_candidates();
  // True when `index` delivers the ORDER BY order for candidate bounds
  // `condition_handling_map` (NULL = no bounds): walking the ORDER BY
  // list against the index columns, a non-matching index column may be
  // skipped only if it carries an equality bound (constant within the
  // scanned range).  `descending` receives the uniform direction.
  bool index_serves_orderby(const NdbDictionary::Index* index,
                            const int* condition_handling_map,
                            bool& descending) const;
  // The stored column an ORDER BY entry denotes on the single-table
  // path (TABLE_COLUMN via the main scope; OUTPUT_REF via the SELECT
  // output it names, a plain COLUMN under the pass-through gate); NULL
  // when it does not resolve to a stored column.
  static const NdbDictionary::Column* orderby_stored_column(
      const SelectStatement& ast_root,
      const QueryScope::ResolvedColumnRef* resolved,
      const OrderbyColumns* ob);
  // Deferred FORCE INDEX satisfiability check for the pass-through ORDER
  // BY path (see defer_force_check); throws RonSQLPermanentError with
  // the same messages as build_scan_config_candidates plus the
  // ORDER BY-aware no-WHERE variant.
  void validate_force_hint_after_orderby() const;
  static const int ORDERBY_INDEX_BONUS = 10;
  // Phase 1 W4: the single-table scan setup shared by the aggregate
  // path and the pass-through drain — table or index scan per
  // m_scan_config, bounds from condition_handling_map (with the
  // documented inverted BoundType mapping), residual conjuncts applied
  // as an NdbScanFilter.  Returns the configured operation; the caller
  // attaches aggregation or getValue()s and executes.  batch_rows is the
  // per-fragment batch in rows (0 = the NDB API default, BatchSize); the
  // pass-through drain passes the LIMIT of a streamed LIMIT.
  NdbScanOperation* open_single_table_scan_op(Uint32 batch_rows = 0);
  // Phase 1 W3: projection-only single-table execution — PK-lookup arm
  // (NoDataFound = empty result) or scan drain arm, both feeding the
  // pass-through printer.  With api_rows (WP-J J5) the same arms read the
  // columns the main aggregation program loads and hand each delivered
  // row to api_rows instead of printing it.
  void execute_single_table_passthrough(ApiRowAggregation* api_rows = NULL);
  // WP-J J5: the aggregate over the last N rows (m_api_side_aggregation).
  void execute_api_side_aggregate();
  // cols[0..num_cols) are the column registry indexes read per row, in
  // attrs order.
  void register_passthrough_getvalues(NdbOperation* op,
                                      const NdbRecAttr** attrs,
                                      const Uint32* cols,
                                      Uint32 num_cols);
  // PK+residual follow-up: the NdbRecord-lookup twin of
  // register_passthrough_getvalues — same column walk and checks, but
  // fills OO_GETVALUE GetValueSpec entries (an NdbRecord operation
  // cannot take RecAttr getValue() calls; the specs' recAttr results
  // are the same NdbRecAttr* the printer consumes).
  void build_passthrough_getvalue_specs(NdbOperation::GetValueSpec* gets,
                                        const Uint32* cols,
                                        Uint32 num_cols);
  // Shared scan-config candidate generator used by both the
  // single-table path (`generate_scan_config_candidates`) and the
  // per-scope path (`select_root_scan_config`).  Pushes one TABLE_SCAN candidate
  // (goodness 0) plus one INDEX_SCAN candidate per ordered index that
  // any top-level conjunct can serve as a (possibly multi-column)
  // bound.  Bound-vs-residual routing for each conjunct is recorded in
  // the candidate's `condition_handling_map`.  Candidate selection
  // (highest goodness) is left to the caller.
  //
  // `hint` is the table reference whose optional MySQL-style index hint
  // (FORCE/USE/IGNORE INDEX) constrains which indexes are considered.  NULL
  // (or a hint of kind NONE) means "no hint".  A FORCE hint that names no
  // usable index throws RonSQLPermanentError.
  //
  // `table` is the scanned table (nullability authority for the guard
  // below); `allow_nullable_high_bound` (findings/nullable_bounds.md):
  // NULL sorts below every value in an NDB ordered index, so a HIGH-only
  // bound on a NULLABLE column would scan the NULL entries at the index
  // head while SQL comparison is UNKNOWN for NULL — wrong results.
  // Callers whose emit can append a NULL-excluding low bound
  // (single-table: setBound(col, BoundLT, NULL) = "col > NULL", the
  // mysqld range-optimizer idiom) pass true and keep the bound; the
  // NdbQueryBuilder-emitted roots cannot express a NULL bound operand
  // and pass false — the conjunct then stays a residual filter.
  void build_scan_config_candidates(
      DynamicArray<const NdbDictionary::Index*>& indexes,
      DynamicArray<ConditionalExpression*>& toplevel_conditions,
      DynamicArray<ScanConfig>& out_candidates,
      const TableRef* hint,
      bool defer_force_check = false,
      const NdbDictionary::Table* table = NULL,
      bool allow_nullable_high_bound = false,
      bool allow_in_ranges = false);
  // True if `index` is named in the table ref's index-hint list (case
  // insensitive).  Used to apply FORCE/USE/IGNORE INDEX.
  static bool index_named_in_hint(const NdbDictionary::Index* index,
                                  const TableRef* hint);
  // Reject (throw) a FORCE/USE/IGNORE INDEX hint on any joined table — index
  // hints are only honored on root-table scans.  Safe to call with NULL.
  void reject_index_hints_on_joins(const JoinClause* joins) const;
  // Per-scope scan-config selection pipeline (Phase I.9 for CTE bodies;
  // join_root_index_scan_plan.md for the main-query root of join
  // queries).  Loads the root table's indexes into the scope, walks
  // `where_ce` for top-level AND conjuncts, scores candidate index
  // plans, and (if a usable ordered index is found) flips the planner's
  // first JoinOp from TABLE_SCAN to INDEX_SCAN.  Bound vs residual
  // filter routing lives in
  // `scope.body_scan_config->condition_handling_map`.
  //
  // Callers gate the scope shape: CTE bodies call it only for
  // single-op bodies (passing the body's whole WHERE); the main scope
  // calls it for any real-table TABLE_SCAN root (passing only the
  // root-classified conjuncts, `join_where_ce[0]`).  A FORCE INDEX
  // hint bypasses the "no WHERE" early-out so it can throw the same
  // errors as the single-table path.
  void select_root_scan_config(QueryScope& scope,
                               ConditionalExpression* where_ce,
                               const TableRef* hint);
  // WP-F F3: QueryTree words of an IN-list candidate's ranges as
  // NdbQueryBuilder serializes them (one P_DATA block per range).
  Uint32 spj_in_range_words(const ScanConfig& sc,
                            DynamicArray<ConditionalExpression*>& conds,
                            const NdbDictionary::Table* tab);
  // True when every primary-key column of scope's root table has an
  // equality against a constant among the root-classified WHERE
  // conjuncts (join_where_ce[0]) — the shapes emit_root_op serves
  // better with readTuple / an equality-bound PK index scan.  Used to
  // keep root scan-config selection out of their way.
  bool root_pk_equality_covered(QueryScope& scope);
  bool load_cte_body_indexes(QueryScope& scope,
                             const NdbDictionary::Table* tab);
  static bool decimal_minmax_fits_64bit(
      NdbDictionary::Column::Type type,
      Int32 precision,
      Int32 scale);
  static bool minmax_index_source_type_supported(
      const NdbDictionary::Column* col);
  void select_cte_body_minmax_index(QueryScope& scope,
                                     const CteDefinition* cte);
  void analyze_ctes();
  void validate_having_references();
  void validate_having_support();
  void build_cte_scopes();
  // Re-checks the main query's ANTI_JOIN promotions once the CTE body
  // scopes exist, and rejects a SUM output whose argument can be NULL.
  void check_deferred_anti_joins();
  bool* collect_scope_column_refs(const SelectStatement& stmt);
  void mark_scope_column_ref(bool* refs, Uint32 col_idx) const;
  void mark_scope_column_refs_ce(bool* refs,
                                 const ConditionalExpression* ce) const;
  void mark_scope_column_refs_expr(
      bool* refs,
      const AggregationAPICompiler::Expr* expr) const;
  static QueryScope::ResolvedColumnRef lookup_relation_column(
      const JoinOp& op, Uint32 join_op_idx, const char* col_name);
  void resolve_columns_for_scope(QueryScope& scope,
                                 const SelectStatement& stmt,
                                 bool main_scope);
  void resolve_columns_for_cte_scope(QueryScope& scope,
                                     const SelectStatement& stmt);
  void resolve_cte_output_columns();
  void resolve_cte_output_columns_for_scope(QueryScope& scope);
  /**
   * C-1, J-2: refuse, as unsupported, a CTE whose outputs are not its
   * GROUP BY columns, in GROUP BY order, followed by its aggregates, each
   * once: the one layout in which the data nodes and the API number the
   * columns of a CTE row alike.  Called by validate_cte_execution_shapes().
   */
  void check_cte_output_layouts();
  void check_cte_output_layout(const CteDefinition* cte,
                               const QueryScope& scope);
  /**
   * Reject CTE shapes the kernel/SPJ doesn't currently support:
   * CTE_SCAN as an outer-join child (a defensive tripwire — the
   * planner doesn't emit it; see cte_filter_phase_g.md) and an index
   * or table scan below a CTE_SCAN root (RONDB-1121 F18), except an
   * index scan on 26.10.2 data nodes (RONDB-1124,
   * ronsql_release_plan.md A2, A3).  Then the order of each CTE's outputs
   * (check_cte_output_layouts).
   */
  void validate_cte_execution_shapes();
  // The scan checks of validate_cte_execution_shapes for the plan of the
  // main query (body NULL) or of the body of a CTE.
  void check_cte_execution_shape(const JoinPlan& plan,
                                 const CteDefinition* body,
                                 bool scan_below_cte_scan);
  /**
   * RONDB-1124 G1 (star_schema_chain_plan.md §4.1): refuse an aggregating
   * join, in the main query or a CTE body, with an index or table scan
   * that is neither the last table, on which the aggregation runs, nor
   * above it in the join tree.  DBSPJ does not join such a scan as SQL
   * does (wrong results).  After load(), so after chainForAggregation.
   */
  void check_aggregation_scans_on_path();
  void check_scans_on_aggregation_path(const JoinPlan& plan,
                                       const CteDefinition* body);
  /**
   * RONSQL-39 through CTEs (X-14): refuse, as unsupported, a GROUP BY
   * key of a CTE body or of the main query that is a CTE output whose
   * type, followed down the CTE chain, is BLOB or TEXT.
   */
  void check_cte_groupby_key_types();
  void check_cte_groupby_key_types(QueryScope& scope,
                                   const GroupbyColumns* groupby);
  /**
   * T-15: refuse, as unsupported, a statement whose scope reads an ENUM
   * or SET column (NDB keeps the index or bitmap, not the labels), right
   * after the scope's columns are resolved.
   */
  void check_enum_set_columns(const QueryScope& scope) const;
  /**
   * T-15: refuse, as unsupported, ORDER BY on a BIT column of more than
   * 32 bits in the main query or a CTE body with a LIMIT, whose words
   * every sort compares low word first.
   */
  void check_bit_orderby_columns();
  void check_bit_orderby_columns(QueryScope& scope,
                                 const SelectStatement& stmt);
  /**
   * C-6, O-3, O-10: the stored DATE, DATETIME, TIME, TIMESTAMP or YEAR
   * column a CTE output stands for, through CTE outputs that are a column
   * or a MIN / MAX of a column; NULL otherwise.  `packed` is set when a
   * MIN / MAX was crossed, so that the output holds the packed value in a
   * Bigunsigned virtual column.
   */
  const NdbDictionary::Column* temporal_cte_source(const QueryScope& scope,
                                                   Uint32 col_idx,
                                                   bool& packed) const;
  /**
   * O-10: refuse, as unsupported, SUM, AVG, arithmetic and a mixed
   * GREATEST / LEAST over a packed temporal CTE output, which would
   * compute on the packed integer, and a WHERE GREATEST / LEAST of a TIME
   * one compared with a string, which MySQL compares as strings.
   */
  void check_cte_temporal_outputs();
  void check_cte_temporal_outputs(const QueryScope& scope,
                                  const SelectStatement* stmt);
  void check_cte_temporal_agg_arg(const QueryScope& scope, TokenKind fun,
                                  const AggregationAPICompiler::Expr* arg)
      const;
  bool expr_has_packed_temporal(const QueryScope& scope,
                                const AggregationAPICompiler::Expr* e) const;
  bool pair_op_temporal_operands(const QueryScope& scope,
                                 const AggregationAPICompiler::Expr* e,
                                 const NdbDictionary::Column*& first) const;
  void check_cte_temporal_where(const QueryScope& scope,
                                const struct ConditionalExpression* ce) const;
  /**
   * RONDB-1124: refuse, as unsupported, arithmetic on a CHAR, VARCHAR or
   * LONGVARCHAR value in the main query and in each CTE body, which the
   * aggregation interpreter cannot compute (MySQL converts the string to
   * a number).  column_may_be_string: the column col_idx of the scope is
   * a stored string column, or a CTE output that passes one on or is a
   * MIN / MAX of one; expr_may_be_string: the value of e may be such a
   * string.  depth bounds the CTE outputs followed.
   */
  void check_string_arithmetic();
  void check_string_arithmetic(const QueryScope& scope) const;
  bool column_may_be_string(const QueryScope& scope, Uint32 col_idx,
                            Uint32 depth) const;
  bool expr_may_be_string(const QueryScope& scope,
                          const AggregationAPICompiler::Expr* e,
                          Uint32 depth) const;
  /**
   * C-6: the packed value of a constant compared with a packed temporal
   * CTE output of `src`'s type, as mysqld compares it; false when the
   * constant lies between two values of the type (`packed` is then the
   * one below).  Refuses the constants it cannot compare exactly.
   */
  bool cte_temporal_constant(const NdbDictionary::Column* src,
                             const struct ConditionalExpression* ce,
                             Uint64& packed) const;
  /**
   * J-6 = C-9: refuse, with a limit error, a join query whose CTE
   * subtrees and main plan need more than the 32 operations of one
   * pushed query, before execute_join builds it.
   */
  void check_pushed_query_size();
  /**
   * Resolve the (NdbDictionary::Column::Type, length, charset) tuple
   * for a column reference in `scope`, walking through chained CTE
   * output descriptors.  Mirrors the aggregate widening rules in
   * build_cte_virtual_tables so derived types stay consistent across
   * CTE chain layers.
   * Returns true on success.  Caller raises a clear error on false.
   */
  bool resolve_chained_column_type(QueryScope& scope, Uint32 col_idx,
                                    NdbDictionary::Column::Type& out_type,
                                    Uint32& out_length,
                                    const void*& out_cs,
                                    Int32& out_scale,
                                    Int32& out_precision);
  /**
   * RONDB-1124: the type the data node gives an arithmetic expression,
   * which it decides for each row from the types of its operands.  A CTE
   * output that aggregates an expression needs it beforehand: what reads
   * the output (the filter of a CTE scan, the load of another
   * aggregation) reads its 8 bytes by the declared type of the virtual
   * column, and nothing notices a wrong one.
   *
   *  is_double    DOUBLE, else BIGINT
   *  is_unsigned  of a BIGINT
   *  exact        MySQL computes the value exactly (no FLOAT or DOUBLE
   *               column takes part), so it is shown with a fixed scale
   *  scale, precision  what MySQL gives the exact value; 0 when not exact
   */
  struct ExprResultType {
    bool is_double;
    bool is_unsigned;
    bool exact;
    Int32 scale;
    Int32 precision;
  };
  /**
   * False when the type is not the same for every row or the expression
   * has no arithmetic type: CASE, GREATEST / LEAST, a string or temporal
   * operand, a column that does not resolve.
   */
  bool resolve_expr_result_type(QueryScope& scope,
                                const AggregationAPICompiler::Expr* e,
                                ExprResultType& out);
  /**
   * The virtual column type of a CTE output that is SUM, MIN, MAX or AVG
   * of an arithmetic expression (not of a plain column), in the scope of
   * the CTE body.  Used by resolve_chained_column_type and
   * build_cte_virtual_tables, which must agree.  False when
   * resolve_expr_result_type is.
   */
  bool resolve_expr_aggregate_type(QueryScope& body_scope, const Outputs* o,
                                   NdbDictionary::Column::Type& out_type,
                                   Int32& out_scale, Int32& out_precision);
  void analyze_subqueries();
  void analyze_subqueries_ce(ConditionalExpression* ce);
  void analyze_select_subqueries();
  // ORDER BY / LIMIT are parsed on every SELECT body.  The main SELECT's
  // are applied by ResultPrinter, and CTE bodies apply them in the kernel
  // (cte_orderby_limit_plan.md: single-owner redistribution + top-N at
  // the finalize barrier).  Subqueries would still silently ignore them
  // (wrong results vs MySQL), so those arms keep the prepare-time
  // rejection — see ronsql_orderby_limit_plan.md Phase 0.
  void reject_ignored_orderby_limit(const SelectStatement* stmt,
                                    const char* what,
                                    const char* name);
  // CTE-body ORDER BY / LIMIT (cte_orderby_limit_plan.md L4):
  // analyze-time shape gate + alias conversion, then emit-time
  // resolution to kernel OrderBy/Limit trailer words.
  void analyze_cte_body_orderby_limit(CteDefinition* cte);
  void resolve_cte_body_orderby_aliases(SelectStatement* stmt);
  bool emit_cte_orderby_limit(QueryScope& scope, CteDefinition* cte,
                              NdbAggregator* cteAgg);
  // Single-group CTE classification (cte_single_group_plan.md G3):
  // every GROUP BY column equality-bound to a constant in the body
  // WHERE => at most one group => defineCte(CTE_SINGLE_GROUP).
  bool is_single_group_cte_body(QueryScope& scope,
                                const SelectStatement* stmt);
  bool where_binds_column_to_const(
      struct ConditionalExpression* ce, QueryScope& scope,
      const QueryScope::ResolvedColumnRef& target);
  struct ConditionalExpression* find_const_equality_for(
      struct ConditionalExpression* ce, QueryScope& scope,
      const QueryScope::ResolvedColumnRef& target);
  // COUNT(*) fragment-stats shortcut
  // (ronsql_count_star_shortcut_plan.md W1): answer
  // SELECT COUNT(*) FROM t (no WHERE/GROUP BY/HAVING) from the
  // per-fragment ROW_COUNT pseudo-column instead of scanning.
  bool is_count_star_only_query();
  void execute_count_star_shortcut();
  void merge_same_table_subqueries();
  bool same_inner_filter(struct ConditionalExpression* a,
                         const LexCString& alias_a,
                         struct ConditionalExpression* b,
                         const LexCString& alias_b);
  void rewrite_select_subqueries_as_joins();
  void decorrelate_exists();
  /*
   * RONDB-1167: NOT EXISTS (SELECT ... FROM inner WHERE inner.k = outer.k
   * [AND conditions on inner]) as an anti-join of the main statement, as
   * TPC-H Q22 needs it for more keys than a key list holds:
   *
   *   ... FROM customer WHERE ... AND NOT EXISTS
   *       (SELECT * FROM orders WHERE o_custkey = c_custkey)
   *
   * and EXISTS (`negated` false) as a semi-join, as TPC-H Q4 needs it
   * (semi_join_plan.md):
   *
   *   ... FROM orders WHERE ... AND EXISTS
   *       (SELECT * FROM lineitem WHERE l_orderkey = o_orderkey AND ...)
   *
   * The inner table becomes the last joined table of the statement: its
   * correlation equalities are the join conditions and its other
   * conditions the filter of the joined table (JoinClause::on_expression).
   * In the plan it is the aggregation leaf:
   *  - NOT EXISTS, JoinClause::ANTI_JOIN: an index scan with MatchNullOnly;
   *    the data nodes give the aggregation the rows of the outer table
   *    without a match (the existence join,
   *    ndbd_support_existence_join_agg()).
   *  - EXISTS on the whole primary key or a whole unique index of the
   *    inner table, JoinClause::INNER_JOIN: a lookup, which finds at most
   *    one row, so the inner join is the semi-join.
   *  - other EXISTS, JoinClause::SEMI_JOIN: an index scan with
   *    MatchNonNull | MatchFirst that ends each range at its first row and
   *    gives that row to the aggregation (ndbd_support_semi_join_agg()).
   *    Only when the inner table is partitioned by correlation columns
   *    (exists_key_prunes()): the range of a row then goes to one
   *    fragment, else each fragment with a match would count it.
   *
   * Taken when all of this holds; otherwise the function returns false with
   * nothing changed, and decorrelate_exists() makes the key list as before:
   *  - the main statement aggregates, reads one stored table, and has no
   *    WITH clause, no SELECT-list subquery and no other EXISTS or NOT
   *    EXISTS that became a join;
   *  - the subquery has no GROUP BY, HAVING, ORDER BY, LIMIT, aggregate or
   *    index hint;
   *  - every correlation equality is between identically declared columns,
   *    and together their inner columns are the leading part of an ordered
   *    index of the inner table, not its whole primary key or a whole
   *    unique index (NOT EXISTS: those make a lookup, which has no
   *    existence join), or (EXISTS) such a whole key;
   *  - every other condition of the subquery names columns of the inner
   *    table only and has no subquery;
   *  - no column that the main statement names without its table is a
   *    column of the inner table too, and the main statement names at most
   *    MAX_LINKED_PROJS columns: as a join it reads them as linked columns;
   *  - every data node has the existence join (NOT EXISTS) or, for an
   *    EXISTS index scan, the semi-join.
   * `inner_conjuncts` are the top-level conjuncts of the subquery's WHERE.
   */
  bool exists_as_join(SelectStatement& inner_stmt,
                      const NdbDictionary::Table* inner_table,
                      ConditionalExpression** inner_conjuncts,
                      Uint32 num_inner, bool negated);
  /* Whether an index scan of `inner_table` bound equal on the columns
   * `key_cols` (the correlation columns of an EXISTS) goes to one fragment
   * for each parent row: every partition key column of the table is one
   * of them, and the table has no partition hash fanout.  As the NDB API
   * prunes such a scan (NdbQueryIndexScanOperationDefImpl::
   * appendPrunePattern), which the data nodes need for the semi-join. */
  bool exists_key_prunes(const NdbDictionary::Table* inner_table,
                         const char* const* key_cols,
                         Uint32 num_keys) const;
  /* Whether every column that `ce`, a condition of an EXISTS subquery,
   * names is a column of the inner table: written with the alias of the
   * inner table, or without a table and a column of `inner_table`. */
  bool exists_condition_names_inner(const ConditionalExpression* ce,
                                    const LexCString& inner_alias,
                                    const NdbDictionary::Table* inner_table)
      const;
  /* Make every column name in `ce` one that is qualified with
   * `inner_alias`, so that the join resolves it to the inner table also
   * when the outer table has a column of that name. */
  void qualify_exists_condition(ConditionalExpression* ce,
                                const LexCString& inner_alias);
  void decorrelate_scalar();
  // The correlation predicate decorrelate_scalar() rewrites: an equality
  // between a column of the inner table and one of the outer query.
  bool has_correlation_predicate(const SelectStatement* inner_stmt);
  // S-2: refuses a correlated scalar subquery used as a condition.
  void reject_correlated_scalar_conditions(const ConditionalExpression* ce);
  void compile();
  void register_condition_linked_projections(
      QueryScope& scope, const ConditionalExpression* ce);
  void build_agg_linked_projections();
  void build_cte_linked_projections();
  void determine_explain();
  bool is_avro_output(const Outputs* o) const;
  void prepare_avro_outputs();
  /**
   * O-13: refuse, before any scan, a SELECT output of a type the result
   * printers cannot print: BIT, BLOB, TEXT and the old DECIMAL and
   * temporal formats, as a GROUP BY key or passed through.
   */
  void check_printed_output_types();
  /**
   * O-11: under JSON and JSON_ASCII output, refuse two SELECT outputs of
   * the same name, which would be one key of each row object.
   */
  void check_json_output_names() const;
  bool unload_schema();
  void handle_ronsql_exception(std::exception_ptr eptr);

  // Functions used in execution phase
public:
  void execute(); // todo make sure we can execute several times, do not mutate. Make this a separate object that takes a preparer as const input (This todo from review 2024-08-22 with MR)
  // X-4: true when a SELECT output of this prepared statement is a
  // BINARY or VARBINARY column, which the JSON output that
  // execute_subqueries() reads carries as base64 text.
  bool has_binary_output();
private:
  // Start m_trans, tagged with the rate limit identity if there is one.
  // Every transaction of a query is started here.  X-16: with
  // hint_pk_lookup, the key reads of the single-table lookup arms
  // (m_pk_lookup) follow, and the transaction starts on a node that
  // holds a replica of the first key (start_pk_hinted).
  void start_transaction(bool hint_pk_lookup = false);
  NdbTransaction* start_pk_hinted(Ndb* ndb);
  void cleanup_trans();
  void execute_subqueries();
  void substitute_subquery_results();
  // X-4: writes the constant a subquery result stands for into `out`.
  void set_subquery_constant(struct ConditionalExpression* out,
                             const SubqueryResult& value);
  bool is_subquery_value(const struct ConditionalExpression* ce) const;
  // X-4, F-10: makes a comparison of an integer or DECIMAL column with a
  // number a subquery returned compare as MySQL does.
  void exact_subquery_comparison(struct ConditionalExpression* cmp);
  // ... every such comparison with a scalar subquery result in ce.
  void exact_subquery_comparisons(struct ConditionalExpression* ce);
  // The fractional digits an integer (0) or DECIMAL column holds; false
  // for a column of any other type.
  bool exact_numeric_column_scale(Uint32 col_idx, int* scale);
  // polarity: 1 under an even number of NOTs, -1 under an odd number, and
  // 0 where the exact truth value matters (XOR, IS, comparisons).
  // is_condition: ce is the whole WHERE or an operand of AND, OR, XOR or
  // NOT, so a scalar subquery there is a condition, not a value (S-2).
  // string_operand: ce is compared with a MIN or MAX, so in HAVING a
  // scalar subquery there may return a string (O-8).
  void substitute_subquery_results_ce(ConditionalExpression** ce_ptr,
                                      int polarity = 1,
                                      bool is_condition = false,
                                      bool string_operand = false);
  // S-2: replaces a scalar subquery used as a condition by TRUE, FALSE or
  // UNKNOWN, in the forms fold_where_after_substitution() folds.
  void substitute_condition_result(ConditionalExpression* ce,
                                   const SubqueryResult& result);
  // X-3: what a WHERE condition is once the constants that scalar
  // subqueries substituted are folded into it.  A comparison with NULL
  // is UNKNOWN, and WHERE keeps only the rows where it is TRUE: UNKNOWN
  // keeps the same rows as FALSE under an even number of NOTs and as
  // TRUE under an odd number (polarity 1 and -1).  The truth is that of
  // the whole WHERE, not of the subexpression alone.
  enum class FoldedTruth { ALWAYS_TRUE, ALWAYS_FALSE, VARIES };
  // Sets *out to ce, or to a new tree for VARIES when something folded.
  // Nodes are never changed in place: the plan shares them.
  FoldedTruth fold_where_constants(struct ConditionalExpression* ce,
                                   int polarity,
                                   struct ConditionalExpression** out);
  // Folds a list of top-level conjuncts; an ALWAYS_TRUE one becomes NULL.
  void fold_where_conjuncts(DynamicArray<ConditionalExpression*>& conjuncts);
  // Folds every WHERE structure the plan made at prepare time and sets
  // m_where_never_true.
  void fold_where_after_substitution();
  void execute_join();
  // Pass-through row delivery for projection-only main SELECTs.
  // Originally Phase E.3 (single CTE_SCAN root); generalized in
  // Phase I.8 to multi-op shapes.  Each output column is routed through
  // resolved descriptors; CTE refs use the virt-table descriptor and
  // real-table refs use the stored dictionary column descriptor.
  // Caller passes the prepared NdbQuery* and the per-op
  // cteVirtualTables array (NULL entries for non-CTE ops).
  void execute_passthrough_drain(class NdbQuery* query,
                                 NdbDictionary::Table** cteVirtualTables);
  // Returns true iff the query routes through the multi-op join path:
  // either AST joins are present, or the FROM root names a CTE alias
  // (which forces QueryPlanner to produce a CTE_SCAN root op and the
  // emit/execute path to use the multi-op infrastructure).
  bool is_join_query() const;
  /* J-9: how the root operation of a join plan reads its rows.
   * decide_root_access() makes the choice; emit_root_op() builds what it
   * decided and EXPLAIN prints it, so the two cannot disagree. */
  struct RootAccess {
    enum class Kind : uint8_t {
      NOT_DECIDED = 0,    // EXPLAIN only: the root's WHERE holds a subquery
      REFUSED,            // the shape is refused; refusal says why
      TABLE_SCAN,         // scanTable, filter = the whole WHERE
      INDEX_SCAN,         // scan-config index scan: bounds and filter
      PK_LOOKUP,          // readTuple on the primary key
      PK_INDEX_SCAN,      // scanIndex on an ordered index of the PK
      CTE_SCAN,           // scanCte, filter = the whole WHERE
      CTE_LOOKUP,         // lookupCte on the full virtual-table key
      CTE_GROUP_PROBE,    // G4: lookupCte, key from the CTE body's WHERE
      CTE_SCALAR_LOOKUP   // lookupCte of a scalar CTE, dummy key
    };
    Kind kind = Kind::NOT_DECIDED;
    // X-3: the WHERE is never TRUE; the root passes no row.
    bool passes_no_row = false;
    // The filter on the root's rows, NULL for none: the whole WHERE for
    // a scan, the conjuncts left after the key for a lookup.
    struct ConditionalExpression* filter = NULL;
    // PK_LOOKUP, PK_INDEX_SCAN, CTE_LOOKUP, CTE_GROUP_PROBE: the
    // constant of each key column, in key order.
    int nkeys = 0;
    struct ConditionalExpression* key_const[NDB_MAX_NO_OF_ATTRIBUTES_IN_KEY];
    // INDEX_SCAN, PK_INDEX_SCAN
    const NdbDictionary::Index* index = NULL;
    // Why a lookup was not taken where the WHERE binds the whole key;
    // NULL when it was, or when the WHERE does not bind the key.
    const char* reason = NULL;
    // TABLE_SCAN: the WHERE binds the whole key, but the table has no
    // ordered index on its primary key for a PK_INDEX_SCAN.
    bool no_pk_index = false;
    // REFUSED: the error message.
    const char* refusal = NULL;
  };
  // Whether the scope aggregates: a CTE body always does, the main query
  // when it is an aggregate query.
  bool scope_aggregates(const QueryScope& scope) const;
  // cte_vt: the root's virtual table when the root is a CTE_SCAN.
  // residual_code: when not NULL, a PK_LOOKUP's filter is built into it
  // (the decision needs its size); emit_root_op uses it.
  void decide_root_access(QueryScope& scope, bool aggregating,
                          const NdbDictionary::Table* cte_vt,
                          NdbInterpretedCode* residual_code,
                          RootAccess& ra);
  void emit_root_op(NdbQueryBuilder* qb, QueryScope& scope,
                    const NdbQueryOperationDef** opDefs,
                    NdbAggregator* singleAgg = nullptr,
                    NdbDictionary::Table** cteVirtualTables = nullptr);
  // Shared emit for a scan-config-selected index-scan root (Phase I.9
  // CTE bodies + main-query roots).  Builds the NdbQueryIndexBound
  // low/high chains from the scope's flattened conjuncts +
  // condition_handling_map, routes residual conjuncts (map == -1) into
  // an InterpretedCode filter on rootOpts, and returns the scanIndex
  // operation def.
  const NdbQueryOperationDef* emit_index_scan_root(
      NdbQueryBuilder* qb, QueryScope& scope,
      const NdbDictionary::Table* tab,
      const NdbDictionary::Index* idx,
      NdbQueryOptions& rootOpts);
  void build_cte_virtual_tables(const JoinPlan& plan,
                                NdbDictionary::Table** out);
  // F29: reject a linked join key with a CTE side whose two columns are
  // not identically declared (see the definition).
  void check_cte_join_key_types(const JoinPlan& plan, Uint32 op_idx,
                                NdbDictionary::Table** cteVirtualTables);
  bool dynamic_first_match() const;
  void emit_child_ops(NdbQueryBuilder* qb, QueryScope& scope,
                      const NdbQueryOperationDef** opDefs,
                      NdbAggregator* singleAgg,
                      NdbAggregator** leafAggs,
                      NdbDictionary::Table** cteVirtualTables);
  // all_virt_tabs: the virtual tables of the scope's CTE operations, by
  // operation.  A filter that reads a column of the first table's CTE
  // needs it (RONDB-1124); the filter of a first table has none above it.
  void emit_cte_lookup_filter(NdbInterpretedCode& code,
                              QueryScope& scope,
                              Uint32 op_idx,
                              NdbDictionary::Table* virtTab,
                              struct ConditionalExpression* where_ce,
                              NdbDictionary::Table** all_virt_tabs = NULL);
  // RONDB-1124: a comparison between the outputs of two CTEs.
  bool ce_reads_cte_column_of_op(const QueryScope& scope,
                                 const ConditionalExpression* ce,
                                 Uint32 op_idx) const;
  const NdbDictionary::Column* upper_cte_filter_column(
      QueryScope& scope, Uint32 op_idx, Uint32 col_idx,
      NdbDictionary::Table** all_virt_tabs, Uint32& position);
  // C-6: one CTE_LOOKUP filter atom on a packed temporal CTE output.
  void emit_cte_temporal_filter_atom(
      NdbInterpretedCode& code,
      Uint32 position,
      const NdbDictionary::Column* src,
      const struct ConditionalExpression* const_side,
      TokenKind op,
      bool swapped,
      Uint32 fail_label);
  // Part B of join_nest_semantics_plan.md: join-condition LEFT->INNER
  // promotion over the flat AST join list, run in parse() before the
  // non-aggregate gate and before everything that consumes join types
  // (planner match types, EXPLAIN parse tree).  An effectively-INNER
  // join whose ON references a LEFT-joined alias eliminates that
  // alias's NULL-extended rows (join conditions are null-rejecting
  // equalities), making the LEFT equivalent to INNER — MySQL's
  // simplify_joins rewrite.  One backward pass is exact: ON conditions
  // only reference earlier aliases.  Runs on the main query's joins and
  // on every CTE body's joins (build_cte_scopes, E-8).
  void promote_left_joins(JoinClause* joins);
  void collect_pk_equalities(struct ConditionalExpression* ce,
                             const NdbDictionary::Table* table,
                             struct ConditionalExpression* pk_const[],
                             struct ConditionalExpression* pk_eq_ce[] = NULL);
  // Phase 0a (non_aggregate_phase_0.md): AND-flatten the simplified root
  // WHERE, drop every conjunct consumed as a PK equality (pointer
  // identity with consumed[]), and recombine the rest with T_AND.
  // Returns false when the WHERE has more top-level conjuncts than the
  // flatten cap — the caller must then skip the PK-equality optimization
  // and use the full-filter scan fallback (always correct).  On success
  // sets *residual_out (NULL when every conjunct was consumed).  Both
  // walks must run on the same simplify_ce output for pointer identity
  // to hold.
  bool build_root_residual(struct ConditionalExpression* where_ce,
                           struct ConditionalExpression* const consumed[],
                           int nkeys,
                           struct ConditionalExpression** residual_out);
  // Ordered-index equality scan over the full PK — used when the WHERE
  // fully covers the PK by equality but a readTuple root is unavailable
  // (a scan child exists, or the residual filter exceeds the lookup-op
  // program cap).  Attaches the residual conjuncts as an InterpretedCode
  // filter.  pk_ordered_idx is the ordered index on the PK columns that
  // decide_root_access found.
  const NdbQueryOperationDef* emit_pk_equality_index_scan_root(
      NdbQueryBuilder* qb, QueryScope& scope,
      const NdbDictionary::Table* root_table,
      const NdbDictionary::Index* pk_ordered_idx,
      struct ConditionalExpression* const pk_const[], int nkeys,
      struct ConditionalExpression* residual,
      NdbQueryOptions& rootOpts);
  // Phase 0b: col_idx-indexed ColumnMetadata (charset / precision /
  // scale / temporal tag per referenced column), built from the main
  // scope's resolved dict columns.  Shared by the aggregate and
  // pass-through ResultPrinter constructions.
  ResultPrinter::ColumnMetadata* build_result_column_metadata();
  bool column_uses_float_display(QueryScope& scope, Uint32 col_idx);
  void apply_filter_top_level(NdbScanFilter* filter);
  // X-3: the whole filter, rejecting every row (m_where_never_true).
  void apply_reject_all_filter(NdbScanFilter* filter);
  // J-5: the WHERE filter of a join or CTE operation, built into `code`
  // and finalised, and its attachment to the operation's options; a
  // failed step throws its NDB error with the message `what`.
  void build_where_filter(NdbInterpretedCode& code, QueryScope& scope,
                          struct ConditionalExpression* ce,
                          const char* what);
  void set_where_filter(NdbQueryOptions& opts,
                        const NdbInterpretedCode& code, const char* what);
  void apply_filter(NdbScanFilter* filter, QueryScope& scope,
                    struct ConditionalExpression* ce);
  void apply_filter_cmp(NdbScanFilter* filter, QueryScope& scope,
                        NdbScanFilter::BinaryCondition cond,
                        struct ConditionalExpression* left,
                        struct ConditionalExpression* right);
  // SUBSTRING(col, pos, len) <cond> 'string': `left` is the T_SUBSTRING.
  void apply_filter_substring_cmp(NdbScanFilter* filter, QueryScope& scope,
                                  NdbScanFilter::BinaryCondition cond,
                                  struct ConditionalExpression* left,
                                  struct ConditionalExpression* right);
  void apply_filter_like(NdbScanFilter* filter, QueryScope& scope,
                         NdbScanFilter::BinaryCondition cond,
                         struct ConditionalExpression* left,
                         struct ConditionalExpression* right);
  void apply_filter_isnull(NdbScanFilter* filter, QueryScope& scope,
                           struct ConditionalExpression* ce);
  // The longest string literal encode_constant takes for a VARCHAR column.
  enum class LiteralLimit
  {
    // The length of the column.  For a value that goes to a place of the
    // column's size (a key row), or to an NDB API call that refuses a
    // longer one (a bound, a key operand, a scan filter).
    COLUMN,
    // What the length prefix of the column's type can say.  For a value that
    // the data nodes only compare with the column, by its own length: a
    // longer one is a valid comparison there.
    COMPARED
  };
  raw_value encode_constant(struct ConditionalExpression *ce,
                            const NdbDictionary::Column* col,
                            LiteralLimit limit = LiteralLimit::COLUMN);
  // A string literal (UTF-8) converted to the character set of `col`.
  LexString literal_in_column_charset(LexString lit,
                                      const NdbDictionary::Column* col);
  // A pushed-query constant for `col` from encode_constant's bytes (F14:
  // NdbQueryBuilder::constValue(ptr, len) takes a variable-size value
  // without its length prefix).
  const NdbQueryOperand* query_const_value(NdbQueryBuilder* qb, raw_value rv,
                                           const NdbDictionary::Column* col);
  // The ignored key of a lookupCte over a scalar CTE (root or cross-join
  // child), typed and sized for the virtual primary key, its first output.
  const NdbQueryOperand* scalar_cte_dummy_key(
      NdbQueryBuilder* qb, const NdbDictionary::Table* virtTab);
  struct ConditionalExpression* simplify_ce(struct ConditionalExpression* ce,
                                            int maxdepth);
  // F-2: writes -n into out and returns true when n is a T_INT or
  // T_FLOAT; returns false and leaves out alone otherwise.  A T_FLOAT
  // substituted from a scalar subquery result has no source text and
  // gets none.  INT64_MIN fails the statement, as in MySQL.
  bool negate_numeric_constant(const struct ConditionalExpression* n,
                               struct ConditionalExpression* out);
  // F-9, F-11: true when the constant k is not a value of a FLOAT,
  // DATETIME or TIMESTAMP column of this type and precision; *bound is
  // then a constant of the type, the largest value below k when
  // *bound_is_below, else the lowest value (every value is above k).
  bool inexact_comparison_constant(NdbDictionary::Column::Type type,
                                   Int32 precision,
                                   const struct ConditionalExpression* k,
                                   struct ConditionalExpression** bound,
                                   bool* bound_is_below);
  // F-9, F-11: ce with each comparison of such a column with such a
  // constant replaced by comparisons with constants of the column's type
  // that hold in the same rows (see the definition).
  struct ConditionalExpression* exact_constant_comparisons(
      QueryScope& scope, struct ConditionalExpression* ce);
  struct ConditionalExpression* exact_constant_comparison(
      QueryScope& scope, struct ConditionalExpression* ce);
  // F-5: NOT ce with the NOT moved one level down, for a ce that has a
  // GREATEST / LEAST comparison below NOT, AND, OR and XOR (see the
  // definition).  simplify_ce simplifies the result.
  struct ConditionalExpression* negate_minmax_condition(
      struct ConditionalExpression* ce);
  // D11: lower a `GREATEST(...) <cmp> const` / `LEAST(...) <cmp> const`
  // comparison (either operand may be the min/max node) into a boolean
  // OR/AND of per-argument column-vs-constant comparisons (with IS NOT NULL
  // guards on the OR direction).  Called from simplify_ce, only where no
  // NOT is above the comparison (F-5).
  struct ConditionalExpression* rewrite_minmax_comparison(
      TokenKind cmp_op,
      struct ConditionalExpression* left,
      struct ConditionalExpression* right,
      int maxdepth);
  void programAggregator(NdbAggregator* aggregator);
  void programAggregator_join(QueryScope& scope, SelectStatement& stmt,
                              NdbAggregator* aggregator,
                              NdbDictionary::Table* const* cteVirtualTables
                                  = NULL);
  // The slot of the hidden sentinel COUNT of a cross-table filter: the
  // one after every aggregate slot of the compiled program, AVG of a
  // CTE body included (D-4).
  static Uint32 cross_filter_sentinel_slot(
      const AggregationAPICompiler& agg);
  // F16: a failed Sum / Avg emit; names an unsupported SUM / AVG over a
  // string or temporal column (see the definition).  Always throws.
  [[noreturn]] void throw_sum_avg_emit_error(NdbAggregator* aggregator,
                                             const SelectStatement& stmt,
                                             Uint32 agg_id, bool is_avg);
  Uint32 embedded_filter_expr_word_count(QueryScope& scope,
                                         struct ConditionalExpression* ce,
                                         Uint32 leaf_idx);
  // `cur_pos` tracks the word position inside the embedded program
  // (incremented per emitted word); `null_fail_target` is the position
  // a nullable operand's NULL guard jumps to (UNKNOWN rejects the
  // atom — findings/nullable_bounds.md, the nb-8 "code 1872" finding).
  void emit_embedded_filter_expr(NdbAggregator* agg, QueryScope& scope,
                                 struct ConditionalExpression* ce,
                                 Uint32 leaf_idx, Uint32 reg, Uint32 tmp_reg,
                                 Uint32& cur_pos, Uint32 null_fail_target);
  void generate_embedded_filter_condition(NdbAggregator* aggregator,
                                          QueryScope& scope,
                                          struct ConditionalExpression* ce,
                                          Uint32 true_output,
                                          Uint32 false_output,
                                          Uint32 leaf_idx);
  void generate_embedded_condition(NdbAggregator* aggregator,
                                   QueryScope& scope,
                                   struct ConditionalExpression* ce,
                                   Uint32 then_arm_raw_size,
                                   NdbDictionary::Table* const*
                                       cteVirtualTables,
                                   bool use_custom_outputs = false,
                                   Uint32 first_exit_output = 0,
                                   Uint32 second_exit_output = 0,
                                   Uint32 agg_leaf_idx_override = 0xFFFFFFFF);
  const NdbDictionary::Column* resolve_case_condition_column(
      QueryScope& scope,
      struct ConditionalExpression* col_side,
      NdbDictionary::Table* const* cteVirtualTables);
  // Phase I.5 v2b: walk m_greatest_least_pair_loads and reject any
  // unsupported column operand.  Run at compile() time, after column
  // resolution has populated each scope's descriptors.
  void validate_greatest_least_pair_loads();
  // Phase I.21: top-level GREATEST / LEAST is implemented as an
  // implicit MAX over a scalar expression and is only valid for scalar
  // CTE outputs.  Ordinary table columns need a real SELECT-level
  // expression evaluator, not this aggregate wrapper.
  void validate_implicit_scalar_pair_ops();
  bool is_scalar_cte_qualifier(const LexCString& qualifier) const;
  void validate_implicit_scalar_pair_op_expr(
      AggregationAPICompiler::Expr* expr) const;
  // Phase I.5 v4: emit the kernel program for one Greatest2 / Least2
  // pair-op.  Expands to either a 14-word embedded normal-interpreter
  // program (NULL-test on each operand -> SetRegNull, otherwise
  // BRANCH_(GE|LE)_REG_REG to choose output 0/1) or a 9-word body
  // (no NULL test).  The nullable path appends Mov + Skip +
  // SetRegNull; the non-null path appends only Mov.  The embedded
  // program output selects the expression-local path without stopping
  // unrelated aggregate updates.
  void emit_pair_op_embedded(NdbAggregator* aggregator,
                             Uint32 dest,
                             Uint32 src,
                             bool is_greatest,
                             bool needs_null_check);
  // Phase I.5 v4 fast path: walk a Greatest2 / Least2 Expr tree and
  // return true iff any leaf Load reaches a nullable column, a column
  // of an outer-joined table, or an unresolved CTE virtual column
  // (where nullability isn't known at compile time).  Used by
  // `prepare_pair_op_null_check_cache` to populate the
  // AggregationAPICompiler's per-program-index decision cache.
  bool compute_pair_op_needs_null_check(
      const QueryScope& scope,
      AggregationAPICompiler::Expr* expr) const;
  // Fill scope.agg->m_pair_op_needs_null_check (one entry per
  // m_program slot; only meaningful at pair-op slots) before any
  // raw_word_size or pair-op emission consumes it.  Idempotent.
  void prepare_pair_op_null_check_cache(QueryScope& scope);
  // Fill scope.agg->m_load_is_decimal (one entry per m_program slot)
  // before any raw_word_size query.  load_column(src) returns the
  // column the emitter loads for a Load of source src, NULL if unknown.
  void prepare_load_width_cache(
      QueryScope& scope,
      const std::function<const NdbDictionary::Column*(Uint32)>&
          load_column);
  void require_cte_case_condition_column_output(QueryScope& scope,
                                                Uint32 op_idx,
                                                Uint32 cidx);
  void print_result_json(NdbAggregator* aggregator);
  void print();
  void print_join_plan_ops(QueryScope& scope, const char* line_prefix);
  // J-9: the "Root access:" line of a join plan's root.
  void print_root_access(QueryScope& scope, const char* indent);
  // F5 (partition_hash_fanout_join_plan.md §3.5): the "Pruning:" line
  // of a scan of a table with partition hash fanout, from "Pruning: "
  // on; none_reason NULL means the scan goes to the fanout interval of
  // the base key.
  void print_fanout_pruning(const NdbDictionary::Table* tab,
                            const char* none_reason);
  // Why a scan-config scan (a single-table scan or a join root) of a
  // fanout table is not pruned to an interval, NULL when it is: the
  // rule of NdbIndexScanOperation::setBound and of
  // NdbQueryIndexScanOperationDefImpl::checkPrunable.
  const char* scan_config_fanout_reason(
      const NdbDictionary::Table* tab, const ScanConfig* sc,
      DynamicArray<ConditionalExpression*>& conds);
  // Why a child index scan of a fanout table is not pruned to the
  // interval of each parent row, NULL when it is: the rule of
  // NdbQueryIndexScanOperationDefImpl::appendPrunePattern.
  const char* child_fanout_reason(const JoinOp& op);
  void print(struct ConditionalExpression* ce,
             LexString prefix);
  // E-1: the arguments of GREATEST / LEAST, and a subquery by its table.
  void print_arg_list(struct ConditionalExpression* list,
                      LexString prefix, bool last);
  void print_subquery_source(const SelectStatement* stmt);
  // EXPLAIN: an EXPRESSION output (RONDB-1124), its aggregates named as
  // the aggregate compiler prints them.
  void print_output_expression(std::basic_ostream<char>& out,
                               const ConditionalExpression* expr);

public:
  ~RonSQLPreparer();
};

#endif
