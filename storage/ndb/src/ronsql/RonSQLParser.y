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

/*
 * RonSQLParser.y is the parser file. The "GNU Project parser generator",
 * `bison', will generate RonSQLParser.y.hpp and RonSQLParser.y.cpp from this
 * file.
 */

%define api.pure full
%parse-param {yyscan_t scanner}
%lex-param {yyscan_t scanner}
%define api.prefix {rsqlp_}
%locations
%define api.location.type {LexLocation}

/* This section will go into RonSQLParser.y.hpp, near the top. */
%code requires
{
typedef void * yyscan_t;
#include <type_traits>
#include "LexString.hpp"
#include "RonSQLPreparer.hpp"
#include "AggregationAPICompiler.hpp"

// Syntax-only column reference. Register it in the enclosing action so that
// allocation, compiler creation and authorization recording keep their order.
struct RonSQLColumnReference
{
  bool qualified;
  LexCString qualifier;
  LexCString name;

  Uint32 column_idx(RonSQLPreparer::Context* parser_context) const
  {
    if (qualified)
      return parser_context->qualified_column_name_to_idx(qualifier, name);
    return parser_context->column_name_to_idx(name);
  }
};

static_assert(std::is_trivial<RonSQLColumnReference>::value,
              "Bison semantic values must remain trivial.");

// Let Bison use the arena and throw std::bad_alloc on allocation failure.
#define YYMALLOC(SIZE) \
  ronsql_parser_alloc(context, (SIZE), alignof(union yyalloc))
#define YYFREE(PTR) void()

// Let bison know it's okay to move the stack using memcpy. This could otherwise
// lead to OOM errors.
#define RSQLP_LTYPE_IS_TRIVIAL 1
#define RSQLP_STYPE_IS_TRIVIAL 1

// #define YYMAXDEPTH 10000 is the default.

// Redefine default location propagation
# define YYLLOC_DEFAULT(Cur, Rhs, N) \
do \
  if (N) \
    { \
      (Cur).begin = YYRHSLOC(Rhs, 1).begin; \
      (Cur).end = YYRHSLOC(Rhs, N).end; \
    } \
  else \
    { \
      (Cur).begin = (Cur).end = YYRHSLOC(Rhs, 0).end; \
    } \
while (0)

#define yycheck rsqlp_check
#define yydefact rsqlp_defact
#define yydefgoto rsqlp_defgoto
#define yypact rsqlp_pact
#define yypgoto rsqlp_pgoto
#define yyr1 rsqlp_r1
#define yyr2 rsqlp_r2
#define yystos rsqlp_stos
#define yytable rsqlp_table
#define yytranslate rsqlp_translate
}

/* This section will go into RonSQLParser.y.cpp, near the top. */
%code top
{
#include <new>
#include <stdio.h>
#include <stdlib.h>
#include "RonSQLParser.y.hpp"
#include "RonSQLLexer.l.hpp"

static void*
ronsql_parser_alloc(RonSQLPreparer::Context* parser_context,
                    size_t bytes, size_t alignment)
{
  void* ptr = parser_context->alloc_bytes(
      RonSQLAllocationTestHook::Site::PARSER_STACK, bytes, alignment);
  if (unlikely(ptr == NULL))
    throw std::bad_alloc();
  return ptr;
}

extern void rsqlp_error(RSQLP_LTYPE* yylloc, yyscan_t yyscanner, const char* s);
#define context (rsqlp_get_extra(scanner))
/* Unfortunately initptr got a little complex. It just means that we assume THIS
 * to be of type SOMETYPE*&, allocate sizeof(SOMETYPE) new memory and set THIS
 * to the address of the new allocation. In other words, it should be equivalent
 * to:
 * THIS = context->get_allocator()->alloc_exc<SOMETYPE>(1);
 */
#define initptr(THIS) do \
  { \
    THIS = context->get_allocator()->alloc_exc<std::remove_pointer<std::remove_reference<decltype(THIS)>::type>::type>(1); \
  } while (0)
#define init_aggfun(RES,LOC,FUN,ARG) do \
  { \
    initptr(RES); \
    RES->type = Outputs::Type::AGGREGATE; \
    RES->aggregate.fun = FUN; \
    RES->aggregate.arg = ARG; \
    RES->output_name = LexString{(LOC).begin, size_t((LOC).end - (LOC).begin)}; \
    RES->aggregate.implicit_scalar_pair_op = false; \
    RES->next = NULL; \
  } while (0)
#define init_expr_output(RES,LOC,EXPR) do \
  { \
    context->expression_output(EXPR); \
    initptr(RES); \
    RES->type = Outputs::Type::EXPRESSION; \
    RES->expression.expr = EXPR; \
    RES->output_name = LexString{(LOC).begin, size_t((LOC).end - (LOC).begin)}; \
    RES->next = NULL; \
  } while (0)
#define init_cond(RES,LEFT,OP,RIGHT) do \
  { \
    initptr(RES); \
    RES->args.left = LEFT; \
    RES->op = OP; \
    RES->args.right = RIGHT; \
  } while (0)
}

/* This defines the datatype for an AST node. This includes lexer tokens. */
%union
{
  TokenKind tokenkindval;
  Int64 bival;
  struct
  {
    double dbl;
    LexString ls;
  } fpval;
  bool bval;
  LexString str;
  LexCString str_c;
  RonSQLColumnReference column_ref_value;
  RonSQLListBuilder<Outputs> outputs_linked_list;
  Outputs* output;
  struct GroupbyColumns* groupby_cols;
  RonSQLListBuilder<GroupbyColumns> groupby_list;
  struct OrderbyColumns* orderby_cols;
  RonSQLListBuilder<OrderbyColumns> orderby_list;
  struct ConditionalExpression* conditional_expression;
  AggregationAPICompiler::Expr* arith_expr;
  struct TableRef* table_ref;
  struct JoinClause* join_clause;
  /* An ON clause, or one term of it: the equalities of two qualified
   * columns, and the AND of everything else (JoinClause::on_expression). */
  struct {
    RonSQLListBuilder<JoinCondition> conditions;
    struct ConditionalExpression* expression;
  } on_condition;
  RonSQLListBuilder<JoinClause> join_list;
  /* Phase I.17h: optional FROM clause at top-level SELECT.  Captures
   * either a populated FROM (root_table + joins) or an empty FROM
   * (NULL / NULL).  RonSQLPreparer fills the empty case by walking
   * qualified column refs and synthesising a comma cross-join over
   * the referenced scalar CTEs. */
  struct {
    TableRef* root_table;
    JoinClause* joins;
    /* FROM (SELECT ...) [AS] alias [(name, ...)]: the body, the alias and
     * the column list of the derived table, with root_table NULL;
     * otherwise NULL. */
    struct SelectStatement* derived;
    LexCString derived_alias;
    struct DerivedColumnName* derived_columns;
  } from_clause_val;
  RonSQLListBuilder<DerivedColumnName> derived_column_list;
  struct SelectStatement* subquery_stmt;
  struct CteDefinition* cte_def;
  RonSQLListBuilder<CteDefinition> cte_list;
  RonSQLListBuilder<ArithExprList> arith_expr_list;
  /* W1: MySQL-style index hint (FORCE/USE/IGNORE INDEX) on a table ref. */
  struct {
    TableRef::HintKind kind;
    IndexHintList* list;
  } index_hint;
  RonSQLListBuilder<IndexHintList> index_name_list;
}

%token<bival> T_INT
%token<fpval> T_FLOAT
%token T_COUNT T_MAX T_MIN T_SUM T_AVG T_LEFT T_RIGHT
%token T_EXISTS T_EXPLAIN T_SELECT T_FROM T_JOIN T_ON T_GROUP T_BY T_HAVING T_ORDER T_ASC T_DESC T_AS T_WHERE T_LIMIT
%token T_SEMICOLON
%token T_OR T_XOR T_AND T_NOT T_EQUALS T_GE T_GT T_LE T_LT T_NOT_EQUALS T_IS T_NULL T_LIKE T_IN T_BITWISE_OR T_BITWISE_AND T_BITSHIFT_LEFT T_BITSHIFT_RIGHT T_PLUS T_MINUS T_MULTIPLY T_SLASH T_DIV T_MODULO T_BITWISE_XOR T_EXCLAMATION T_DOT
%token T_INTERVAL T_DATE_ADD T_DATE_SUB T_EXTRACT T_MICROSECOND T_SECOND T_MINUTE T_HOUR T_DAY T_WEEK T_MONTH T_QUARTER T_YEAR T_SECOND_MICROSECOND T_MINUTE_MICROSECOND T_MINUTE_SECOND T_HOUR_MICROSECOND T_HOUR_SECOND T_HOUR_MINUTE T_DAY_MICROSECOND T_DAY_SECOND T_DAY_MINUTE T_DAY_HOUR T_YEAR_MONTH
%token T_CASE T_WHEN T_THEN T_ELSE T_END
%token T_GREATEST T_LEAST
%token T_WITH
%token T_KW_LEFT T_KW_OUTER
%token T_FORCE T_USE T_IGNORE T_INDEX T_KEY
%token T_FRAGS_PER_WORKER
%token T_PARALLEL_SCANS
%token T_DYN_FIRST_MATCH
%token T_DATE
/* The AND of BETWEEN ... AND is a token of its own, which the lexer makes of
 * the AND that ends a BETWEEN (RonSQLPreparer::Context::lex_and_ends_between).
 * As T_AND it could end the upper bound as well as continue it with a
 * condition: a reduce/reduce conflict that precedence does not resolve. */
%token T_BETWEEN T_BETWEEN_AND
/* SUBSTRING(col, pos [, len]) and SUBSTRING(col FROM pos [FOR len]).  SUBSTR
 * is the same token (Keywords.hpp). */
%token T_SUBSTRING T_FOR

// RonSQLPreparer.cpp needs some values that are inequal to all tokens. They
// need to be declared here but aren't used in the lexer or parser.
%token I_MYSQL_TIME
%token I_IN_SUBQUERY I_SUBQUERY I_CORR_SCALAR
// RONDB-1124: the result of a scalar subquery that reads a CTE, made a CTE
// of its own (RonSQLPreparer::rewrite_cte_scalar_subqueries()).
%token I_CTE_SCALAR

/*
 * MySQL operator presedence, strongest binding first:
 * See https://dev.mysql.com/doc/refman/8.0/en/operator-precedence.html
 *   INTERVAL
 *   BINARY, COLLATE
 *   !
 *   - (unary minus), ~ (unary bit inversion)
 *   ^
 *   *, /, DIV, %, MOD
 *   -, +
 *   <<, >>
 *   &
 *   |
 *   = (comparison), <=>, >=, >, <=, <, <>, !=, IS, LIKE, REGEXP, IN, MEMBER OF
 *   BETWEEN, CASE, WHEN, THEN, ELSE
 *   NOT
 *   AND, &&
 *   XOR
 *   OR, ||
 *   = (assignment), :=
 */

 /* Presedence of implemented operators, strongest binding last */
%left T_OR
%left T_XOR
%left T_AND
/* Right associative for NOT a NOT BETWEEN b AND c, where the second NOT is
 * shifted: NOT (a NOT BETWEEN b AND c). */
%right T_NOT
/* BETWEEN binds as the comparisons do, like LIKE and IN. */
%left T_EQUALS T_GE T_GT T_LE T_LT T_NOT_EQUALS T_IS T_LIKE T_IN T_BETWEEN
%left T_BITWISE_OR
%left T_BITWISE_AND
%left T_BITSHIFT_LEFT T_BITSHIFT_RIGHT
%left T_PLUS T_MINUS
%left T_MULTIPLY T_SLASH T_DIV T_MODULO
%left T_BITWISE_XOR
/* Precedence marker for unary minus in both expression grammars. */
%precedence T_UNARY_MINUS
%precedence T_EXCLAMATION
 // %left T_INTERVAL per spec, but bison claims it's useless.


%token T_ERR

%token<str> T_IDENTIFIER T_STRING
%token T_COMMA

%type<bval> explain_opt sort_direction_opt
%type<bival> frags_per_worker_opt parallel_scans_opt dynamic_first_match_opt
%type<str> identifier
%type<str_c> identifier_c
%type<column_ref_value> column_ref
%type<groupby_cols> groupby_opt groupby_col
%type<groupby_list> groupby_cols
%type<orderby_cols> orderby_opt orderby orderby_col
%type<orderby_list> orderby_cols
%type<output> output nonaliased_output
%type<outputs_linked_list> outputlist
%type<tokenkindval> aggfun interval_type
%type<arith_expr> arith_expr
%type<arith_expr_list> arith_expr_list
%type<conditional_expression> where_opt cond_expr having_opt in_list
%type<conditional_expression> substring_spec
%type<conditional_expression> agg_ref agg_expr
%type<arith_expr> carith carith_op
%type<bival> limit_opt
%type<table_ref> table_ref table_ref_base
%type<index_hint> index_hint_opt
%type<index_name_list> index_name_list
%type<join_clause> join_clause
%type<on_condition> on_condition on_term
%type<tokenkindval> on_cmp_op
%type<conditional_expression> on_literal
%type<join_list> join_list
%type<from_clause_val> from_clause
%type<subquery_stmt> subquery inner_select_body
%type<subquery_stmt> derived_body exists_subquery exists_select_body
%type<str_c> derived_alias
%type<derived_column_list> derived_columns_opt derived_column_list
%type<cte_def> cte_def
%type<cte_list> cte_list cte_opt

%start selectstatement

%%

selectstatement:
  explain_opt frags_per_worker_opt parallel_scans_opt dynamic_first_match_opt cte_opt T_SELECT outputlist from_clause where_opt groupby_opt having_opt orderby_opt limit_opt T_SEMICOLON
  {
    context->ast_root.do_explain = $1;
    context->ast_root.frags_per_worker = $2;
    context->ast_root.parallel_scans = $3;
    context->ast_root.dynamic_first_match = $4;
    context->ast_root.cte_list = $5.head;
    context->ast_root.outputs = $7.head;
    context->ast_root.select_list_sql =
        LexString{(@7).begin, size_t((@7).end - (@7).begin)};
    context->ast_root.root_table = $8.root_table;
    if ($8.root_table != NULL) {
      context->ast_root.table = $8.root_table->name;
    }
    if ($8.joins != NULL) {
      context->ast_root.joins = $8.joins;
    }
    context->ast_root.derived_table = $8.derived;
    context->ast_root.derived_alias = $8.derived_alias;
    context->ast_root.derived_columns = $8.derived_columns;
    context->ast_root.where_expression = $9;
    context->ast_root.groupby_columns = $10;
    context->ast_root.having_expression = $11;
    context->ast_root.orderby_columns = $12;
    context->ast_root.limit = $13;
    /*
     * These asserts make sure the definition of TokenKind matches both the
     * yychar variable in RonSQLzparser.y.cpp:rsqlp_parse() and the underlying
     * type of enum rsqlp_tokentype in RonSQLzparser.y.hpp.
     *
     * These asserts needs to end up inside rsqlp_parse() in the generated
     * RonSQLParser.y.cpp in order to access the definition of yychar. Putting
     * them inside any rule definition will do that.
     */
    static_assert(std::is_same<TokenKind, std::underlying_type_t<rsqlp_token_kind_t>>::value,
                  "Problem with TokenKind or rsqlp_token_kind_t definition");
    static_assert(std::is_same<TokenKind, decltype(yychar)>::value,
                  "Problem with TokenKind or yychar definition");
  // Suppress a compiler warning about unused yynerrs. It is unused, but we
  // can't easily remove it since it's declared in generated code.
  (void)yynerrs;
  }

cte_opt:
  %empty                                { $$.head = NULL; $$.tail = NULL; }
| T_WITH cte_list                       { $$ = $2; }

/* Phase I.17h: top-level FROM clause is optional.  When omitted,
 * RonSQLPreparer walks every qualified column reference in the
 * SELECT (and aggregator expressions) and synthesises a comma
 * cross-join over the matching scalar CTEs.  Mandatory in CTE
 * bodies and subqueries, which use inner_select_body. */
from_clause:
  T_FROM table_ref join_list
  {
    $$.root_table = $2;
    $$.joins = $3.head;
    $$.derived = NULL;
    $$.derived_alias = LexCString{NULL, 0};
    $$.derived_columns = NULL;
  }
/* RONDB-1167: a derived table, as TPC-H Q22 and Q13 aggregate over one.
 * RonSQLPreparer::rewrite_derived_table() folds a body that selects columns
 * and filters rows into the statement, and makes any other body a CTE with
 * the alias as its name.  Only a CTE takes the join list; it is parsed for
 * both, so that the join that is not supported is refused with a message
 * that says so, not as a syntax error. */
| T_FROM T_LEFT derived_body T_RIGHT derived_alias derived_columns_opt join_list
  {
    $$.root_table = NULL;
    $$.joins = $7.head;
    $$.derived = $3;
    $$.derived_alias = $5;
    $$.derived_columns = $6.head;
  }
| %empty
  {
    $$.root_table = NULL;
    $$.joins = NULL;
    $$.derived = NULL;
    $$.derived_alias = LexCString{NULL, 0};
    $$.derived_columns = NULL;
  }

derived_body:
  { context->enter_derived_table(); }
  inner_select_body
  {
    AggregationAPICompiler* body_agg = context->leave_derived_table();
    $$ = $2;
    $$->agg = body_agg;
  }

/* MySQL requires the alias and takes it with or without AS. */
derived_alias:
  T_AS identifier_c                     { $$ = $2; }
| identifier_c                          { $$ = $1; }

/* The names of the outputs of the derived table, as in TPC-H Q13:
 * (SELECT c_custkey, COUNT(o_orderkey) ...) AS c_orders (c_custkey, c_count) */
derived_columns_opt:
  %empty                                { $$ = {NULL, NULL}; }
| T_LEFT derived_column_list T_RIGHT    { $$ = $2; }

derived_column_list:
  identifier_c
  {
    initptr($$.head);
    $$.head->name = $1;
    $$.head->next = NULL;
    $$.tail = $$.head;
  }
| derived_column_list T_COMMA identifier_c
  {
    DerivedColumnName* node =
        context->get_allocator()->alloc_exc<DerivedColumnName>(1);
    node->name = $3;
    node->next = NULL;
    $$ = $1;
    $$.append(node);
  }

cte_list:
  cte_def                               { $$ = {$1, $1}; }
| cte_list T_COMMA cte_def             { $$ = $1; $$.append($3); }

cte_def:
  identifier_c T_AS T_LEFT
  { context->enter_subquery(/*is_cte_body*/true); }
  inner_select_body T_RIGHT
  {
    AggregationAPICompiler* cte_agg = context->leave_subquery();
    initptr($$);
    $$->name = $1;
    $$->stmt = $5;
    $$->stmt->agg = cte_agg;
    $$->next = NULL;
  }

explain_opt:
  %empty                                { $$ = false; }
| T_EXPLAIN                             { $$ = true; }

/* Statement-level execution hint: bundle N root fragments per SPJ worker
 * for aggregate pushed queries (frags_per_worker_plan.md).  0 = unset.
 * The NDB API normalizes (power of two) and clamps the value to a divisor
 * of the first table's fragments; above the fragments of one data node a
 * worker holds fragments of several nodes (RONDB-1124).
 * Non-aggregate queries and scanCte-containing queries ignore it. */
frags_per_worker_opt:
  %empty                                { $$ = 0; }
| T_FRAGS_PER_WORKER T_EQUALS T_INT
  {
    if ($3 < 1)
    {
      context->set_err_state(
        RonSQLPreparer::ErrState::INVALID_FRAGS_PER_WORKER,
        (@$).begin,
        (@$).end - (@$).begin
      );
      YYERROR;
    }
    $$ = $3;
  }

/* Statement-level execution hint (RONDB-1124): the number of fragment
 * scans the statement may run at once, counted over all its workers.
 * Each table that is scanned, the first table or a joined one, then scans
 * that many fragments at once, divided by the workers of the query, and a
 * number below the fragments of the first table puts those into fewer
 * workers.  At most 65535, what the request carries
 * (ScanTabReq::MaxParallelScans).
 * 0 = unset: the data nodes take their own number, two per CPU of a data
 * node times the data nodes (see RonSQLPreparer::emit_child_ops()). */
parallel_scans_opt:
  %empty                                { $$ = 0; }
| T_PARALLEL_SCANS T_EQUALS T_INT
  {
    if ($3 < 1 || $3 > 65535)
    {
      context->set_err_state(
        RonSQLPreparer::ErrState::INVALID_PARALLEL_SCANS,
        (@$).begin,
        (@$).end - (@$).begin
      );
      YYERROR;
    }
    $$ = $3;
  }

/* Statement-level execution hint (RONDB-1124, dynamic_first_match_plan.md):
 * 1 asks for dynamic first match on the leaf of each NOT EXISTS of the
 * statement that is joined to the inner table (an anti-join): when the
 * inner table is not partitioned by the join key, the data nodes send each
 * batch of keys to one fragment first and to the others only the keys it
 * did not match.  0 asks for every key to every fragment at once.
 * -1 = unset: RonSQLExecParams::dynamic_first_match decides (RDRS takes it
 * from RonSQL.DynamicFirstMatch, on by default). */
dynamic_first_match_opt:
  %empty                                { $$ = -1; }
| T_DYN_FIRST_MATCH T_EQUALS T_INT
  {
    if ($3 != 0 && $3 != 1)
    {
      context->set_err_state(
        RonSQLPreparer::ErrState::INVALID_DYN_FIRST_MATCH,
        (@$).begin,
        (@$).end - (@$).begin
      );
      YYERROR;
    }
    $$ = $3;
  }

/* Left recursion bounds parser stack usage; the builder preserves source order. */
outputlist:
  output                                { $$ = {$1, $1}; }
| outputlist T_COMMA output             { $$ = $1; $$.append($3); }

output:
  nonaliased_output
  {
    if ($1->output_name.len > 64)
    {
      context->set_err_state(
        RonSQLPreparer::ErrState::TOO_LONG_UNALIASED_OUTPUT,
        (@$).begin,
        (@$).end - (@$).begin
      );
      YYERROR;
    }
    $$ = $1;
  }
| nonaliased_output T_AS identifier     { $$ = $1; $$->output_name = $3; }

nonaliased_output:
  column_ref                            {
                                          initptr($$);
                                          $$->type = Outputs::Type::COLUMN;
                                          $$->column.col_idx = $1.column_idx(context);
                                          $$->column.substr_pos = 0;
                                          $$->column.substr_len = 0;
                                          $$->column.extract_unit = 0;
                                          $$->output_name = $1.name;
                                          $$->next = NULL;
                                        }
/* SUBSTRING of a column as a SELECT output: a GROUP BY key of an aggregate
 * query.  It is a COLUMN output of the column, with the position and the
 * length of the substring. */
| substring_spec                        {
                                          context->substring_key($1);
                                          initptr($$);
                                          $$->type = Outputs::Type::COLUMN;
                                          $$->column.col_idx = $1->substring.arg->col_idx;
                                          $$->column.substr_pos = $1->substring.pos;
                                          $$->column.substr_len = $1->substring.len;
                                          $$->column.extract_unit = 0;
                                          $$->output_name = LexString{(@$).begin, size_t((@$).end - (@$).begin)};
                                          $$->next = NULL;
                                        }
/* EXTRACT(YEAR FROM column) as a SELECT output: a GROUP BY key of an
 * aggregate query (RONDB-1124).  It is a COLUMN output of the column,
 * with the unit. */
| T_EXTRACT T_LEFT interval_type T_FROM column_ref T_RIGHT
                                        {
                                          const Uint32 unit = context->extract_key($3);
                                          initptr($$);
                                          $$->type = Outputs::Type::COLUMN;
                                          $$->column.col_idx = $5.column_idx(context);
                                          $$->column.substr_pos = 0;
                                          $$->column.substr_len = 0;
                                          $$->column.extract_unit = unit;
                                          $$->output_name = LexString{(@$).begin, size_t((@$).end - (@$).begin)};
                                          $$->next = NULL;
                                        }
/* RONDB-1135: AVRO(column) prints the Avro-decoded JSON value of a binary
 * column.  The output is a plain COLUMN output; Context::avro_output
 * records it so the preparer can look up the column's schema.  The
 * function name is an identifier rather than a keyword so that `avro`
 * stays usable as an unquoted column name. */
| identifier_c T_LEFT column_ref T_RIGHT
                                        {
                                          initptr($$);
                                          $$->type = Outputs::Type::COLUMN;
                                          $$->column.col_idx = $3.column_idx(context);
                                          $$->column.substr_pos = 0;
                                          $$->column.substr_len = 0;
                                          $$->column.extract_unit = 0;
                                          $$->output_name = LexString{(@$).begin, size_t((@$).end - (@$).begin)};
                                          $$->next = NULL;
                                          if (!context->avro_output($1, @1, $$)) YYERROR;
                                        }
| aggfun T_LEFT arith_expr T_RIGHT      { init_aggfun($$, @$, $1, $3); }
| T_COUNT T_LEFT arith_expr T_RIGHT     {
                                          // This needs to be a separate rule from the "aggfun..."
                                          // rule above in order to avoid a shift/reduce conflict
                                          // with the COUNT(*) rule below.
                                          init_aggfun($$, @$, T_COUNT, $3);
                                        }
| T_COUNT T_LEFT T_MULTIPLY T_RIGHT     {
                                          // COUNT(*) is implemented as COUNT(1).
                                          init_aggfun($$, @$,
                                                      T_COUNT,
                                                      context->get_agg()->ConstantInteger(1));
                                        }
| T_AVG T_LEFT arith_expr T_RIGHT       { initptr($$);
                                          $$->type = Outputs::Type::AVG;
                                          $$->avg.arg = $3;
                                          $$->output_name = LexString{(@$).begin, size_t((@$).end - (@$).begin)};
                                          $$->next = NULL;
                                        }
| T_LEFT subquery T_RIGHT              { initptr($$);
                                          $$->type = Outputs::Type::SUBQUERY_AGG;
                                          $$->subquery_agg.stmt = $2;
                                          $$->subquery_agg.agg_index = 0;
                                          $$->output_name = LexString{(@$).begin, size_t((@$).end - (@$).begin)};
                                          $$->next = NULL;
                                        }
/* Phase I.17g: top-level GREATEST / LEAST.  Inputs must be scalar — i.e.
 * constants or scalar-CTE column refs — RonSQL doesn't run a generic
 * per-row evaluator at the SELECT level.  Implementation wraps the
 * lowered n-ary expression in an implicit MAX so the rest of the
 * pipeline sees a regular aggregate output: over a single-row
 * scalar input, MAX of one value equals the GREATEST/LEAST itself. */
/* RONDB-1124: arithmetic over aggregates and constants, such as
 * SUM(a) / SUM(b), 100.00 * SUM(a) / COUNT(*) or -MAX(a).  An output that
 * is one aggregate keeps the rules above, so that its aggregate is
 * registered where it always was; these rules need an operator, a sign
 * or parentheses around the whole output. */
| agg_expr T_PLUS agg_expr              {
                                          struct ConditionalExpression* e;
                                          init_cond(e, $1, T_PLUS, $3);
                                          init_expr_output($$, @$, e);
                                        }
| agg_expr T_MINUS agg_expr             {
                                          struct ConditionalExpression* e;
                                          init_cond(e, $1, T_MINUS, $3);
                                          init_expr_output($$, @$, e);
                                        }
| agg_expr T_MULTIPLY agg_expr          {
                                          struct ConditionalExpression* e;
                                          init_cond(e, $1, T_MULTIPLY, $3);
                                          init_expr_output($$, @$, e);
                                        }
| agg_expr T_SLASH agg_expr             {
                                          struct ConditionalExpression* e;
                                          init_cond(e, $1, T_SLASH, $3);
                                          init_expr_output($$, @$, e);
                                        }
| T_MINUS agg_expr %prec T_UNARY_MINUS  {
                                          struct ConditionalExpression* e;
                                          init_cond(e, NULL, T_MINUS, $2);
                                          init_expr_output($$, @$, e);
                                        }
| T_LEFT agg_expr T_RIGHT               { init_expr_output($$, @$, $2); }
/* RONDB-1124: arithmetic over columns, such as a * (1 - b), as an output
 * of a derived table (Context::column_expression_output() refuses it
 * elsewhere).  It starts with a column: an output that starts with a
 * constant, a sign or a parenthesis is arithmetic over aggregates. */
| carith_op                             {
                                          context->column_expression_output();
                                          initptr($$);
                                          $$->type = Outputs::Type::COLUMN_EXPRESSION;
                                          $$->column_expression.arg = $1;
                                          $$->column_expression.agg = context->get_agg();
                                          $$->output_name = LexString{(@$).begin, size_t((@$).end - (@$).begin)};
                                          $$->next = NULL;
                                        }
| T_GREATEST T_LEFT arith_expr_list T_RIGHT
                                        { init_aggfun($$, @$, T_MAX, context->lower_greatest_least_nary($3.head, /*is_greatest*/true));
                                          $$->aggregate.implicit_scalar_pair_op = true; }
| T_LEAST T_LEFT arith_expr_list T_RIGHT
                                        { init_aggfun($$, @$, T_MAX, context->lower_greatest_least_nary($3.head, /*is_greatest*/false));
                                          $$->aggregate.implicit_scalar_pair_op = true; }

/* Arithmetic that starts with a column, for an output of a derived table.
 * carith_op has an operator; a column alone is a column output. */
carith:
  column_ref                            { $$ = context->get_agg()->Load($1.column_idx(context)); }
| carith_op                             { $$ = $1; }

carith_op:
  carith T_PLUS arith_expr              { $$ = context->get_agg()->Add(context->non_case_operand($1), context->non_case_operand($3)); }
| carith T_MINUS arith_expr             { $$ = context->get_agg()->Minus(context->non_case_operand($1), context->non_case_operand($3)); }
| carith T_MULTIPLY arith_expr          { $$ = context->get_agg()->Mul(context->non_case_operand($1), context->non_case_operand($3)); }
| carith T_SLASH arith_expr             { $$ = context->get_agg()->Div(context->non_case_operand($1), context->non_case_operand($3)); }
| carith T_DIV arith_expr               { $$ = context->get_agg()->DivInt(context->non_case_operand($1), context->non_case_operand($3)); }
| carith T_MODULO arith_expr            { $$ = context->get_agg()->Rem(context->non_case_operand($1), context->non_case_operand($3)); }

/* An aggregate inside an expression output: a node as a HAVING aggregate
 * is, registered with the aggregate compiler here. */
agg_ref:
  aggfun T_LEFT arith_expr T_RIGHT      {
                                          initptr($$);
                                          $$->op = $1;
                                          switch($1) {
                                            case T_SUM: $$->having_agg.agg_index = context->get_agg()->Sum($3); break;
                                            case T_MIN: $$->having_agg.agg_index = context->get_agg()->Min($3); break;
                                            case T_MAX: $$->having_agg.agg_index = context->get_agg()->Max($3); break;
                                            default: ronsql_bug("An aggregate function in a SELECT expression"
                                                                " is not SUM, MIN or MAX.");
                                          }
                                          $$->having_agg.arg = $3;
                                        }
| T_COUNT T_LEFT arith_expr T_RIGHT     {
                                          initptr($$);
                                          $$->op = T_COUNT;
                                          $$->having_agg.agg_index = context->get_agg()->Count($3);
                                          $$->having_agg.arg = $3;
                                        }
| T_COUNT T_LEFT T_MULTIPLY T_RIGHT     {
                                          initptr($$);
                                          $$->op = T_COUNT;
                                          $$->having_agg.agg_index = context->get_agg()->Count(context->get_agg()->ConstantInteger(1));
                                          $$->having_agg.arg = NULL;
                                        }
| T_AVG T_LEFT arith_expr T_RIGHT       {
                                          initptr($$);
                                          $$->op = T_AVG;
                                          $$->having_agg.agg_index = context->get_agg()->Sum($3);
                                          $$->having_agg.agg_index2 = context->get_agg()->Count($3);
                                          $$->having_agg.arg = $3;
                                        }

agg_expr:
  agg_ref                               { $$ = $1; }
| T_INT                                 { initptr($$); $$->op = T_INT; $$->constant_integer = $1; }
| T_FLOAT                               { initptr($$); $$->op = T_FLOAT; $$->constant_float.dbl = $1.dbl; $$->constant_float.ls = $1.ls; }
| T_LEFT agg_expr T_RIGHT               { $$ = $2; }
| T_MINUS agg_expr %prec T_UNARY_MINUS  { init_cond($$, NULL, T_MINUS, $2); }
| agg_expr T_PLUS agg_expr              { init_cond($$, $1, T_PLUS, $3); }
| agg_expr T_MINUS agg_expr             { init_cond($$, $1, T_MINUS, $3); }
| agg_expr T_MULTIPLY agg_expr          { init_cond($$, $1, T_MULTIPLY, $3); }
| agg_expr T_SLASH agg_expr             { init_cond($$, $1, T_SLASH, $3); }

/* T_COUNT not included here, in order to implement COUNT(*) */
aggfun:
  T_MAX                                 { $$ = T_MAX; }
| T_MIN                                 { $$ = T_MIN; }
| T_SUM                                 { $$ = T_SUM; }

arith_expr:
  column_ref                            { $$ = context->get_agg()->Load($1.column_idx(context)); }
| T_INT                                 { $$ = context->get_agg()->ConstantInteger($1); }
/* A CASE is compiled only as the whole argument of an aggregate function, so
 * non_case_operand() rejects it as an operand of arithmetic or another CASE. */
| T_MINUS arith_expr %prec T_UNARY_MINUS
                                        { $$ = context->get_agg()->Minus(context->get_agg()->ConstantInteger(0),
                                                                         context->non_case_operand($2)); }
| T_LEFT arith_expr T_RIGHT             { $$ = $2; }
| arith_expr T_PLUS arith_expr          { $$ = context->get_agg()->Add(context->non_case_operand($1),
                                                                       context->non_case_operand($3)); }
| arith_expr T_MINUS arith_expr         { $$ = context->get_agg()->Minus(context->non_case_operand($1),
                                                                         context->non_case_operand($3)); }
| arith_expr T_MULTIPLY arith_expr      { $$ = context->get_agg()->Mul(context->non_case_operand($1),
                                                                       context->non_case_operand($3)); }
| arith_expr T_SLASH arith_expr         { $$ = context->get_agg()->Div(context->non_case_operand($1),
                                                                       context->non_case_operand($3)); }
| arith_expr T_DIV arith_expr           { $$ = context->get_agg()->DivInt(context->non_case_operand($1),
                                                                          context->non_case_operand($3)); }
| arith_expr T_MODULO arith_expr        { $$ = context->get_agg()->Rem(context->non_case_operand($1),
                                                                       context->non_case_operand($3)); }
| T_CASE T_WHEN cond_expr T_THEN arith_expr T_ELSE arith_expr T_END
                                        { $$ = context->get_agg()->CaseExpr(context->case_condition($3),
                                                                            context->non_case_operand($5),
                                                                            context->non_case_operand($7)); }
| T_GREATEST T_LEFT arith_expr_list T_RIGHT
                                        { $$ = context->lower_greatest_least_nary($3.head, /*is_greatest*/true); }
| T_LEAST T_LEFT arith_expr_list T_RIGHT
                                        { $$ = context->lower_greatest_least_nary($3.head, /*is_greatest*/false); }

arith_expr_list:
  arith_expr T_COMMA arith_expr         { $$ = context->mk_arg_list($1, $3); }
| arith_expr_list T_COMMA arith_expr   { $$ = context->append_arg_list($1, $3); }

identifier:
  T_IDENTIFIER                          { $$ = $1; }
identifier_c:
  identifier                            { $$ = $1.to_LexCString(context->get_allocator()); }

column_ref:
  identifier_c                          { $$ = {false, LexCString{NULL, 0}, $1}; }
| identifier_c T_DOT identifier_c      { $$ = {true, $1, $3}; }

/* A table reference, optionally followed by a MySQL-style index hint.
 * The hint is attached to every table ref (FROM, JOIN, CTE-body FROM)
 * but only honored on root scans; see RonSQLPreparer. */
table_ref:
  table_ref_base index_hint_opt
  {
    $$ = $1;
    $$->hint_kind = $2.kind;
    $$->hint_indexes = $2.list;
    context->note_table_ref($$);
  }

table_ref_base:
  identifier_c
  {
    $$ = context->make_table_ref(LexCString{NULL, 0}, $1, $1);
  }
| identifier_c T_DOT identifier_c
  {
    $$ = context->make_table_ref($1, $3, $3);
  }
| identifier_c T_AS identifier_c
  {
    $$ = context->make_table_ref(LexCString{NULL, 0}, $1, $3);
  }
| identifier_c T_DOT identifier_c T_AS identifier_c
  {
    $$ = context->make_table_ref($1, $3, $5);
  }

/* FORCE/USE/IGNORE INDEX (idx, ...).  INDEX and KEY are synonyms.
 * USE INDEX () (empty list) means "use no index" -> table scan. */
index_hint_opt:
  %empty
  { $$.kind = TableRef::HintKind::HINT_NONE; $$.list = NULL; }
| T_FORCE index_kw T_LEFT index_name_list T_RIGHT
  { $$.kind = TableRef::HintKind::HINT_FORCE; $$.list = $4.head; }
| T_USE index_kw T_LEFT index_name_list T_RIGHT
  { $$.kind = TableRef::HintKind::HINT_USE; $$.list = $4.head; }
| T_USE index_kw T_LEFT T_RIGHT
  { $$.kind = TableRef::HintKind::HINT_USE; $$.list = NULL; }
| T_IGNORE index_kw T_LEFT index_name_list T_RIGHT
  { $$.kind = TableRef::HintKind::HINT_IGNORE; $$.list = $4.head; }

index_kw:
  T_INDEX
| T_KEY

index_name_list:
  identifier_c
  {
    initptr($$.head);
    $$.head->index_name = $1;
    $$.head->next = NULL;
    $$.tail = $$.head;
  }
| index_name_list T_COMMA identifier_c
  {
    IndexHintList* node = context->get_allocator()->alloc_exc<IndexHintList>(1);
    node->index_name = $3;
    node->next = NULL;
    $$ = $1;
    $$.append(node);
  }

join_list:
  %empty                                { $$ = {NULL, NULL}; }
| join_list join_clause                 { $$ = $1; $$.append($2); }

join_clause:
  T_JOIN table_ref T_ON on_condition
  {
    context->check_join_conditions(*$2, $4.conditions.head);
    $$ = context->make_join_clause(JoinClause::INNER_JOIN, *$2,
                                   $4.conditions.head);
    $$->on_expression = context->on_expression($4.expression);
  }
| T_KW_LEFT T_JOIN table_ref T_ON on_condition
  {
    context->check_join_conditions(*$3, $5.conditions.head);
    $$ = context->make_join_clause(
        JoinClause::LEFT_OUTER_JOIN, *$3, $5.conditions.head);
    $$->on_expression = context->on_expression($5.expression);
  }
| T_KW_LEFT T_KW_OUTER T_JOIN table_ref T_ON on_condition
  {
    context->check_join_conditions(*$4, $6.conditions.head);
    $$ = context->make_join_clause(
        JoinClause::LEFT_OUTER_JOIN, *$4, $6.conditions.head);
    $$->on_expression = context->on_expression($6.expression);
  }
| T_COMMA table_ref
  {
    /* Phase I.17 cross-join: comma-separated FROM list, restricted
     * to scalar (no-GROUP-BY) CTE operands.  emit_child_ops uses
     * the Test 20 pattern from testCteNdbApi.cpp: lookupCte with a
     * single dummy constValue key and setParent(rootOp) to
     * establish the cross-join dependency.  The kernel ignores the
     * key for scalar CTEs (n_gb_cols == 0) and returns the
     * materialised single-row m_agg_results directly. */
    $$ = context->make_join_clause(JoinClause::INNER_JOIN, *$2, NULL);
  }

/* An ON clause is terms joined by AND.  An equality of two qualified
 * columns is a JoinCondition, as it always was, and its columns are not
 * entered in the column registry.  Every other term (RONDB-1167, for TPC-H
 * Q13) is a condition like one of a WHERE clause, ANDed into
 * JoinClause::on_expression: RonSQLPreparer::link_on_conditions() makes it
 * a join key or a filter once the tables are known.  A term that is not
 * one of the simple forms below is written in parentheses, which take any
 * condition. */
on_condition:
  on_term                               { $$ = $1; }
| on_condition T_AND on_term
  {
    $$ = $1;
    if ($3.conditions.head != NULL)
    {
      $$.conditions.append($3.conditions.head);
    }
    if ($3.expression != NULL)
    {
      if ($$.expression == NULL)
      {
        $$.expression = $3.expression;
      }
      else
      {
        struct ConditionalExpression* both;
        init_cond(both, $$.expression, T_AND, $3.expression);
        $$.expression = both;
      }
    }
  }

on_term:
  column_ref T_EQUALS column_ref
  {
    $$.conditions = {NULL, NULL};
    $$.expression = NULL;
    if ($1.qualified && $3.qualified)
    {
      /* These columns bypass column_name_to_idx; record them for
       * authorization. */
      context->note_column_ref($1.qualifier, $1.name);
      context->note_column_ref($3.qualifier, $3.name);
      struct JoinCondition* jc;
      initptr(jc);
      jc->child_table = $1.qualifier;
      jc->child_column = $1.name;
      jc->parent_table = $3.qualifier;
      jc->parent_column = $3.name;
      jc->next = NULL;
      $$.conditions = {jc, jc};
    }
    else
    {
      struct ConditionalExpression* left;
      struct ConditionalExpression* right;
      initptr(left);
      left->op = T_IDENTIFIER;
      left->col_idx = $1.column_idx(context);
      initptr(right);
      right->op = T_IDENTIFIER;
      right->col_idx = $3.column_idx(context);
      init_cond($$.expression, left, T_EQUALS, right);
    }
  }
| column_ref on_cmp_op on_literal
  {
    struct ConditionalExpression* column;
    initptr(column);
    column->op = T_IDENTIFIER;
    column->col_idx = $1.column_idx(context);
    $$.conditions = {NULL, NULL};
    init_cond($$.expression, column, $2, $3);
  }
| column_ref T_LIKE T_STRING
  {
    struct ConditionalExpression* column;
    struct ConditionalExpression* pattern;
    initptr(column);
    column->op = T_IDENTIFIER;
    column->col_idx = $1.column_idx(context);
    initptr(pattern);
    pattern->op = T_STRING;
    pattern->string = $3;
    $$.conditions = {NULL, NULL};
    init_cond($$.expression, column, T_LIKE, pattern);
  }
| column_ref T_NOT T_LIKE T_STRING
  {
    struct ConditionalExpression* column;
    struct ConditionalExpression* pattern;
    struct ConditionalExpression* like;
    initptr(column);
    column->op = T_IDENTIFIER;
    column->col_idx = $1.column_idx(context);
    initptr(pattern);
    pattern->op = T_STRING;
    pattern->string = $4;
    init_cond(like, column, T_LIKE, pattern);
    $$.conditions = {NULL, NULL};
    init_cond($$.expression, like, T_NOT, NULL);
  }
| T_LEFT cond_expr T_RIGHT
  {
    $$.conditions = {NULL, NULL};
    $$.expression = $2;
  }

on_cmp_op:
  T_EQUALS                              { $$ = T_EQUALS; }
| T_NOT_EQUALS                          { $$ = T_NOT_EQUALS; }
| T_LT                                  { $$ = T_LT; }
| T_LE                                  { $$ = T_LE; }
| T_GT                                  { $$ = T_GT; }
| T_GE                                  { $$ = T_GE; }

on_literal:
  T_STRING                              { initptr($$); $$->op = T_STRING; $$->string = $1; }
| T_DATE T_STRING                       { $$ = context->date_literal($2); }
| T_INT                                 { initptr($$); $$->op = T_INT; $$->constant_integer = $1; }
| T_FLOAT                               { initptr($$); $$->op = T_FLOAT; $$->constant_float.dbl = $1.dbl; $$->constant_float.ls = $1.ls; }
| T_MINUS T_INT
  {
    struct ConditionalExpression* number;
    initptr(number);
    number->op = T_INT;
    number->constant_integer = $2;
    init_cond($$, NULL, T_MINUS, number);
  }
| T_MINUS T_FLOAT
  {
    struct ConditionalExpression* number;
    initptr(number);
    number->op = T_FLOAT;
    number->constant_float.dbl = $2.dbl;
    number->constant_float.ls = $2.ls;
    init_cond($$, NULL, T_MINUS, number);
  }

where_opt:
  %empty                                { $$ = NULL; }
| T_WHERE cond_expr                     {
    $$ = $2;
    $$->conjunct_sql = LexString{(@2).begin, size_t((@2).end - (@2).begin)};
  }

cond_expr:
  column_ref                            { initptr($$); $$->op = T_IDENTIFIER; $$->col_idx = $1.column_idx(context); }
| T_STRING                              { initptr($$); $$->op = T_STRING; $$->string = $1; }
/* DATE 'YYYY-MM-DD', the standard date literal: the string, checked to be a
 * date. */
| T_DATE T_STRING                       { $$ = context->date_literal($2); }
| T_INT                                 { initptr($$); $$->op = T_INT; $$->constant_integer = $1; }
| T_FLOAT                               { initptr($$); $$->op = T_FLOAT; $$->constant_float.dbl = $1.dbl; $$->constant_float.ls = $1.ls; }
| T_MINUS cond_expr %prec T_UNARY_MINUS
                                        { init_cond($$, NULL, T_MINUS, $2); }
| T_LEFT cond_expr T_RIGHT              { $$ = $2; }
| cond_expr T_OR cond_expr              { init_cond($$, $1, T_OR, $3); }
| cond_expr T_XOR cond_expr             { init_cond($$, $1, T_XOR, $3); }
| cond_expr T_AND cond_expr             {
    init_cond($$, $1, T_AND, $3);
    $1->conjunct_sql = LexString{(@1).begin, size_t((@1).end - (@1).begin)};
    $3->conjunct_sql = LexString{(@3).begin, size_t((@3).end - (@3).begin)};
  }
| T_NOT cond_expr                       { init_cond($$, $2, T_NOT, NULL); }
| cond_expr T_EQUALS cond_expr          { init_cond($$, $1, T_EQUALS, $3); }
| cond_expr T_GE cond_expr              { init_cond($$, $1, T_GE, $3); }
| cond_expr T_GT cond_expr              { init_cond($$, $1, T_GT, $3); }
| cond_expr T_LE cond_expr              { init_cond($$, $1, T_LE, $3); }
| cond_expr T_LT cond_expr              { init_cond($$, $1, T_LT, $3); }
| cond_expr T_NOT_EQUALS cond_expr      { init_cond($$, $1, T_NOT_EQUALS, $3); }
| cond_expr T_LIKE cond_expr            { init_cond($$, $1, T_LIKE, $3); }
/* a NOT LIKE b is NOT (a LIKE b), UNKNOWN for a NULL operand like it. */
| cond_expr T_NOT T_LIKE cond_expr %prec T_LIKE
    {
      struct ConditionalExpression* like;
      init_cond(like, $1, T_LIKE, $4);
      init_cond($$, like, T_NOT, NULL);
    }
/* a BETWEEN b AND c is a >= b AND a <= c, and a NOT BETWEEN b AND c is
 * a < b OR a > c (Context::between), so the rest of the pipeline never
 * sees a BETWEEN. */
| cond_expr T_BETWEEN cond_expr T_BETWEEN_AND cond_expr %prec T_BETWEEN
    {
      $$ = context->between($1, $3, $5, /*negated*/false,
                            LexString{(@$).begin,
                                      size_t((@$).end - (@$).begin)});
    }
| cond_expr T_NOT T_BETWEEN cond_expr T_BETWEEN_AND cond_expr %prec T_BETWEEN
    {
      $$ = context->between($1, $4, $6, /*negated*/true,
                            LexString{(@$).begin,
                                      size_t((@$).end - (@$).begin)});
    }
| cond_expr T_IN T_LEFT in_list T_RIGHT {
    /* Expand col IN (a, b, c) to col = a OR col = b OR col = c */
    ConditionalExpression* item = $4;
    $$ = NULL;
    while (item != NULL) {
      ConditionalExpression* next = item->args.right;
      ConditionalExpression* eq;
      init_cond(eq, $1, T_EQUALS, item->args.left);
      if ($$ == NULL) {
        $$ = eq;
      } else {
        ConditionalExpression* or_node;
        init_cond(or_node, $$, T_OR, eq);
        $$ = or_node;
      }
      item = next;
    }
  }
| cond_expr T_IS T_NULL                 { initptr($$); $$->op = T_IS; $$->is.arg = $1; $$->is.null = true; }
| cond_expr T_IS T_NOT T_NULL           { initptr($$); $$->op = T_IS; $$->is.arg = $1; $$->is.null = false; }
/* D11: GREATEST / LEAST in a WHERE conditional expression.  Parsed as a
 * generic n-ary node (arg list reused from the IN-list rule); the
 * comparison wrapping it is lowered to a boolean OR/AND of per-arg
 * comparisons in RonSQLPreparer::simplify_ce (so the rest of the
 * pipeline never sees a T_GREATEST / T_LEAST node).  Distinct from the
 * arith_expr GREATEST/LEAST rules, which build aggregation-program
 * nodes for the SELECT scalar position. */
| T_GREATEST T_LEFT in_list T_RIGHT     { init_cond($$, $3, T_GREATEST, NULL); }
| T_LEAST T_LEFT in_list T_RIGHT        { init_cond($$, $3, T_LEAST, NULL); }
| cond_expr T_BITWISE_OR cond_expr      { init_cond($$, $1, T_BITWISE_OR, $3); }
| cond_expr T_BITWISE_AND cond_expr     { init_cond($$, $1, T_BITWISE_AND, $3); }
| cond_expr T_BITSHIFT_LEFT cond_expr   { init_cond($$, $1, T_BITSHIFT_LEFT, $3); }
| cond_expr T_BITSHIFT_RIGHT cond_expr  { init_cond($$, $1, T_BITSHIFT_RIGHT, $3); }
/* date + INTERVAL n unit and INTERVAL n unit + date are DATE_ADD(date,
 * INTERVAL n unit), and date - INTERVAL n unit is DATE_SUB(date, INTERVAL n
 * unit), as in MySQL. */
| cond_expr T_PLUS cond_expr            {
    if ($3->op == T_INTERVAL)
      init_cond($$, $1, T_DATE_ADD, $3);
    else if ($1->op == T_INTERVAL)
      init_cond($$, $3, T_DATE_ADD, $1);
    else
      init_cond($$, $1, T_PLUS, $3);
  }
| cond_expr T_MINUS cond_expr           {
    init_cond($$, $1, $3->op == T_INTERVAL ? T_DATE_SUB : T_MINUS, $3);
  }
| cond_expr T_MULTIPLY cond_expr        { init_cond($$, $1, T_MULTIPLY, $3); }
| cond_expr T_SLASH cond_expr           { init_cond($$, $1, T_SLASH, $3); }
| cond_expr T_DIV cond_expr             { init_cond($$, $1, T_DIV, $3); }
| cond_expr T_MODULO cond_expr          { init_cond($$, $1, T_MODULO, $3); }
| cond_expr T_BITWISE_XOR cond_expr     { init_cond($$, $1, T_BITWISE_XOR, $3); }
| T_EXCLAMATION cond_expr               { init_cond($$, $2, T_EXCLAMATION, NULL); }
| T_INTERVAL cond_expr interval_type    { initptr($$); $$->op = T_INTERVAL; $$->interval.arg = $2; $$->interval.interval_type = $3; }
| T_DATE_ADD T_LEFT cond_expr T_COMMA cond_expr T_RIGHT     { init_cond($$, $3, T_DATE_ADD, $5); }
| T_DATE_SUB T_LEFT cond_expr T_COMMA cond_expr T_RIGHT     { init_cond($$, $3, T_DATE_SUB, $5); }
| T_EXTRACT T_LEFT interval_type T_FROM cond_expr T_RIGHT   { initptr($$); $$->op = T_EXTRACT; $$->extract.interval_type = $3; $$->extract.arg = $5; }
| substring_spec                        { $$ = $1; }
| aggfun T_LEFT arith_expr T_RIGHT    {
                                          initptr($$);
                                          $$->op = $1;
                                          switch($1) {
                                            case T_SUM: $$->having_agg.agg_index = context->get_agg()->Sum($3); break;
                                            case T_MIN: $$->having_agg.agg_index = context->get_agg()->Min($3); break;
                                            case T_MAX: $$->having_agg.agg_index = context->get_agg()->Max($3); break;
                                            // X-14: aggfun gives only these three.
                                            default: ronsql_bug("An aggregate function in a condition is not"
                                                                " SUM, MIN or MAX.");
                                          }
                                          $$->having_agg.arg = $3;
                                        }
| T_COUNT T_LEFT arith_expr T_RIGHT   {
                                          initptr($$);
                                          $$->op = T_COUNT;
                                          $$->having_agg.agg_index = context->get_agg()->Count($3);
                                          $$->having_agg.arg = $3;
                                        }
| T_COUNT T_LEFT T_MULTIPLY T_RIGHT   {
                                          initptr($$);
                                          $$->op = T_COUNT;
                                          $$->having_agg.agg_index = context->get_agg()->Count(context->get_agg()->ConstantInteger(1));
                                          $$->having_agg.arg = NULL;
                                        }
| T_AVG T_LEFT arith_expr T_RIGHT     {
                                          initptr($$);
                                          $$->op = T_AVG;
                                          $$->having_agg.agg_index = context->get_agg()->Sum($3);
                                          $$->having_agg.agg_index2 = context->get_agg()->Count($3);
                                          $$->having_agg.arg = $3;
                                        }
| T_EXISTS T_LEFT exists_subquery T_RIGHT
                                        {
                                          initptr($$);
                                          $$->op = T_EXISTS;
                                          $$->subquery.stmt = $3;
                                        }
| cond_expr T_IN T_LEFT subquery T_RIGHT
                                        {
                                          initptr($$);
                                          $$->op = I_IN_SUBQUERY;
                                          $$->in_subquery.expr = $1;
                                          $$->in_subquery.stmt = $4;
                                        }
| T_LEFT subquery T_RIGHT             {
                                          initptr($$);
                                          $$->op = I_SUBQUERY;
                                          $$->subquery.stmt = $2;
                                        }

subquery:
  { context->enter_subquery(); }
  inner_select_body
  {
    AggregationAPICompiler* subq_agg = context->leave_subquery();
    $$ = $2;
    $$->agg = subq_agg;
  }

inner_select_body:
  T_SELECT outputlist T_FROM table_ref join_list where_opt
  groupby_opt having_opt orderby_opt limit_opt
  {
    $$ = context->inner_select(
        $2.head, LexString{(@2).begin, size_t((@2).end - (@2).begin)},
        $4, $5.head, $6, $7, $8, $9, $10, (@1).begin, (@10).end);
  }

/* The subquery of EXISTS.  What it selects does not matter to EXISTS, so
 * beside a SELECT list it takes `*` (TPC-H Q4, Q21 and Q22 write
 * EXISTS (SELECT * ...)) and an integer constant (SELECT 1): the statement
 * then has no outputs.  Other subqueries are compared as a value and keep
 * the SELECT list. */
exists_subquery:
  { context->enter_subquery(); }
  exists_select_body
  {
    AggregationAPICompiler* subq_agg = context->leave_subquery();
    $$ = $2;
    $$->agg = subq_agg;
  }

exists_select_body:
  inner_select_body                     { $$ = $1; }
| T_SELECT exists_select_list T_FROM table_ref join_list where_opt
  groupby_opt having_opt orderby_opt limit_opt
  {
    $$ = context->inner_select(
        NULL, LexString{(@2).begin, size_t((@2).end - (@2).begin)},
        $4, $5.head, $6, $7, $8, $9, $10, (@1).begin, (@10).end);
  }

exists_select_list:
  T_MULTIPLY                            { }
| T_INT                                 { }

interval_type:
  T_MICROSECOND                         { $$ = T_MICROSECOND; }
| T_SECOND                              { $$ = T_SECOND; }
| T_MINUTE                              { $$ = T_MINUTE; }
| T_HOUR                                { $$ = T_HOUR; }
| T_DAY                                 { $$ = T_DAY; }
| T_WEEK                                { $$ = T_WEEK; }
| T_MONTH                               { $$ = T_MONTH; }
| T_QUARTER                             { $$ = T_QUARTER; }
| T_YEAR                                { $$ = T_YEAR; }
| T_SECOND_MICROSECOND                  { $$ = T_SECOND_MICROSECOND; }
| T_MINUTE_MICROSECOND                  { $$ = T_MINUTE_MICROSECOND; }
| T_MINUTE_SECOND                       { $$ = T_MINUTE_SECOND; }
| T_HOUR_MICROSECOND                    { $$ = T_HOUR_MICROSECOND; }
| T_HOUR_SECOND                         { $$ = T_HOUR_SECOND; }
| T_HOUR_MINUTE                         { $$ = T_HOUR_MINUTE; }
| T_DAY_MICROSECOND                     { $$ = T_DAY_MICROSECOND; }
| T_DAY_SECOND                          { $$ = T_DAY_SECOND; }
| T_DAY_MINUTE                          { $$ = T_DAY_MINUTE; }
| T_DAY_HOUR                            { $$ = T_DAY_HOUR; }
| T_YEAR_MONTH                          { $$ = T_YEAR_MONTH; }

in_list:
  cond_expr                             { init_cond($$, $1, T_COMMA, NULL); }
| in_list T_COMMA cond_expr            { init_cond($$, $3, T_COMMA, $1); }

/* SUBSTRING of a column, with the position and the optional length as
 * integer constants (RonSQLPreparer::Context::substring()).  The arguments
 * are parsed as conditions so that anything else is refused with a message
 * that says what is supported, not as a syntax error.  It is an operand of
 * a condition, a SELECT output and a GROUP BY key. */
substring_spec:
  T_SUBSTRING T_LEFT cond_expr T_COMMA cond_expr T_RIGHT
                                        { $$ = context->substring($3, $5, NULL); }
| T_SUBSTRING T_LEFT cond_expr T_COMMA cond_expr T_COMMA cond_expr T_RIGHT
                                        { $$ = context->substring($3, $5, $7); }
| T_SUBSTRING T_LEFT cond_expr T_FROM cond_expr T_RIGHT
                                        { $$ = context->substring($3, $5, NULL); }
| T_SUBSTRING T_LEFT cond_expr T_FROM cond_expr T_FOR cond_expr T_RIGHT
                                        { $$ = context->substring($3, $5, $7); }

having_opt:
  %empty                                { $$ = NULL; }
| T_HAVING cond_expr                    { $$ = $2; }

groupby_opt:
  %empty                                { $$ = NULL; }
| T_GROUP T_BY groupby_cols             { $$ = $3.head; }

/* Left recursion keeps parser stack usage bounded for flat column lists. */
groupby_cols:
  groupby_col                           { $$ = {$1, $1}; }
| groupby_cols T_COMMA groupby_col      { $$ = $1; $$.append($3); }

groupby_col:
  column_ref                            {
                                          initptr($$);
                                          $$->col_idx = $1.column_idx(context);
                                          $$->substr_pos = 0;
                                          $$->substr_len = 0;
                                          $$->extract_unit = 0;
                                          $$->next = NULL;
                                        }
| substring_spec                        {
                                          context->substring_key($1);
                                          initptr($$);
                                          $$->col_idx = $1->substring.arg->col_idx;
                                          $$->substr_pos = $1->substring.pos;
                                          $$->substr_len = $1->substring.len;
                                          $$->extract_unit = 0;
                                          $$->next = NULL;
                                        }
| T_EXTRACT T_LEFT interval_type T_FROM column_ref T_RIGHT
                                        {
                                          const Uint32 unit = context->extract_key($3);
                                          initptr($$);
                                          $$->col_idx = $5.column_idx(context);
                                          $$->substr_pos = 0;
                                          $$->substr_len = 0;
                                          $$->extract_unit = unit;
                                          $$->next = NULL;
                                        }

orderby_opt:
  %empty                                { $$ = NULL; }
| orderby                               { $$ = $1; }

orderby:
  T_ORDER T_BY orderby_cols             { $$ = $3.head; }

orderby_cols:
  orderby_col                           { $$ = {$1, $1}; }
| orderby_cols T_COMMA orderby_col      { $$ = $1; $$.append($3); }

orderby_col:
  column_ref sort_direction_opt
  {
    initptr($$);
    $$->kind = OrderbyColumns::Kind::TABLE_COLUMN;
    $$->col_idx = $1.column_idx(context);
    $$->ascending = $2;
    $$->next = NULL;
  }
/* Parsed so that it is refused with a message that says what is supported
 * (the alias of the SELECT output), not as a syntax error. */
| substring_spec sort_direction_opt
  {
    context->orderby_substring($1, $2);
    $$ = NULL;
  }
| T_EXTRACT T_LEFT interval_type T_FROM column_ref T_RIGHT sort_direction_opt
  {
    context->orderby_extract();
    $$ = NULL;
  }

sort_direction_opt:
  %empty                                { $$ = true; }
| T_ASC                                 { $$ = true; }
| T_DESC                                { $$ = false; }

limit_opt:
  %empty                                { $$ = -1; }
| T_LIMIT T_INT                         { $$ = $2; }

%%

void rsqlp_error(RSQLP_LTYPE* yylloc, yyscan_t scanner, const char *s)
{
  (void)s;
  // Get the location of the last lexer match. This is not the same as the last
  // token, but lex_end should match with the end of the last token.
  char* lex_begin = rsqlp_get_text(scanner);
  int len_int = rsqlp_get_leng(scanner); /* datatype matches int yyget_leng
                                          * (yyscan_t yyscanner) in
                                          * RonDBSQLLexer.l.cpp generated by
                                          * build_lexer.sh
                                          */
  assert(len_int >= 0);
  size_t lex_len = size_t(len_int);
  char* lex_end = lex_begin + lex_len;
  // Get the location of the error as computed by bison. This is generally
  // correct, but in the case of unexpected end of input, bison claims that the
  // last token is problematic even though it's not.
  char* loc_begin = yylloc->begin;
  char* loc_end = yylloc->end;
  size_t loc_len = loc_end - loc_begin;
  // If lexer has read no tokens after the error location, then use the error
  // location provided by bison.
  if (loc_end == lex_end)
  {
    context->set_err_state(
      RonSQLPreparer::ErrState::PARSER_ERROR,
      loc_begin,
      loc_len);
    return;
  }
  // If lexer has attempted to read something after the error location, then use
  // the last lexer match as error location. This should only happen on
  // unexpected end of input.
  if (loc_end <= lex_begin)
  {
    assert(lex_len == 1);
    context->set_err_state(
      RonSQLPreparer::ErrState::PARSER_ERROR,
      lex_begin,
      lex_len);
    return;
  }
  // Those two cases should be the only possibilities.
  /*
   * X-14: bison passes the location of the last token yylex returned. For
   * most tokens the lexer ends it where its last match ends (first case). For
   * an illegal byte and for the end of input it keeps the location of the
   * token before, and for the end of input inside a quoted identifier or
   * string it ends it where that match starts: at or before the start of the
   * last match either way (second case). Should neither hold, fail the
   * statement, not RDRS: this runs inside yyparse, whose grammar actions
   * already throw (its stack is local or arena memory, YYFREE does nothing).
   */
  ronsql_bug("The parser reported an error at a location that does not"
             " match the last token read.");
}

// See comment near `#ifndef YYMAXDEPTH` in RonSQLParser.y.cpp
static_assert(((unsigned long int)(YYSTACK_ALLOC_MAXIMUM)) >=
              ((unsigned long int)(YYSTACK_BYTES(((unsigned long int)(YYMAXDEPTH))))),
              "YYMAXDEPTH too large");
