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

#include "QueryPlanner.hpp"
#include "RdrsSchemaCache.hpp"
#include <cstring>
#include <iostream>
#include <sstream>

/**
 * Helper: get the index list for a table, using the schema cache if available.
 * Returns the cached index vector (a shared_ptr that stays valid across
 * concurrent cache refreshes), or populates fallback_list via
 * dict->listIndexes() and returns nullptr (caller must use fallback_list).
 *
 * X-9: the cache returns nullptr when its listIndexes() failed; the list
 * is then made here, as load_single_table does.  A failed listIndexes()
 * raises the dictionary's error (a temporary one is retried) instead of
 * planning as if the table had no index.
 */
static RdrsSchemaCache::IndexListPtr
getIndexList(const NdbDictionary::Dictionary *dict,
             const NdbDictionary::Table *table,
             RdrsSchemaCache *cache,
             const char *database,
             NdbDictionary::Dictionary::List &fallback_list) {
  if (cache != nullptr && database != nullptr) {
    RdrsSchemaCache::IndexListPtr cached =
        cache->getIndexes(dict, table, database, table->getName());
    if (cached != nullptr) return cached;
  }
  if (dict->listIndexes(fallback_list, *table) != 0) {
    throw RonSQLDictionaryError("Failed to list indexes.",
                                dict->getNdbError());
  }
  return nullptr;  // signal: use fallback_list
}

/**
 * Find a CTE definition by table name. Returns NULL if not a CTE.
 * If found, sets out_idx to the 0-based index of the CTE in the list.
 */
static const CteDefinition*
findCte(const CteDefinition *cte_list, const char *name, Uint32 &out_idx)
{
  Uint32 idx = 0;
  for (const CteDefinition *cte = cte_list; cte != NULL; cte = cte->next, idx++)
  {
    if (strcmp(cte->name.c_str(), name) == 0)
    {
      out_idx = idx;
      return cte;
    }
  }
  out_idx = 0;
  return NULL;
}

/*
 * The two rules plan() has for the columns of a join key, which
 * linkableColumns() gives to the caller that chooses the keys of a table
 * joined with a comma.
 */
static bool
isBlobOrText(const NdbDictionary::Column *col)
{
  return col->getType() == NdbDictionary::Column::Blob ||
         col->getType() == NdbDictionary::Column::Text;
}

static bool
sameDeclaration(const NdbDictionary::Column *a,
                const NdbDictionary::Column *b)
{
  return a->getType() == b->getType() &&
         a->getPrecision() == b->getPrecision() &&
         a->getScale() == b->getScale() &&
         a->getLength() == b->getLength() &&
         a->getCharset() == b->getCharset();
}

void
QueryPlanner::plan(
    const TableRef *root_table,
    const JoinClause *joins,
    const NdbDictionary::Dictionary *dict,
    std::basic_ostream<char> &err,
    JoinPlan &out,
    RdrsSchemaCache *cache,
    const char *database,
    const CteDefinition *cte_list)
{
  out.num_ops = 0;
  out.num_agg_leaves = 0;
  out.num_linked_projs = 0;

  /*
   * Root operation: CTE_SCAN if the root name refers to a CTE visible in
   * this scope, otherwise TABLE_SCAN on the physical table. PK lookup
   * root is deferred to a later step.
   */
  const char *root_name = root_table->name.c_str();
  Uint32 root_cte_idx = 0;
  const CteDefinition *root_cte_match =
      findCte(cte_list, root_name, root_cte_idx);

  JoinOp &rootOp = out.ops[0];
  rootOp.alias = root_table->alias;
  rootOp.index = NULL;
  rootOp.parent_op_idx = 0;
  rootOp.tree_parent_op_idx = 0;
  rootOp.is_root = true;
  rootOp.match_type = JoinOp::INNER;
  rootOp.num_key_cols = 0;
  rootOp.num_low_bounds = 0;
  rootOp.num_high_bounds = 0;
  rootOp.needs_parent_linked_attrs = false;
  rootOp.first_match = false;

  if (root_cte_match != NULL)
  {
    rootOp.type = JoinOp::CTE_SCAN;
    rootOp.table = NULL;
    rootOp.cte_def = const_cast<CteDefinition*>(root_cte_match);
    rootOp.cte_def_idx = root_cte_idx;
  }
  else
  {
    const NdbDictionary::Table *root_ndb_table = dict->getTable(root_name);
    if (root_ndb_table == NULL)
    {
      err << "Table '" << root_name << "' not found." << std::endl;
      // X-9: classified by the dictionary's error (a temporary one is
      // retried).
      throw RonSQLDictionaryError("Table not found.", dict->getNdbError());
    }
    rootOp.type = JoinOp::TABLE_SCAN;
    rootOp.table = root_ndb_table;
    rootOp.cte_def = NULL;
    rootOp.cte_def_idx = 0;
  }
  out.num_ops = 1;

  /*
   * Child operations: iterate JoinClause linked list.
   */
  for (const JoinClause *jc = joins; jc != NULL; jc = jc->next)
  {
    if (out.num_ops >= MAX_SPJ_TREE_NODES)
    {
      err << "Too many joined tables (max " << MAX_SPJ_TREE_NODES << ")."
          << std::endl;
      throw RonSQLPermanentError("Too many joined tables.");
    }

    /* Look up child table — check CTEs first, then NDB dictionary */
    const char *child_table_name = jc->table.name.c_str();
    Uint32 cte_idx = 0;
    const CteDefinition *cte_match = findCte(cte_list, child_table_name,
                                             cte_idx);

    /* Phase 3 (non_aggregate_phase_3.md, W1): aliases must be unique —
     * star-shaped queries make collisions likely, and a duplicate
     * alias would silently bind ON conditions and column references to
     * the first match (potentially wrong results).  Mirrors MySQL's
     * ER_NONUNIQ_TABLE ("Not unique table/alias"). */
    for (Uint32 a = 0; a < out.num_ops; a++)
    {
      if (out.ops[a].alias == jc->table.alias)
      {
        err << "Not unique table/alias: '" << jc->table.alias.c_str()
            << "'." << std::endl;
        throw RonSQLPermanentError("Not unique table/alias.");
      }
    }

    JoinOp &childOp = out.ops[out.num_ops];
    childOp.alias = jc->table.alias;
    childOp.is_root = false;
    childOp.match_type = (jc->join_type == JoinClause::LEFT_OUTER_JOIN)
        ? JoinOp::LEFT_OUTER
        : (jc->join_type == JoinClause::ANTI_JOIN) ? JoinOp::ANTI_JOIN
                                                    : JoinOp::INNER;
    childOp.num_low_bounds = 0;
    childOp.num_high_bounds = 0;
    childOp.type = JoinOp::TABLE_SCAN;
    childOp.table = NULL;
    childOp.index = NULL;
    childOp.cte_def = NULL;
    childOp.cte_def_idx = 0;
    childOp.needs_parent_linked_attrs = false;
    childOp.first_match = (jc->join_type == JoinClause::SEMI_JOIN);

    if (cte_match != NULL)
    {
      /* CTE reference — no NDB table, use virtual schema */
      childOp.type = JoinOp::CTE_LOOKUP;
      childOp.table = NULL;
      childOp.index = NULL;
      childOp.cte_def = const_cast<CteDefinition*>(cte_match);
      childOp.cte_def_idx = cte_idx;
    }
    else
    {
      const NdbDictionary::Table *child_ndb_table =
          dict->getTable(child_table_name);
      if (child_ndb_table == NULL)
      {
        err << "Table '" << child_table_name << "' not found." << std::endl;
        // X-9: classified by the dictionary's error.
        throw RonSQLDictionaryError("Table not found.", dict->getNdbError());
      }
      childOp.table = child_ndb_table;
    }

    /* RONSQL-18: the comma production is the only join without ON
     * conditions, and only a CTE without GROUP BY (a scalar or
     * single-row CTE, at most one row) can be joined that way.  A
     * stored table got no join keys and was planned as an unbounded
     * child scan, which the NDB API refuses, or, after a CTE subtree,
     * runs with no link to its parent; a grouped CTE got a misleading
     * partial-key error.  The line for the error stream goes with the
     * exception: the caller may give the table the join keys the WHERE
     * clause has for it and plan again (RonSQLPreparer::plan_joins). */
    if (jc->conditions == NULL &&
        (cte_match == NULL || cte_match->stmt->groupby_columns != NULL))
    {
      throw RonSQLCommaJoinError(
          std::string(cte_match != NULL ? "CTE '" : "Table '") +
          child_table_name +
          "' is joined with a comma, without ON conditions. Only a CTE"
          " without GROUP BY, which has at most one row, can be joined"
          " that way.",
          "Comma cross joins are supported only for CTEs without GROUP BY. "
          "Join tables and grouped CTEs with JOIN ... ON.");
    }

    Uint32 num_keys = 0;
    Uint32 parent_idx = 0;
    bool found_parent = false;
    bool multi_parent = false;
    for (const JoinCondition *cond = jc->conditions;
         cond != NULL;
         cond = cond->next)
    {
      if (num_keys >= MAX_JOIN_KEY_COLS)
      {
        err << "Too many join key columns (max " << MAX_JOIN_KEY_COLS
            << ")." << std::endl;
        throw RonSQLPermanentError("Too many join key columns.");
      }

      /* Per-key parent sources (non_aggregate_phase_6.md, gc-P2 lift):
       * resolve EVERY condition's parent alias among the already-built
       * ops — the ON conditions of one JOIN may reference different
       * ancestor aliases. */
      const char *parent_alias = cond->parent_table.c_str();
      Uint32 this_parent = 0;
      bool this_found = false;
      for (Uint32 p = 0; p < out.num_ops; p++)
      {
        if (strcmp(out.ops[p].alias.c_str(), parent_alias) == 0)
        {
          this_parent = p;
          this_found = true;
          break;
        }
      }
      if (!this_found)
      {
        err << "Join condition references unknown table '" << parent_alias
            << "'. Tables must be joined in order, each referencing a "
            << "previously defined table." << std::endl;
        throw RonSQLPermanentError("Join references unknown table.");
      }
      if (!found_parent)
      {
        parent_idx = this_parent;
        found_parent = true;
      }
      else if (this_parent != parent_idx)
      {
        multi_parent = true;
      }

      childOp.child_key_col_names[num_keys] = cond->child_column.c_str();
      childOp.parent_key_col_names[num_keys] = cond->parent_column.c_str();
      childOp.key_parent_op_idx[num_keys] = this_parent;
      num_keys++;
    }

    if (multi_parent)
    {
      /* Effective parent = the deepest key-source op; every other key
       * source must lie on its ancestor chain.  This mirrors exactly
       * how NdbQueryBuilder's linkWithParent resolves the operation's
       * parent (any-ancestor accepted, grandparents replaced by deeper
       * sources; unrelated branches fail with QRY_MULTIPLE_PARENTS) —
       * the planner check fires first with a clear message.  Ancestry
       * walks parent_op_idx: at this point tree_parent_op_idx ==
       * parent_op_idx for every built op (the sibling-CTE re-chain
       * below only deepens chains, never breaks ancestry). */
      Uint32 deepest = childOp.key_parent_op_idx[0];
      Uint32 deepest_depth = 0;
      for (Uint32 a = deepest; a != 0; a = out.ops[a].parent_op_idx)
        deepest_depth++;
      for (Uint32 k = 1; k < num_keys; k++)
      {
        Uint32 p = childOp.key_parent_op_idx[k];
        Uint32 d = 0;
        for (Uint32 a = p; a != 0; a = out.ops[a].parent_op_idx)
          d++;
        if (d > deepest_depth)
        {
          deepest = p;
          deepest_depth = d;
        }
      }
      for (Uint32 k = 0; k < num_keys; k++)
      {
        Uint32 want = childOp.key_parent_op_idx[k];
        bool on_chain = false;
        Uint32 a = deepest;
        while (true)
        {
          if (a == want)
          {
            on_chain = true;
            break;
          }
          if (a == 0)
            break;
          a = out.ops[a].parent_op_idx;
        }
        if (!on_chain)
        {
          err << "ON conditions reference tables from unrelated join "
              << "branches. Multi-table ON conditions are supported only "
              << "when the referenced tables lie on a single ancestor "
              << "chain." << std::endl;
          throw RonSQLPermanentError(RonSQLErrorClass::UNSUPPORTED,
              "ON parents not on one ancestor chain.");
        }
      }
      parent_idx = deepest;
    }

    childOp.parent_op_idx = parent_idx;
    childOp.tree_parent_op_idx = parent_idx;
    childOp.num_key_cols = num_keys;

    /* CTE_LOOKUP type and index are already set — skip index determination */
    if (childOp.type == JoinOp::CTE_LOOKUP)
    {
      /* CTE lookups use hash table, no NDB index needed */
    }
    else if (isPrimaryKey(childOp.table, childOp.child_key_col_names, num_keys))
    {
      childOp.type = JoinOp::PK_LOOKUP;
      childOp.index = NULL;
    }
    else
    {
      const NdbDictionary::Index *unique_idx =
          findUniqueIndex(dict, childOp.table,
                          childOp.child_key_col_names, num_keys,
                          cache, database);
      if (unique_idx != NULL)
      {
        childOp.type = JoinOp::UNIQUE_LOOKUP;
        childOp.index = unique_idx;
      }
      else
      {
        const NdbDictionary::Index *ordered_idx =
            findOrderedIndex(dict, childOp.table,
                             childOp.child_key_col_names, num_keys,
                             cache, database);
        if (ordered_idx != NULL)
        {
          childOp.type = JoinOp::INDEX_SCAN;
          childOp.index = ordered_idx;
        }
        else
        {
          err << "Cannot push join: no suitable index on join columns"
              << " for table '" << child_table_name
              << "'. Create a primary key, unique index, or ordered "
              << "index on the join columns." << std::endl;
          throw RonSQLPermanentError(RonSQLErrorClass::UNSUPPORTED,
              "No suitable index for join columns.");
        }
      }
    }

    /* Normalize key order to the physical index / PK column order.
     * isPrimaryKey / findUniqueIndex / findOrderedIndex accept a
     * PERMUTED key set, but emit binds key operands positionally
     * (NdbQueryIndexBound and the readTuple key arrays map to index /
     * PK columns in declaration order), so a permuted ON-condition
     * order would bind keys to the wrong columns.  Reorder the per-key
     * arrays into physical order and require an exact bijection —
     * which also catches a duplicate child column in the ON list, a
     * shape the set-membership matchers above accept.  CTE_LOOKUP keys
     * are normalized at the AST level (normalize_cte_join_key_order).
     */
    if (num_keys > 0 &&
        (childOp.type == JoinOp::PK_LOOKUP ||
         childOp.type == JoinOp::UNIQUE_LOOKUP ||
         childOp.type == JoinOp::INDEX_SCAN))
    {
      for (Uint32 pos = 0; pos < num_keys; pos++)
      {
        const char *want =
            (childOp.type == JoinOp::PK_LOOKUP)
                ? childOp.table->getPrimaryKey((int)pos)
                : childOp.index->getColumn(pos)->getName();
        bool found = false;
        for (Uint32 k = pos; want != NULL && k < num_keys; k++)
        {
          if (strcmp(childOp.child_key_col_names[k], want) == 0)
          {
            if (k != pos)
            {
              const char *tc = childOp.child_key_col_names[pos];
              childOp.child_key_col_names[pos] =
                  childOp.child_key_col_names[k];
              childOp.child_key_col_names[k] = tc;
              const char *tp = childOp.parent_key_col_names[pos];
              childOp.parent_key_col_names[pos] =
                  childOp.parent_key_col_names[k];
              childOp.parent_key_col_names[k] = tp;
              Uint32 ti = childOp.key_parent_op_idx[pos];
              childOp.key_parent_op_idx[pos] =
                  childOp.key_parent_op_idx[k];
              childOp.key_parent_op_idx[k] = ti;
            }
            found = true;
            break;
          }
        }
        if (!found)
        {
          err << "Join key columns do not match the chosen index key "
              << "prefix for table '" << child_table_name << "'."
              << std::endl;
          throw RonSQLPermanentError("Join key order mismatch.");
        }
      }
    }

    /* Phase 2 (non_aggregate_phase_2.md, W2): pre-check the NDB API's
     * linked-operand rule for real-table links — the child key column
     * and the parent column must be identically declared (type,
     * precision, scale, length, charset; no implicit conversion), and
     * BLOB/TEXT can never be linked.  Failing here gives a clean
     * permanent error instead of a runtime NDB error from
     * NdbQueryBuilder's linkedValue/bindOperand.  CTE operands are
     * skipped: their virtual tables do not exist yet, and
     * RonSQLPreparer::check_cte_join_key_types applies the same rule to
     * them at emit time (F29).
     * Per-key parent sources: each key checks against its own
     * key-source op's table.
     */
    if (childOp.table != NULL)
    {
      for (Uint32 k = 0; k < num_keys; k++)
      {
        const JoinOp &key_parent = out.ops[childOp.key_parent_op_idx[k]];
        if (key_parent.table == NULL)
          continue;  /* CTE key source: check_cte_join_key_types */
        const NdbDictionary::Column *child_col =
            childOp.table->getColumn(childOp.child_key_col_names[k]);
        const NdbDictionary::Column *parent_col =
            key_parent.table->getColumn(
                childOp.parent_key_col_names[k]);
        if (child_col == NULL || parent_col == NULL)
        {
          err << "Join condition references unknown column '"
              << (child_col == NULL ? childOp.child_key_col_names[k]
                                    : childOp.parent_key_col_names[k])
              << "'." << std::endl;
          throw RonSQLPermanentError("Unknown join column.");
        }
        if (isBlobOrText(child_col) || isBlobOrText(parent_col))
        {
          err << "BLOB/TEXT columns cannot be used as join columns."
              << std::endl;
          throw RonSQLPermanentError(RonSQLErrorClass::UNSUPPORTED,
                                     "BLOB/TEXT join column.");
        }
        if (!sameDeclaration(child_col, parent_col))
        {
          err << "Join columns '" << childOp.parent_key_col_names[k]
              << "' and '" << childOp.child_key_col_names[k]
              << "' must have identical type, precision, scale, length"
              << " and character set: NDB pushed joins do not convert"
              << " linked values." << std::endl;
          throw RonSQLPermanentError("Join column type mismatch.");
        }
      }
    }

    out.num_ops++;
  }

  /* Chain sibling CTE_LOOKUPs in declaration order. The SPJ tree requires
   * linked-projection sources to be ancestors of the op that consumes them;
   * two CTE_LOOKUPs sharing a common non-CTE parent are siblings and
   * cannot reference each other. Re-parenting the later CTE_LOOKUP under
   * the earlier one (as its tree parent, leaving parent_op_idx / key
   * source unchanged) forms a chain: the common ancestor remains reachable
   * via linkedValue, and the deepest CTE_LOOKUP sees all earlier CTE
   * outputs as ancestor-linked projections. Materialization still runs in
   * parallel (defineCte depMask unaffected). */
  for (Uint32 i = 1; i < out.num_ops; i++)
  {
    if (out.ops[i].type != JoinOp::CTE_LOOKUP) continue;
    Uint32 latest_cte_idx = out.num_ops; /* sentinel */
    for (Uint32 j = i; j-- > 1; )
    {
      if (out.ops[j].type == JoinOp::CTE_LOOKUP &&
          out.ops[j].parent_op_idx == out.ops[i].parent_op_idx)
      {
        latest_cte_idx = j;
        break;
      }
    }
    if (latest_cte_idx < out.num_ops)
    {
      out.ops[i].tree_parent_op_idx = latest_cte_idx;
    }
  }

  /* Phase 2 (non_aggregate_phase_2.md, W2): NDB API internal-node
   * budget — a unique-index lookup expands to 2 internal tree nodes
   * (index table + base table), which the num_ops bound above counts
   * as 1.  CTE subtree nodes are accounted by the API's own
   * prepare-time cap (the planner cannot know body sizes). */
  {
    Uint32 internal_nodes = out.num_ops;
    for (Uint32 i = 0; i < out.num_ops; i++)
    {
      if (out.ops[i].type == JoinOp::UNIQUE_LOOKUP)
        internal_nodes++;
    }
    if (internal_nodes > MAX_SPJ_TREE_NODES)
    {
      err << "Pushed join too large: " << internal_nodes
          << " internal operations exceed the NDB limit of "
          << MAX_SPJ_TREE_NODES
          << " (a unique-index lookup counts as 2)." << std::endl;
      throw RonSQLPermanentError("Pushed join too large.");
    }
  }

  /* Leaf = last operation */
  out.agg_leaf_idx = out.num_ops - 1;
}

static bool
isChainableLookup(const JoinOp &op)
{
  return op.type == JoinOp::PK_LOOKUP || op.type == JoinOp::UNIQUE_LOOKUP;
}

/* An index scan that chainForAggregation may hang below the chain's end
 * (star_schema_chain_plan.md Phase 2(a)): an INNER or LEFT scan.  An ANTI
 * scan stays below its key source.
 *
 * The shapes this makes rely on three fixes of RONDB-1124 in DBSPJ, for
 * which there is no version gate:
 *  - a LEFT scan in the middle of the chain: the aggregation read NULL
 *    for the columns of a matched lookup above a table without a row
 *    (Dbspj::appendFromParent), and a LEFT scan of several batches got
 *    NULL-extended rows too many (Dbspj::cleanupBatch);
 *  - a scan moved in a statement that joins a CTE: an aggregating main
 *    query with a CTE got the parallel execution plan, in which an INNER
 *    CTE lookup beside the chain removes no row (Dbspj::buildExecPlan).
 * All three faults are there without this move too. */
static bool
isChainableScan(const JoinOp &op)
{
  return op.type == JoinOp::INDEX_SCAN &&
         (op.match_type == JoinOp::INNER ||
          op.match_type == JoinOp::LEFT_OUTER);
}

/* An index scan below which chainForAggregation may hang a lookup or a
 * scan (star_schema_chain_plan.md Phase 2(b) and 2(c)): an INNER scan
 * that is not the semi-join of an EXISTS, which ends each range at its
 * first row. */
static bool
isInnerScanAncestor(const JoinOp &op)
{
  return op.type == JoinOp::INDEX_SCAN && op.match_type == JoinOp::INNER &&
         !op.first_match;
}

/* An op that may move below such a scan, the kinds that
 * testJoinAggScanBelowLookup runs there: an INNER or LEFT lookup (E1-E3,
 * Phase 2(b)) and an INNER or LEFT index scan that is not a semi-join
 * (F1-F3, Phase 2(c)).  An ANTI lookup stays, and so does a semi-join,
 * whose first-match leaf below a scan that is not the root no test
 * runs. */
static bool
mayMoveBelowScan(const JoinOp &op)
{
  const bool innerOrLeft = op.match_type == JoinOp::INNER ||
                           op.match_type == JoinOp::LEFT_OUTER;
  if (isChainableLookup(op))
    return innerOrLeft;
  return isChainableScan(op) && innerOrLeft && !op.first_match;
}

/* A CTE lookup that chainForAggregation may hang below the chain's end
 * (star_schema_chain_plan.md Phase 3, second half): an INNER or LEFT one
 * with a key, as testCteNdbApiOuterJoin 18-22 run it below a lookup,
 * batched (Tests 18-20, 22) or one per row (Test 21, a CTE with a
 * constant owner).  Not an ANTI or semi-join one, not the keyless lookup
 * of a scalar or single-row CTE (num_key_cols 0, a cross join), and not
 * in a plan whose root is a CTE scan: below a CTE scan the CTE lookups go
 * one per row, and no test runs one there below a lookup. */
static bool
isChainableCteLookup(const JoinPlan &plan, const JoinOp &op)
{
  return op.type == JoinOp::CTE_LOOKUP && op.num_key_cols > 0 &&
         !op.first_match &&
         (op.match_type == JoinOp::INNER ||
          op.match_type == JoinOp::LEFT_OUTER) &&
         plan.ops[0].type != JoinOp::CTE_SCAN;
}

/* A CTE lookup idx below which chainForAggregation may hang the op
 * op_idx (star_schema_chain_plan.md Phase 3): an INNER one.  It finds at
 * most one row for a parent row, its CTE's group, as a PK lookup does.
 *
 * keep_cte_siblings is the walk without moving CTE lookups (see
 * chainForAggregation).  There, not a CTE lookup that plan() chained a
 * CTE lookup written after op_idx to: that CTE lookup does not move, so
 * op_idx hung below idx would be its sibling, off the path to the last
 * op, a tree no test runs.  op_idx then stays below its key source, as
 * before Phase 3.  In the walk that moves CTE lookups, the later CTE
 * lookup can follow op_idx; the comparison of the two walks catches the
 * case where it does not. */
static bool
isInnerCteLookupAncestor(const JoinPlan &plan, Uint32 idx, Uint32 op_idx,
                         bool keep_cte_siblings)
{
  const JoinOp &op = plan.ops[idx];
  if (op.type != JoinOp::CTE_LOOKUP || op.match_type != JoinOp::INNER)
    return false;
  if (!keep_cte_siblings)
    return true;
  for (Uint32 j = op_idx + 1; j < plan.num_ops; j++)
  {
    if (plan.ops[j].type == JoinOp::CTE_LOOKUP &&
        plan.ops[j].tree_parent_op_idx == idx)
      return false;
  }
  return true;
}

/* An op that may move below such a CTE lookup, the kinds that
 * testCteNdbApiOuterJoin runs there: an INNER or LEFT PK or unique-key
 * lookup (Tests 14-17, with a LEFT lookup between the CTE lookup and a
 * LEFT one in Test 16), and an INNER or LEFT CTE lookup (Test 19, and
 * the CTE lookups plan() chains).  A scan and an ANTI lookup stay, which
 * no test runs below a CTE lookup. */
static bool
mayMoveBelowCteLookup(const JoinOp &op)
{
  return (isChainableLookup(op) || op.type == JoinOp::CTE_LOOKUP) &&
         (op.match_type == JoinOp::INNER ||
          op.match_type == JoinOp::LEFT_OUTER);
}

/* True if anc is op_idx or one of its tree ancestors. */
static bool
isTreeAncestorOrSelf(const JoinPlan &plan, Uint32 anc, Uint32 op_idx)
{
  Uint32 cur = op_idx;
  for (Uint32 guard = 0; guard <= plan.num_ops; guard++)
  {
    if (cur == anc)
      return true;
    if (plan.ops[cur].is_root)
      return false;
    cur = plan.ops[cur].tree_parent_op_idx;
  }
  return false;
}

/*
 * star_schema_chain_plan.md Phase 1a, 2(a), 2(b), 2(c) and 3; for the
 * main query (RonSQLPreparer::load_join) and, Phase 4, for the body of an
 * aggregating CTE whose root is a real table (build_cte_scopes).  A pushed
 * join aggregation has one aggregating table, the last op, and it reads the
 * columns of other tables only through its tree ancestors.  In a star
 * every dimension takes its key from the fact table, so the dimensions are
 * siblings and the aggregation cannot read them (TPC-H Q9).  Walk the ops
 * in declaration order and hang each lookup and each index scan below the
 * end of the chain built so far, instead of below its key source.
 *
 * The keys keep their sources (parent_op_idx, key_parent_op_idx[]); they
 * are ancestors of the chain's end, so they stay ancestors of the op.  The
 * join result does not change when an op is evaluated below ops it does
 * not depend on, as long as those ops are INNER: one without a match
 * removes the row both ways.  A LEFT OUTER or ANTI op must not get new
 * descendants, since an op below it does not run when it is NULL-extended.
 *
 * What moves, and below what:
 *  - a PK or unique-key lookup (Phase 1a) and an INNER or LEFT index scan
 *    (Phase 2(a)) move below INNER PK and unique-key lookups.  These return
 *    at most one row per parent row, so the op runs no more often than
 *    before (Phase 2(a): `part, partsupp, supplier, nation, lineitem`,
 *    where lineitem is keyed from partsupp and the aggregation reads
 *    nation);
 *  - an INNER or LEFT lookup also moves below an INNER index scan that is
 *    not a semi-join (Phase 2(b): `customer, orders, nation`, where nation
 *    is keyed from customer and the aggregation reads orders).  It then
 *    runs once for each row of the scan, with the same key for all the
 *    rows of one parent row, where beside the scan it ran once for the
 *    parent row, and an INNER one that finds no row no longer saves the
 *    scan.  Every such lookup moves, also one that only removes rows
 *    (decision (a) of the plan, 2026-12-10); one beside the scan would
 *    leave the aggregation unable to read it, and a scan beside the last
 *    table is refused (G1);
 *  - an INNER or LEFT index scan that is not a semi-join also moves below
 *    such a scan (Phase 2(c): `customer, orders, sa_evt`, where sa_evt is
 *    keyed from customer).  It then scans its range once for each row of
 *    the upper scan, the product SQL asks for; beside it, it would be
 *    refused by G1;
 *  - an INNER or LEFT PK or unique-key lookup also moves below an INNER
 *    CTE lookup (Phase 3: `customer, cust, nation`, where nation is keyed
 *    from customer and the aggregation reads the CTE cust).  The CTE
 *    lookup finds at most one row for a parent row, so the lookup runs
 *    no more often than before.  In the walk without moving CTE lookups
 *    (below), not below a CTE lookup that plan() chained a CTE lookup
 *    written after the lookup to;
 *  - an INNER or LEFT CTE lookup with a key also moves below INNER PK
 *    and unique-key lookups and INNER CTE lookups (Phase 3, second half:
 *    `customer, nation, cust`, where cust is keyed from customer and the
 *    aggregation on cust reads nation; and `customer, cte1, nation,
 *    cte2`, where nation moves below cte1 and cte2, which plan() chained
 *    to cte1, below nation).  Not below a scan, and not in a plan whose
 *    root is a CTE scan.
 * Everything else stays where plan() put it.
 *
 * A moved CTE lookup can keep a later op off the chain: in `customer,
 * nation, cte, orders`, orders, an index scan keyed from customer, moves
 * below nation, but not below the CTE lookup, so with the CTE lookup
 * below nation it stays beside the chain, and the aggregation on it can
 * no longer read nation (sa-17 and sa-38 of body_star_agg.inc).  So the
 * walk runs twice, with CTE lookups that move and without (the rule
 * before the second half), and keeps the first tree only when every op
 * on the second one's chain is on its chain too.  Then every op has the
 * ancestors it has in the second tree, and more: an op that moves keeps
 * its tree parent as an ancestor.
 */
static Uint32
chainWalk(JoinPlan &plan, bool cte_lookups_move)
{
  Uint32 tail = 0;
  for (Uint32 i = 1; i < plan.num_ops; i++)
  {
    JoinOp &op = plan.ops[i];
    if (op.tree_parent_op_idx == tail)
    {
      tail = i;
      continue;
    }
    const bool cte_mover = cte_lookups_move && isChainableCteLookup(plan, op);
    if ((!isChainableLookup(op) && !isChainableScan(op) && !cte_mover) ||
        op.num_key_cols == 0)
      continue;
    /* Every key source must be the chain's end or above it. */
    bool keys_on_chain = true;
    for (Uint32 k = 0; k < op.num_key_cols && keys_on_chain; k++)
    {
      keys_on_chain =
          isTreeAncestorOrSelf(plan, op.key_parent_op_idx[k], tail);
    }
    if (!keys_on_chain)
      continue;
    /* The op keeps its tree parent as an ancestor.  That is its deepest
     * key source, which keys_on_chain put above tail, except for a CTE
     * lookup that plan() chained to the CTE lookup before it. */
    if (!isTreeAncestorOrSelf(plan, op.tree_parent_op_idx, tail))
      continue;
    /* The new ancestors: the chain from its end up to, but not including,
     * the tree parent.  The root check is a guard. */
    const bool below_scan_allowed = mayMoveBelowScan(op);
    const bool below_cte_allowed = mayMoveBelowCteLookup(op);
    bool transparent = true;
    for (Uint32 a = tail; a != op.tree_parent_op_idx;
         a = plan.ops[a].tree_parent_op_idx)
    {
      const JoinOp &anc = plan.ops[a];
      const bool lookup_anc =
          anc.match_type == JoinOp::INNER && isChainableLookup(anc);
      const bool scan_anc = below_scan_allowed && isInnerScanAncestor(anc);
      const bool cte_anc =
          below_cte_allowed &&
          isInnerCteLookupAncestor(plan, a, i, !cte_lookups_move);
      if (anc.is_root || (!lookup_anc && !scan_anc && !cte_anc))
      {
        transparent = false;
        break;
      }
    }
    if (!transparent)
      continue;
    op.tree_parent_op_idx = tail;
    tail = i;
  }
  return tail;
}

/* The ops on the chain that ends at tail, a bit for each. */
static Uint32
chainMask(const JoinPlan &plan, Uint32 tail)
{
  static_assert(MAX_SPJ_TREE_NODES <= 32, "one bit for each op");
  Uint32 mask = 0;
  Uint32 cur = tail;
  for (Uint32 guard = 0; guard <= plan.num_ops; guard++)
  {
    mask |= Uint32(1) << cur;
    if (plan.ops[cur].is_root)
      break;
    cur = plan.ops[cur].tree_parent_op_idx;
  }
  return mask;
}

void
QueryPlanner::chainForAggregation(JoinPlan &plan)
{
  Uint32 planned[MAX_SPJ_TREE_NODES];
  Uint32 moved[MAX_SPJ_TREE_NODES];
  for (Uint32 i = 0; i < plan.num_ops; i++)
    planned[i] = plan.ops[i].tree_parent_op_idx;

  const Uint32 moved_chain = chainMask(plan, chainWalk(plan, true));
  for (Uint32 i = 0; i < plan.num_ops; i++)
  {
    moved[i] = plan.ops[i].tree_parent_op_idx;
    plan.ops[i].tree_parent_op_idx = planned[i];
  }
  const Uint32 kept_chain = chainMask(plan, chainWalk(plan, false));
  if ((moved_chain & kept_chain) != kept_chain)
    return;
  for (Uint32 i = 0; i < plan.num_ops; i++)
    plan.ops[i].tree_parent_op_idx = moved[i];
}

bool
QueryPlanner::isPrimaryKey(const NdbDictionary::Table *table,
                           const char *col_names[], Uint32 num_cols)
{
  int nkeys = table->getNoOfPrimaryKeys();
  if ((Uint32)nkeys != num_cols) return false;
  for (Uint32 k = 0; k < num_cols; k++)
  {
    bool found = false;
    for (int p = 0; p < nkeys; p++)
    {
      const char *pk_name = table->getPrimaryKey(p);
      if (pk_name != NULL && strcmp(pk_name, col_names[k]) == 0)
      {
        found = true;
        break;
      }
    }
    if (!found) return false;
  }
  return true;
}

const NdbDictionary::Index *
QueryPlanner::findUniqueIndex(const NdbDictionary::Dictionary *dict,
                              const NdbDictionary::Table *table,
                              const char *col_names[], Uint32 num_cols,
                              RdrsSchemaCache *cache,
                              const char *database)
{
  NdbDictionary::Dictionary::List fallback_list;
  const auto cached = getIndexList(dict, table, cache, database, fallback_list);

  if (cached != nullptr) {
    // Use cached index names
    for (const auto& ci : *cached) {
      if (ci.type != NdbDictionary::Object::UniqueHashIndex) continue;
      if (ci.state != NdbDictionary::Object::StateOnline) continue;
      const NdbDictionary::Index *idx = dict->getIndex(ci.name.c_str(), *table);
      if (idx == NULL) continue;
      if ((Uint32)idx->getNoOfColumns() != num_cols) continue;
      bool all_match = true;
      for (Uint32 c = 0; c < num_cols; c++) {
        bool found = false;
        for (Uint32 j = 0; j < (Uint32)idx->getNoOfColumns(); j++) {
          const NdbDictionary::Column *idx_col = idx->getColumn(j);
          if (idx_col != NULL && strcmp(idx_col->getName(), col_names[c]) == 0) {
            found = true;
            break;
          }
        }
        if (!found) { all_match = false; break; }
      }
      if (all_match) return idx;
    }
    return NULL;
  }

  // Fallback: use dict->listIndexes() result
  for (Uint32 i = 0; i < fallback_list.count; i++)
  {
    NdbDictionary::Dictionary::List::Element &elem = fallback_list.elements[i];
    if (elem.type != NdbDictionary::Object::UniqueHashIndex) continue;
    if (elem.state != NdbDictionary::Object::StateOnline) continue;

    const NdbDictionary::Index *idx = dict->getIndex(elem.name, *table);
    if (idx == NULL) continue;
    if ((Uint32)idx->getNoOfColumns() != num_cols) continue;

    bool all_match = true;
    for (Uint32 c = 0; c < num_cols; c++)
    {
      bool found = false;
      for (Uint32 j = 0; j < (Uint32)idx->getNoOfColumns(); j++)
      {
        const NdbDictionary::Column *idx_col = idx->getColumn(j);
        if (idx_col != NULL &&
            strcmp(idx_col->getName(), col_names[c]) == 0)
        {
          found = true;
          break;
        }
      }
      if (!found) { all_match = false; break; }
    }
    if (all_match) return idx;
  }
  return NULL;
}

const NdbDictionary::Index *
QueryPlanner::findOrderedIndex(const NdbDictionary::Dictionary *dict,
                               const NdbDictionary::Table *table,
                               const char *col_names[], Uint32 num_cols,
                               RdrsSchemaCache *cache,
                               const char *database)
{
  NdbDictionary::Dictionary::List fallback_list;
  const auto cached = getIndexList(dict, table, cache, database, fallback_list);

  // Lambda to check one index by name
  auto checkIndex = [&](const char* idx_name) -> const NdbDictionary::Index* {
    const NdbDictionary::Index *idx = dict->getIndex(idx_name, *table);
    if (idx == NULL) return NULL;
    if ((Uint32)idx->getNoOfColumns() < num_cols) return NULL;
    for (Uint32 c = 0; c < num_cols; c++) {
      bool found = false;
      for (Uint32 j = 0; j < num_cols && j < (Uint32)idx->getNoOfColumns(); j++) {
        const NdbDictionary::Column *idx_col = idx->getColumn(j);
        if (idx_col != NULL && strcmp(idx_col->getName(), col_names[c]) == 0) {
          found = true;
          break;
        }
      }
      if (!found) return NULL;
    }
    return idx;
  };

  if (cached != nullptr) {
    for (const auto& ci : *cached) {
      if (ci.type != NdbDictionary::Object::OrderedIndex) continue;
      if (ci.state != NdbDictionary::Object::StateOnline) continue;
      const NdbDictionary::Index *idx = checkIndex(ci.name.c_str());
      if (idx != NULL) return idx;
    }
    return NULL;
  }

  // Fallback
  for (Uint32 i = 0; i < fallback_list.count; i++) {
    NdbDictionary::Dictionary::List::Element &elem = fallback_list.elements[i];
    if (elem.type != NdbDictionary::Object::OrderedIndex) continue;
    if (elem.state != NdbDictionary::Object::StateOnline) continue;
    const NdbDictionary::Index *idx = checkIndex(elem.name);
    if (idx != NULL) return idx;
  }
  return NULL;
}

void
QueryPlanner::collectOrderedIndexCandidates(
    const NdbDictionary::Dictionary *dict,
    const NdbDictionary::Table *table,
    const char *col_names[], Uint32 num_cols,
    RdrsSchemaCache *cache,
    const char *database,
    DynamicArray<const NdbDictionary::Index*> &out)
{
  NdbDictionary::Dictionary::List fallback_list;
  const auto cached = getIndexList(dict, table, cache, database, fallback_list);

  // Same predicate as findOrderedIndex's checkIndex.
  auto checkIndex = [&](const char* idx_name) -> const NdbDictionary::Index* {
    const NdbDictionary::Index *idx = dict->getIndex(idx_name, *table);
    if (idx == NULL) return NULL;
    if ((Uint32)idx->getNoOfColumns() < num_cols) return NULL;
    for (Uint32 c = 0; c < num_cols; c++) {
      bool found = false;
      for (Uint32 j = 0; j < num_cols && j < (Uint32)idx->getNoOfColumns(); j++) {
        const NdbDictionary::Column *idx_col = idx->getColumn(j);
        if (idx_col != NULL && strcmp(idx_col->getName(), col_names[c]) == 0) {
          found = true;
          break;
        }
      }
      if (!found) return NULL;
    }
    return idx;
  };

  if (cached != nullptr) {
    for (const auto& ci : *cached) {
      if (ci.type != NdbDictionary::Object::OrderedIndex) continue;
      if (ci.state != NdbDictionary::Object::StateOnline) continue;
      const NdbDictionary::Index *idx = checkIndex(ci.name.c_str());
      if (idx != NULL) out.push(idx);
    }
    return;
  }

  for (Uint32 i = 0; i < fallback_list.count; i++) {
    NdbDictionary::Dictionary::List::Element &elem = fallback_list.elements[i];
    if (elem.type != NdbDictionary::Object::OrderedIndex) continue;
    if (elem.state != NdbDictionary::Object::StateOnline) continue;
    const NdbDictionary::Index *idx = checkIndex(elem.name);
    if (idx != NULL) out.push(idx);
  }
}

// Add the index `name` of `table` to `out` if a join can read the table
// through it: an online unique hash index or ordered index.
static void
addJoinIndex(const NdbDictionary::Dictionary *dict,
             const NdbDictionary::Table *table,
             const char *name,
             NdbDictionary::Object::Type type,
             NdbDictionary::Object::State state,
             DynamicArray<QueryPlanner::JoinIndex> &out)
{
  if (state != NdbDictionary::Object::StateOnline) return;
  const bool unique = (type == NdbDictionary::Object::UniqueHashIndex);
  if (!unique && type != NdbDictionary::Object::OrderedIndex) return;
  const NdbDictionary::Index *idx = dict->getIndex(name, *table);
  if (idx != NULL) out.push(QueryPlanner::JoinIndex{idx, unique});
}

void
QueryPlanner::collectJoinIndexes(const NdbDictionary::Dictionary *dict,
                                 const NdbDictionary::Table *table,
                                 RdrsSchemaCache *cache,
                                 const char *database,
                                 DynamicArray<JoinIndex> &out)
{
  NdbDictionary::Dictionary::List fallback_list;
  const RdrsSchemaCache::IndexListPtr cached =
      getIndexList(dict, table, cache, database, fallback_list);

  if (cached != nullptr) {
    for (const RdrsSchemaCache::CachedIndex &ci : *cached) {
      addJoinIndex(dict, table, ci.name.c_str(), ci.type, ci.state, out);
    }
    return;
  }
  for (Uint32 i = 0; i < fallback_list.count; i++) {
    NdbDictionary::Dictionary::List::Element &elem = fallback_list.elements[i];
    addJoinIndex(dict, table, elem.name, elem.type, elem.state, out);
  }
}

// The name of the key column at position pos: of the index, or of the
// primary key of the table when idx is NULL.  NULL if there is none.
static const char*
keyColumnName(const NdbDictionary::Table *table,
              const NdbDictionary::Index *idx, Uint32 pos)
{
  if (idx == NULL) return table->getPrimaryKey((int)pos);
  const NdbDictionary::Column *col = idx->getColumn(pos);
  return col != NULL ? col->getName() : NULL;
}

// The first of the columns that has this name, num_cols if none has.
static Uint32
findColumnName(const char *col_names[], Uint32 num_cols, const char *name)
{
  for (Uint32 c = 0; name != NULL && c < num_cols; c++) {
    if (strcmp(col_names[c], name) == 0) return c;
  }
  return num_cols;
}

// How many of the first num_key_cols columns of a key (keyColumnName) are
// among the columns.
static Uint32
leadingKeyColumns(const NdbDictionary::Table *table,
                  const NdbDictionary::Index *idx, Uint32 num_key_cols,
                  const char *col_names[], Uint32 num_cols)
{
  Uint32 n = 0;
  while (n < num_key_cols &&
         findColumnName(col_names, num_cols,
                        keyColumnName(table, idx, n)) < num_cols)
  {
    n++;
  }
  return n;
}

// Mark the columns that the first num_key_cols columns of a key name, all
// of which leadingKeyColumns() found.
static void
chooseKeyColumns(const NdbDictionary::Table *table,
                 const NdbDictionary::Index *idx, Uint32 num_key_cols,
                 const char *col_names[], Uint32 num_cols, bool chosen[])
{
  for (Uint32 k = 0; k < num_key_cols; k++)
  {
    chosen[findColumnName(col_names, num_cols,
                          keyColumnName(table, idx, k))] = true;
  }
}

/*
 * The order of preference is the order in which plan() tries the accesses
 * (isPrimaryKey, findUniqueIndex, findOrderedIndex), and each choice is a
 * column set that plan() accepts for that access: the columns of the
 * primary key or of a unique index, each once, or the first columns of an
 * ordered index.
 */
QueryPlanner::KeyAccess
QueryPlanner::selectJoinKey(const NdbDictionary::Table *table,
                            const DynamicArray<JoinIndex> &indexes,
                            Uint32 first_index, Uint32 num_indexes,
                            const char *col_names[], Uint32 num_cols,
                            bool chosen[])
{
  for (Uint32 c = 0; c < num_cols; c++) chosen[c] = false;

  const Uint32 num_pk_cols = (Uint32)table->getNoOfPrimaryKeys();
  if (num_pk_cols > 0 && num_pk_cols <= MAX_JOIN_KEY_COLS &&
      leadingKeyColumns(table, NULL, num_pk_cols, col_names, num_cols) ==
          num_pk_cols)
  {
    chooseKeyColumns(table, NULL, num_pk_cols, col_names, num_cols, chosen);
    return KEY_PRIMARY;
  }

  for (Uint32 i = first_index; i < first_index + num_indexes; i++)
  {
    if (!indexes[i].unique) continue;
    const NdbDictionary::Index *idx = indexes[i].index;
    const Uint32 num_idx_cols = (Uint32)idx->getNoOfColumns();
    if (num_idx_cols > 0 && num_idx_cols <= MAX_JOIN_KEY_COLS &&
        leadingKeyColumns(table, idx, num_idx_cols, col_names, num_cols) ==
            num_idx_cols)
    {
      chooseKeyColumns(table, idx, num_idx_cols, col_names, num_cols, chosen);
      return KEY_UNIQUE_INDEX;
    }
  }

  const NdbDictionary::Index *best = NULL;
  Uint32 best_cols = 0;
  for (Uint32 i = first_index; i < first_index + num_indexes; i++)
  {
    if (indexes[i].unique) continue;
    const NdbDictionary::Index *idx = indexes[i].index;
    Uint32 num_idx_cols = (Uint32)idx->getNoOfColumns();
    if (num_idx_cols > MAX_JOIN_KEY_COLS) num_idx_cols = MAX_JOIN_KEY_COLS;
    const Uint32 n =
        leadingKeyColumns(table, idx, num_idx_cols, col_names, num_cols);
    if (n > best_cols)
    {
      best = idx;
      best_cols = n;
    }
  }
  if (best == NULL) return KEY_NONE;
  chooseKeyColumns(table, best, best_cols, col_names, num_cols, chosen);
  return KEY_ORDERED_INDEX;
}

bool
QueryPlanner::linkableColumns(const NdbDictionary::Column *a,
                              const NdbDictionary::Column *b)
{
  return !isBlobOrText(a) && !isBlobOrText(b) && sameDeclaration(a, b);
}
