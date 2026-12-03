# Used by ndb_like_ascii_fast_path.test.
#
# For the pattern $pat (an SQL string literal, quotes included), runs
# LIKE and NOT LIKE on every column listed in like_cols twice: with the
# condition pushed to the data nodes (engine_condition_pushdown=on, the
# default; NdbSqlUtil::likeChar / likeVarchar / likeLongvarchar there)
# and with engine_condition_pushdown=off (mysqld evaluates LIKE).
# Prints one row per column: whether the LIKE condition was pushed, the
# ids that match, the ids that do not, and whether both runs agree.
# Dies when they do not, and when $like_must_push is 1 and the
# condition on a character column (not vb) was not pushed.

--let $like_i = 1
--let $like_n = `SELECT COUNT(*) FROM like_cols`
while ($like_i <= $like_n)
{
  --let $tab = query_get_value(SELECT tab FROM like_cols WHERE n = $like_i, tab, 1)
  --let $col = query_get_value(SELECT col FROM like_cols WHERE n = $like_i, col, 1)

  --disable_query_log
  SET optimizer_switch = 'engine_condition_pushdown=on';
  eval EXPLAIN FORMAT=JSON INTO @like_plan
    SELECT GROUP_CONCAT(id ORDER BY id) FROM $tab WHERE $col LIKE $pat;
  eval SELECT GROUP_CONCAT(id ORDER BY id)
    FROM $tab WHERE $col LIKE $pat INTO @on_like;
  eval SELECT GROUP_CONCAT(id ORDER BY id)
    FROM $tab WHERE $col NOT LIKE $pat INTO @on_not;
  SET optimizer_switch = 'engine_condition_pushdown=off';
  eval SELECT GROUP_CONCAT(id ORDER BY id)
    FROM $tab WHERE $col LIKE $pat INTO @off_like;
  eval SELECT GROUP_CONCAT(id ORDER BY id)
    FROM $tab WHERE $col NOT LIKE $pat INTO @off_not;
  SET optimizer_switch = 'engine_condition_pushdown=on';
  --enable_query_log

  eval SELECT '$tab.$col' AS col, $pat AS pattern,
    LOCATE('pushed_condition', @like_plan) > 0 AS pushed,
    @on_like AS like_ids, @on_not AS not_like_ids,
    (@on_like <=> @off_like) AND (@on_not <=> @off_not) AS same;

  --let $like_pushed = `SELECT LOCATE('pushed_condition', @like_plan) > 0`
  if ($like_must_push)
  {
    if ($col == vb)
    {
      --let $like_pushed = 1
    }
    if (!$like_pushed)
    {
      --echo # EXPLAIN of LIKE on $tab.$col:
      SELECT @like_plan;
      --die The LIKE condition was not pushed to the data nodes
    }
  }

  --let $like_same = `SELECT (@on_like <=> @off_like) AND (@on_not <=> @off_not)`
  if (!$like_same)
  {
    SELECT @off_like AS mysqld_like_ids, @off_not AS mysqld_not_like_ids;
    --die LIKE in the data nodes differs from LIKE in mysqld
  }

  --inc $like_i
}
