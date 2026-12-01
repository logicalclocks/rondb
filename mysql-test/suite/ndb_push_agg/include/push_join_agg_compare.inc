# push_join_agg_compare.inc -- compare one aggregate query over a pushed
# join with and without the pushdown of its aggregation.
#
# Input:
#   $pjc_query  one-line SELECT without double quotes; its output columns
#               need distinct names (it is counted as a derived table)
#   $pjc_label  short name echoed with the verdict
#
# Runs $pjc_query with ndb_join_pushdown_aggregate OFF and ON and fails the
# test unless both return the same rows in any order. Then echoes whether
# EXPLAIN shows the ON run as pushed ("Using pushed join aggregation" on the
# root of the pushed join) and how many rows the query returns.
# Leaves ndb_join_pushdown_aggregate ON.
#
# The twin of push_agg_compare.inc, which does this for a single table
# (ndb_pushdown_aggregate).

--disable_query_log
--let $pjc_off = $MYSQLTEST_VARDIR/tmp/push_join_agg_compare_off.txt
--let $pjc_on = $MYSQLTEST_VARDIR/tmp/push_join_agg_compare_on.txt
SET ndb_join_pushdown_aggregate = ON;
--let $pjc_extra = query_get_value("EXPLAIN $pjc_query", Extra, 1)
# Double quotes: Extra shows a pushed condition's string literals in single
# quotes.
--let $pjc_pushed = `SELECT LOCATE('Using pushed join aggregation', "$pjc_extra") > 0`
SET ndb_join_pushdown_aggregate = OFF;
--let $pjc_rows = `SELECT COUNT(*) FROM ($pjc_query) AS pjc_rows`
--sorted_result
--output $pjc_off
--eval $pjc_query
SET ndb_join_pushdown_aggregate = ON;
--sorted_result
--output $pjc_on
--eval $pjc_query
--diff_files $pjc_off $pjc_on
--remove_file $pjc_off
--remove_file $pjc_on
--enable_query_log
--echo # $pjc_label: pushed=$pjc_pushed rows=$pjc_rows
