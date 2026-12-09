# ronsql_null_row_batch_shapes.inc -- the three shapes of
# ronsql_null_row_batch on the parent rows p_g = $nb_g, each a case of
# ronsql_null_row_batch_case.inc:
#   <id>-a  NOT EXISTS, DYN_FIRST_MATCH = 1 (RDRS only)
#   <id>-b  NOT EXISTS, DYN_FIRST_MATCH = 0 (RDRS only)
#   <id>-c  LEFT JOIN with COUNT and SUM of the inner table (RDRS and
#           ronsql_cli)
# Each groups by p_k, a column of the parent.
#
# Inputs, each reset at the end: $nb_g, $nb_id, $nb_rows (what the
# parent rows are, for the titles), $nb_explain (non-empty: check the
# plans with EXPLAIN as well).
--let $nb_case = $nb_id-a
--let $nb_what = $nb_rows, NOT EXISTS, DYN_FIRST_MATCH = 1
--let $nb_prefix = DYN_FIRST_MATCH = 1
--let $QUERY = SELECT p_k, COUNT(*) AS n, SUM(p_a) AS s FROM nb_par WHERE p_g = $nb_g AND NOT EXISTS (SELECT * FROM nb_ch WHERE c_pid = p_id) GROUP BY p_k;
if ($nb_explain != '')
{
  --let $explain_greps = runs as an anti-join: an index scan of
}
--source suite/ronsql/include/ronsql_null_row_batch_case.inc

--let $nb_case = $nb_id-b
--let $nb_what = $nb_rows, NOT EXISTS, DYN_FIRST_MATCH = 0
--let $nb_prefix = DYN_FIRST_MATCH = 0
--let $QUERY = SELECT p_k, COUNT(*) AS n, SUM(p_a) AS s FROM nb_par WHERE p_g = $nb_g AND NOT EXISTS (SELECT * FROM nb_ch WHERE c_pid = p_id) GROUP BY p_k;
--source suite/ronsql/include/ronsql_null_row_batch_case.inc

--let $nb_case = $nb_id-c
--let $nb_what = $nb_rows, LEFT JOIN
--let $QUERY = SELECT p_k, COUNT(*) AS n, COUNT(c_v) AS m, SUM(c_v) AS s FROM nb_par LEFT JOIN nb_ch ON c_pid = p_id WHERE p_g = $nb_g GROUP BY p_k;
if ($nb_explain != '')
{
  --let $explain_greps = [LEFT JOIN] INDEX_SCAN nb_ch
}
--source suite/ronsql/include/ronsql_null_row_batch_case.inc

--let $nb_g =
--let $nb_id =
--let $nb_rows =
--let $nb_explain =
