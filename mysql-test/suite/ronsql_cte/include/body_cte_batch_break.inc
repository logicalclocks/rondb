# body_cte_batch_break.inc — the real-time breaks of batched CTE lookups
# (RONDB-1124) under DBLQH error insert 5166 and DBSPJ error insert 17544,
# data-driven CTE suite.
#
# A batch of CTE lookups (CTE_LOOKUP_BATCH_REQ) is up to 990 keys.  DBLQH
# probes them over several signals: it estimates the time it has executed
# and goes on from a CONTINUEB at 10 microseconds, about 23 keys
# (Dblqh::cteLookupBatchExec).  For a lookup in the middle of an
# aggregation chain the rows come back in the batch's reply, and DBSPJ
# runs them 20 a signal (Dbspj::cte_lookup_batch_runRows).
#
# With 5166 set DBLQH takes the break after every key, and with 17544
# DBSPJ runs one row a signal, so every key and every row comes from a
# CONTINUEB of its own, and a break falls on every boundary: the first
# and the last key of a batch, a hit, a miss, a NULL-extended row.
#
# The statements are those of body_cte_batch_cap.inc
# (cte_batch_cap_cases.inc), here with batches of their full size:
#   cbc-1  LEFT, GROUP BY a parent column: per-key AttrInfo
#   cbc-2  CTE lookup in a CTE body, LEFT, NULL-only groups
#   cbc-3  a real-table lookup before the CTE lookup
#   cbc-4  a batched middle CTE lookup, INNER middle and leaf: rows in
#          the reply
#   cbc-5  LEFT middle, INNER leaf keyed on the root: the middle's NULL
#          rows in the reply
#
# No ronsql_cte_jit mirror: `ALL ERROR 0` would also clear the JIT
# mirror's strict-compile error inserts (4064 / 5120).
--source include/have_ndb.inc
--source include/have_debug.inc
--source include/have_ndb_debug.inc
--disable_warnings
call mtr.add_suppression("Schema dist coordinator detected timeout");
call mtr.add_suppression("Participant timeout");
--enable_warnings
--let $strict_diff=yes
--source suite/ronsql_cte/include/cte_schema.inc
--source suite/ronsql_cte/include/cte_data.inc

--exec $NDB_MGM -e "ALL ERROR 5166" > /dev/null
--exec $NDB_MGM -e "ALL ERROR 17544" > /dev/null

--let $cbc_how=a break after every key and row
--source suite/ronsql_cte/include/cte_batch_cap_cases.inc

--exec $NDB_MGM -e "ALL ERROR 0" > /dev/null

--source suite/ronsql_cte/include/cte_drop.inc
