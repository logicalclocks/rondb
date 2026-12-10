# body_cte_batch_cap.inc — batched CTE lookups (cte_lookup_batch_plan.md,
# RONDB-1124) under DBSPJ error insert 17543, data-driven CTE suite.
#
# With 17543 set DBSPJ sends a CTE_LOOKUP_BATCH_REQ at 2 keys instead of
# 990, so one parent batch needs many batches per owner node, and the
# open buffers are flushed at the cap far more often than at the end of
# the parent batch.  Five shapes of body_cte_batch.inc, compared with
# mysqld:
#   cbc-1  (= cb-3)  LEFT, GROUP BY a parent column: per-key AttrInfo
#   cbc-2  (= cb-10) CTE lookup in a CTE body, LEFT, NULL-only groups
#   cbc-3  (= cb-11) a real-table lookup before the CTE lookup
#   cbc-4  (= cb-13) a batched middle CTE lookup
#          (cte_lookup_batch_intermediate_plan.md), INNER middle and
#          leaf, both with misses: several batch replies with rows per
#          owner per parent batch
#   cbc-5  (= cb-15) LEFT middle, INNER leaf keyed on the root: the
#          middle's NULL rows in replies of 2 rows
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

--exec $NDB_MGM -e "ALL ERROR 17543" > /dev/null

--let $cbc_how=2 keys per batch
--source suite/ronsql_cte/include/cte_batch_cap_cases.inc

--exec $NDB_MGM -e "ALL ERROR 0" > /dev/null

--source suite/ronsql_cte/include/cte_drop.inc
