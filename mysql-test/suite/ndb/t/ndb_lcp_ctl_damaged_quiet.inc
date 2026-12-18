# Waits until DIH runs no local checkpoint: every table's LCP status is
# TLS_COMPLETED (3, Dbdih.hpp). A table created while a checkpoint runs can
# be covered by it, and an earlier test's checkpoint can still run after its
# own table's control file is written.
let $wait_condition=
  SELECT COUNT(*) = 0 FROM ndbinfo.table_distribution_status
  WHERE tab_status = 1 AND tab_lcp_status <> 3;
--let $explicit_default_wait_timeout= 120
--source include/wait_condition.inc
