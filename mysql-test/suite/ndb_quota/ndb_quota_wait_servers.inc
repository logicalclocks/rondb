# ==== Purpose ====
#
# Wait until both MySQL servers are ready for DDL after a restart of the
# cluster.
#
# A server sets up its schema distribution when it connects again, and holds
# the global schema lock meanwhile. A data node that stops in that time
# aborts the transaction with the lock, and the server writes warnings to its
# log. A node that stops gracefully also waits for that transaction.
#
# Requires the connections of include/have_multi_ndb.inc. The query log is on
# after this include.

--connection server2
--source include/ndb_not_readonly.inc
--connection server1
--source include/ndb_not_readonly.inc
