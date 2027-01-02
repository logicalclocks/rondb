# ==== Purpose ====
#
# Drop what ndb_reorg_setup.inc has created and remove the output of the NDB
# tools. The test drops its own tables.

--connection server2
DROP VIEW test.reorg_status;
--connection server1
DROP TABLE test.reorg_keys;
--remove_file $NDB_TOOLS_OUTPUT
