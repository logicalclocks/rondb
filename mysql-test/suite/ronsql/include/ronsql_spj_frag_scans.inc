# ronsql_spj_frag_scans.inc -- the fragment scans DBSPJ starts for one
# RonSQL statement.
#
# Runs $QUERY on mysqld and on RonSQL (RDRS), prints mysqld's rows and
# fails the test unless RonSQL gives the same; then runs it once more on
# RonSQL alone and prints "$CASE: fragment scans: N": the SCAN_FRAGREQs
# DBSPJ sent to DBLQH for it (Dbspj::scanFrag_send), local and remote,
# from ndbinfo.counters.  A pushed join that mysqld runs counts too, so
# mysqld runs first; the first RDRS run also fills RDRS's schema cache,
# so the counted run is the statement alone.
#
# Input: $CASE, a label; $QUERY, one line with no quotes or backslashes,
# ending in a semicolon (RonSQL needs it).  Both are reset at the end.
--source include/have_util_curl.inc

--exec $MYSQL -D test -e '$QUERY' > $MYSQL_TMP_DIR/fs_mysql.out
--exec printf '{"query":"%s","database":"test","outputFormat":"TEXT"}' '$QUERY' > $MYSQL_TMP_DIR/fs_body.json
--exec curl -s -X POST -H "Content-Type: application/json" http://$RDRS_NOKEY_HOST:$RDRS_NOKEY_PORT/0.1.0/ronsql --data-binary @$MYSQL_TMP_DIR/fs_body.json > $MYSQL_TMP_DIR/fs_rdrs.out
--exec cat $MYSQL_TMP_DIR/fs_mysql.out
--exec diff -u --label mysql.out $MYSQL_TMP_DIR/fs_mysql.out --label ronsql.out $MYSQL_TMP_DIR/fs_rdrs.out

--let $_fs_counters=SELECT SUM(val) FROM ndbinfo.counters WHERE block_name = 'DBSPJ' AND counter_name IN ('LOCAL_TABLE_SCANS_SENT', 'LOCAL_RANGE_SCANS_SENT', 'REMOTE_RANGE_SCANS_SENT')
--let $_fs_before=`$_fs_counters`
--exec curl -s -X POST -H "Content-Type: application/json" http://$RDRS_NOKEY_HOST:$RDRS_NOKEY_PORT/0.1.0/ronsql --data-binary @$MYSQL_TMP_DIR/fs_body.json > $MYSQL_TMP_DIR/fs_rdrs2.out
--let $_fs_after=`$_fs_counters`
--exec diff -u --label ronsql.out $MYSQL_TMP_DIR/fs_rdrs.out --label ronsql-again.out $MYSQL_TMP_DIR/fs_rdrs2.out
--let $_fs_scans=`SELECT $_fs_after - $_fs_before`
--echo $CASE: fragment scans: $_fs_scans

--remove_file $MYSQL_TMP_DIR/fs_mysql.out
--remove_file $MYSQL_TMP_DIR/fs_body.json
--remove_file $MYSQL_TMP_DIR/fs_rdrs.out
--remove_file $MYSQL_TMP_DIR/fs_rdrs2.out
--let $CASE=
--let $QUERY=
