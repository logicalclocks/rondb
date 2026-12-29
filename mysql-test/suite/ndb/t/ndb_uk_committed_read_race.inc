# Committed read through a unique hash index on table $tab while the commit
# of the base row is still pending.
# Expects connections con1 and con2, the row (1,1,1) and no row with uk = 3 in
# $tab.
#
# The first query on a table in mysqld waits until the index statistics thread
# has read the statistics of its ordered indexes. That thread commits a locked
# read of mysql.ndb_index_stat_head, which error insert 5160 delays as well, so
# the query would only start to read when the base row has committed. con2
# therefore reads the table once before the error insert is set.
#
# Set $read_backup to 1 if $tab is a READ_BACKUP table, otherwise to 0. The
# index row is read in the primary replica when $read_backup is 0. It is
# unlocked there when it commits, so the read goes on to the base row, which
# is not committed yet: always a temporary error.
#
# In a READ_BACKUP table the index row may be read in a backup replica, if the
# transaction coordinator is in that node. There the row stays locked until the
# complete phase, which starts when all rows have committed in their primary
# replicas. The read then waits, and returns the row unless it gets to a backup
# replica of the base row before the complete phase does. Which replicas are
# read is not known here, so both the row and the temporary error are accepted,
# but never "no row".

--echo # $tab: load the index statistics before commits are delayed
connection con2;
eval select * from $tab where uk = 1;

--echo # $tab: the unique index row of an insert commits before the base
--echo # row (error insert 5160 delays COMMIT of user table operations).
if (!$read_backup)
{
  --echo # Reading in that window gives a temporary error, not "no row".
}
if ($read_backup)
{
  --echo # Reading in that window gives a temporary error or waits for the
  --echo # row, not "no row".
}
--exec $NDB_MGM -e "ALL ERROR 5160" >> $NDB_TOOLS_OUTPUT
connection con1;
begin;
eval insert into $tab values (3,3,3);
--send commit
connection con2;
if (!$read_backup)
{
  --error 1297
  eval select * from $tab where uk = 3;
}
if ($read_backup)
{
  --disable_query_log
  --disable_result_log
  set @pk= null, @uk= null, @v= null;
  --error 0,1297
  eval select pk, uk, v into @pk, @uk, @v from $tab where uk = 3;
  let $read_errno= $mysql_errno;
  --enable_result_log
  --enable_query_log
  let $wrong= `select $read_errno = 0 and
                      not (@pk <=> 3 and @uk <=> 3 and @v <=> 3)`;
  if ($wrong)
  {
    let $row= `select concat_ws(', ', ifnull(@pk, 'null'),
                                      ifnull(@uk, 'null'),
                                      ifnull(@v, 'null'))`;
    --echo # Read pk, uk, v: $row
    --die Expected the row 3, 3, 3 or a temporary error
  }
}
connection con1;
--reap
--exec $NDB_MGM -e "ALL ERROR 0" >> $NDB_TOOLS_OUTPUT
connection con2;
eval select * from $tab where uk = 3;
