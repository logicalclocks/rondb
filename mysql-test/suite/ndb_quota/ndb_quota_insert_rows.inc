# Insert rows, one per transaction, until one is rejected by the quota or until
# all rows are inserted. Prints which of three outcomes it was, but not the
# number of rows, since the quota is not enforced at an exact limit.
#
# let $table=     table with columns (a INT PRIMARY KEY, b VARCHAR)
# let $first_key= key of the first row
# let $num_rows=  maximum number of rows to insert
# let $row_size=  number of bytes in column b
# --source suite/ndb_quota/ndb_quota_insert_rows.inc

--disable_query_log
--disable_result_log
let $inserted = 0;
let $rejected = 0;
let $rows_left = $num_rows;
while ($rows_left)
{
  --error 0,1297
  eval INSERT INTO $table VALUES
    ($first_key + $inserted, REPEAT('x', $row_size));
  let $insert_errno = $mysql_errno;
  if (!$insert_errno)
  {
    inc $inserted;
    dec $rows_left;
  }
  if ($insert_errno)
  {
    let $rejected = 1;
    let $rows_left = 0;
  }
}
--enable_result_log
--enable_query_log

if (!$rejected)
{
  --echo $table: all $num_rows rows of size $row_size were inserted
}
if ($rejected)
{
  if ($inserted)
  {
    --echo $table: rows of size $row_size were inserted until the quota was reached
  }
  if (!$inserted)
  {
    --echo $table: the first row of size $row_size was rejected
  }
}
