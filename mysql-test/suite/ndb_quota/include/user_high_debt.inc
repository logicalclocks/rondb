# Raises the debt of the current connection's account until DBTC refuses
# its writes too: runs $debt_write, a write-only statement, until it is
# refused (243), which DBTC does only once the account's queueing time
# reaches MAX_QUEUE_TIME_MS. A 243 makes the NDB API refuse the account
# itself for a second (ClusterMgr::rateOverflowError), so $throttle_stmt
# then runs until DBTC refuses it with 2203, after waiting out that
# second each time a read is refused with 243 (a locking scan's row
# unlocks are writes). The last refusal is then DBTC's 2203, and no API
# block is armed when the caller switches. Labels the refusals
# "$throttle_label writes" and "$throttle_label reads"; the write refusal
# is printed with its warnings.
let $_debt_label = $throttle_label;
let $_debt_read = $throttle_stmt;
let $_debt_show = $throttle_show_warnings;
let $throttle_stmt = $debt_write;
let $throttle_label = $_debt_label writes;
let $throttle_show_warnings = 1;
--source suite/ndb_quota/include/user_first_refusal.inc
let $throttle_show_warnings = $_debt_show;
--sleep 1.2
--disable_query_log
--disable_result_log
let $_debt_2203 = 0;
let $_debt_left = $throttle_count;
while ($_debt_left)
{
  --disable_abort_on_error
  eval $_debt_read;
  --enable_abort_on_error
  let $_debt_errno = $mysql_errno;
  if ($_debt_errno == 1297)
  {
    let $_debt_refusal = query_get_value(SHOW WARNINGS, Message, 1);
    let $_debt_2203 = `SELECT "$_debt_refusal" LIKE 'Got temporary error 2203 %'`;
    if ($_debt_2203)
    {
      let $_debt_left = 1;
    }
    if (!$_debt_2203)
    {
      --sleep 1.2
    }
  }
  if ($_debt_errno != 1297)
  {
    if ($_debt_errno)
    {
      --echo UNEXPECTED error $_debt_errno from: $_debt_read
    }
  }
  dec $_debt_left;
}
--enable_result_log
--enable_query_log
if ($_debt_2203)
{
  --echo $_debt_label reads refused by DBTC (2203)
}
if (!$_debt_2203)
{
  --echo $_debt_label reads NOT refused with 2203 in $throttle_count statements
}
let $throttle_stmt = $_debt_read;
let $throttle_label = $_debt_label;
