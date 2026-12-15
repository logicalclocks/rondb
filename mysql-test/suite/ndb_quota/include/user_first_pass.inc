# Runs $throttle_stmt on the current connection until it is not refused,
# for at most 120 seconds, and echoes whether that took at most
# $pass_bound_ms milliseconds, or how long it took. The milliseconds are
# also appended to $MYSQLTEST_VARDIR/log/rate_limits_active_timing.log,
# labelled $throttle_label. Any error but 1297 is echoed.
--disable_query_log
--disable_result_log
let $_pass_start = `SELECT UNIX_TIMESTAMP(NOW(6))`;
let $_pass_ms = -1;
let $_pass_elapsed = 0;
while ($_pass_elapsed < 120000)
{
  --disable_abort_on_error
  eval $throttle_stmt;
  --enable_abort_on_error
  let $_pass_errno = $mysql_errno;
  let $_pass_elapsed = `SELECT ROUND((UNIX_TIMESTAMP(NOW(6)) - $_pass_start) * 1000)`;
  if (!$_pass_errno)
  {
    let $_pass_ms = $_pass_elapsed;
    let $_pass_elapsed = 120000;
  }
  if ($_pass_errno)
  {
    if ($_pass_errno != 1297)
    {
      --echo UNEXPECTED error $_pass_errno from: $throttle_stmt
    }
    --sleep 0.01
  }
}
--enable_result_log
--enable_query_log
if ($_pass_ms < 0)
{
  --echo $throttle_label: every read refused for 120 seconds
}
if ($_pass_ms >= 0)
{
  --exec echo "$throttle_label: first unthrottled read after $_pass_ms ms" >> $MYSQLTEST_VARDIR/log/rate_limits_active_timing.log
  if ($_pass_ms <= $pass_bound_ms)
  {
    --echo $throttle_label: first read not refused within $pass_bound_ms ms
  }
  if ($_pass_ms > $pass_bound_ms)
  {
    --echo $throttle_label: first read not refused only after $_pass_ms ms
  }
}
