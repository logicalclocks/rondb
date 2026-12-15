# Runs $throttle_stmt on the current connection until a rate limit refuses
# it, at most $throttle_count times. A refusal is error 1297 with NDB error
# 2203 (read rate) or 243 (write rate; a locking scan's row unlocks are
# writes); any other error is echoed. With $throttle_show_warnings set the
# warnings of the refusal are printed, else only that it was refused.
# Echoes $throttle_label NOT REFUSED when no statement was refused.
--disable_query_log
--disable_result_log
let $_refused = 0;
let $_refusal_left = $throttle_count;
while ($_refusal_left)
{
  --disable_abort_on_error
  eval $throttle_stmt;
  --enable_abort_on_error
  let $_refusal_errno = $mysql_errno;
  if ($_refusal_errno == 1297)
  {
    let $_refused = 1;
    let $_refusal_left = 1;
  }
  if ($_refusal_errno != 1297)
  {
    if ($_refusal_errno)
    {
      let $_unexpected = query_get_value(SHOW WARNINGS, Message, 1);
      --echo UNEXPECTED error $_refusal_errno ($_unexpected) from: $throttle_stmt
    }
  }
  dec $_refusal_left;
}
--enable_result_log
if ($_refused)
{
  if ($throttle_show_warnings)
  {
    --echo $throttle_label refused:
    SHOW WARNINGS;
  }
  let $_refusal = query_get_value(SHOW WARNINGS, Message, 1);
  let $_rate_refusal = `SELECT "$_refusal" REGEXP '^Got temporary error (2203|243) '`;
  if ($_rate_refusal)
  {
    if (!$throttle_show_warnings)
    {
      --echo $throttle_label refused by its rate limit
    }
  }
  if (!$_rate_refusal)
  {
    --echo $throttle_label refused with: $_refusal
  }
}
--enable_query_log
if (!$_refused)
{
  --echo $throttle_label NOT REFUSED in $throttle_count statements
}
