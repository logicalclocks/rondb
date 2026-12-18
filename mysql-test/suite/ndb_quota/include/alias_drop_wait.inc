# Waits up to $ALIAS_DROP_WAIT seconds for the background
# "USER ALIAS DROP" started with
#   --exec_in_background $NDB_MGM -e "USER ALIAS DROP ..."
#     > $MYSQLTEST_VARDIR/tmp/alias_drop.txt 2>&1
# to finish, and sets $drop_done to 1 if it did, 0 if it is still running.
# A drop that waits for the transactions tagged with the alias is still
# running while one is open; one that does not wait has finished.
# DROP_WAIT_COMMAND names another drop command, e.g. "DATABASE QUOTA DROP".

--perl
use strict;
my $dir = "$ENV{MYSQLTEST_VARDIR}/tmp";
my $deadline = time() + $ENV{ALIAS_DROP_WAIT};
my $command = $ENV{DROP_WAIT_COMMAND} || "USER ALIAS DROP";
my $done = 0;
while (1) {
  if (open(my $f, '<', "$dir/alias_drop.txt")) {
    local $/;
    my $out = <$f>;
    close($f);
    if (defined($out) &&
        $out =~ /\Q$command\E (successfully executed|command failed)/) {
      $done = 1;
      last;
    }
  }
  last if time() >= $deadline;
  select(undef, undef, undef, 0.2);
}
open(my $inc, '>', "$dir/alias_drop_done.inc") or die "alias_drop_done.inc: $!";
print $inc "let \$drop_done = $done;\n";
close($inc);
EOF
--source $MYSQLTEST_VARDIR/tmp/alias_drop_done.inc
