# Stop and start data nodes the way Kubernetes does it.
#
# Kubernetes does not use the management server to restart a data node. It
# sends SIGTERM to the pod, sends SIGKILL if the pod is still there when the
# grace period has passed, and then creates a new pod. In these functions the
# angel and the data node process together are the pod, and
# mysql-test-run.pl is what creates a new one, see "Check data node
# processes" in check_expected_crash_and_restart().
#
# ==== Usage ====
#
# --perl
#   require "$ENV{MYSQL_TEST_DIR}/suite/ndb/include/ndb_pods.pl";
#   my $n = scenario_begin("what is tested");
#   pod_stop($n->{other1});
#   pod_wait_stopped($n->{other1});
#   pod_start($n->{other1});
#   scenario_end();
# EOF
#
# scenario_begin() returns the node ids by their role:
#
#   master     the master data node
#   partner    the other node in the node group of the master
#   other1     the nodes in the other node group
#   other2
#
# scenario_end() prints "ok", or one line for each problem. The test goes on
# after a problem, as long as all data nodes can be started again.
#
# A scenario is run in one --perl block, nothing is kept between blocks.
#
# Requirements, see ndb_pod_restart.cnf:
#
#   - Two node groups with two data nodes each.
#   - The node id equals the number of the data node in the config:
#     [cluster_config.ndbd.<NODE_ID>.1] has NodeId=<NODE_ID>.
#   - StopOnError=0, so that a data node that fails is started again by its
#     angel, as a failed container is started again in its pod.
#   - NDB_POD_GRACE_PERIOD, in seconds, is longer than
#     GracefulShutdownTimeout.
#
# What is done is logged with the time to $NDB_TOOLS_OUTPUT.

use strict;
use warnings;
use File::Basename;
use Time::HiRes qw(sleep time);

my $vardir = $ENV{'MYSQLTEST_VARDIR'} or die "MYSQLTEST_VARDIR not set";
my $ndb_mgm = $ENV{'NDB_MGM'} or die "NDB_MGM not set";
my $grace_period = $ENV{'NDB_POD_GRACE_PERIOD'}
  or die "NDB_POD_GRACE_PERIOD not set";
my $start_timeout = 300;

my $cluster_dir = "$vardir/mysql_cluster.1";
my $mgmd_dir = "$cluster_dir/ndb_mgmd.1";
my $mgmd_expect_file = "$vardir/tmp/cluster_config.ndb_mgmd.1.1.expect";

my %role;           # The role of each data node in this scenario
my %begin_offset;   # Size of the node's log when the scenario began
my %start_count;    # How many times the scenario has started the pod
my %start_offset;   # Size of the node's log at the last pod_start()
my %stop;           # The last pod_stop() of the node
my @problems;

#
# Helpers
#

sub trace {
  my ($text) = @_;
  my $now = time();
  my ($sec, $min, $hour) = localtime($now);
  my $file = $ENV{'NDB_TOOLS_OUTPUT'} or return;
  open(my $fh, '>>', $file) or return;
  printf $fh "ndb_pods %02d:%02d:%02d.%03d %s\n", $hour, $min, $sec,
    ($now - int($now)) * 1000, $text;
  close($fh);
}

sub node_name {
  my ($node) = @_;
  return "node $node ($role{$node})";
}

sub problem {
  my ($text) = @_;
  trace("PROBLEM: $text");
  push(@problems, $text);
}

sub node_log {
  my ($node) = @_;
  return "$cluster_dir/ndbd.$node/ndbd.log";
}

sub cluster_log {
  my ($log) = glob("$mgmd_dir/ndb_*_cluster.log");
  die "No cluster log in $mgmd_dir" unless defined $log;
  return $log;
}

sub file_size {
  my ($file) = @_;
  return (-s $file) || 0;
}

sub read_from {
  my ($file, $offset) = @_;
  open(my $fh, '<', $file) or die "open $file: $!";
  seek($fh, $offset, 0) or die "seek $file: $!";
  local $/ = undef;
  my $text = <$fh>;
  close($fh);
  return defined $text ? $text : '';
}

# Wait until the function returns true. Returns false after the timeout.
sub wait_until {
  my ($timeout, $done) = @_;
  my $deadline = time() + $timeout;
  while (!$done->()) {
    return 0 if time() > $deadline;
    sleep(0.1);
  }
  return 1;
}

# True if the process exists, is not a zombie, and is an NDB process. A
# process id from a log can have been taken over by some other process.
sub is_running {
  my ($pid) = @_;
  return 0 unless kill(0, $pid);
  my $line = `ps -o stat= -o command= -p $pid`;
  return ($line =~ /\S/ && $line !~ /^\s*Z/ && $line =~ /ndb/) ? 1 : 0;
}

sub append_line {
  my ($file, $line) = @_;
  open(my $fh, '>>', $file) or die "open $file: $!";
  print $fh "$line\n";
  close($fh) or die "close $file: $!";
}

sub node_expect_file {
  my ($node) = @_;
  return "$vardir/tmp/cluster_config.ndbd.$node.1.expect";
}

# Tell mysql-test-run.pl to start a process, wait until it has done so
sub request_start {
  my ($line, @files) = @_;
  append_line($_, $line) foreach @files;
  foreach my $file (@files) {
    wait_until(60, sub { !-e $file })
      or die "mysql-test-run.pl did not act on $file";
  }
}

# The process ids of the angel and of its last data node process
sub pod_processes {
  my ($node) = @_;
  my ($angel, $child);
  my $log = read_from(node_log($node), 0);
  while ($log =~ /Angel pid: (\d+) started child: (\d+)/g) {
    ($angel, $child) = ($1, $2);
  }
  die "No data node process in " . node_log($node) unless defined $child;
  return ($angel, $child);
}

sub pod_is_gone {
  my ($node) = @_;
  foreach my $pid (pod_processes($node)) {
    return 0 if is_running($pid);
  }
  return 1;
}

# The state of the data node, and its last completed start phase
sub node_state {
  my ($node) = @_;
  my $out = `$ndb_mgm -e "$node STATUS" 2>&1`;
  if ($out =~ /^Node\ ${node}:\ (started|starting|shutting\ down|not\ connected|
                               not\ started)
               (?:\ \(Last\ completed\ phase\ (\d+)\))?/mx) {
    return ($1, defined $2 ? $2 : 0);
  }
  return ("unknown", 0);
}

sub wait_started {
  my (@nodes) = @_;
  foreach my $node (@nodes) {
    my $state;
    wait_until($start_timeout, sub {
      ($state) = node_state($node);
      return $state eq "started";
    }) or die "Node $node did not start in $start_timeout seconds, it is " .
              "$state";
  }
}

#
# Data node pods
#

# SIGTERM to the data node, a new pod is not created before pod_start()
sub pod_stop {
  my (@nodes) = @_;
  foreach my $node (@nodes) {
    my ($angel, $child) = pod_processes($node);
    append_line(node_expect_file($node), "wait");
    $stop{$node} = { time => time(),
                     node_offset => file_size(node_log($node)),
                     cluster_offset => file_size(cluster_log()) };
    trace("SIGTERM to " . node_name($node) . ", process $child");
    kill('TERM', $child) == 1 or die "kill -TERM $child: $!";
  }
}

# SIGKILL to the whole pod, a new pod is not created before pod_start()
sub pod_crash {
  my (@nodes) = @_;
  foreach my $node (@nodes) {
    my ($angel, $child) = pod_processes($node);
    append_line(node_expect_file($node), "wait");
    trace("SIGKILL to " . node_name($node) . ", angel $angel, process $child");
    # The angel first, it would start a new data node process
    foreach my $pid ($angel, $child) {
      kill('KILL', $pid) if is_running($pid);
    }
  }
  foreach my $node (@nodes) {
    wait_until(60, sub { pod_is_gone($node) })
      or die "Node $node is still running after SIGKILL";
  }
}

# Wait until the pods are gone after pod_stop(). It is a problem if a data
# node did not stop gracefully. It gets SIGKILL when the grace period has
# passed.
sub pod_wait_stopped {
  my (@nodes) = @_;
  foreach my $node (@nodes) {
    my $left = $stop{$node}->{time} + $grace_period - time();
    if (!wait_until($left, sub { pod_is_gone($node) })) {
      problem(node_name($node) . " had not stopped after the grace period " .
              "of $grace_period seconds");
      pod_crash($node);
      next;
    }
    trace(node_name($node) . " has stopped");
    my $log = read_from(node_log($node), $stop{$node}->{node_offset});
    if ($log =~ /more than (\d+) milliseconds passed without completion/) {
      problem(node_name($node) . " did not stop gracefully, it gave up " .
              "after $1 ms");
    }
  }
}

# Create new pods, all of them before waiting for any
sub pod_start {
  my (@nodes) = @_;
  foreach my $node (@nodes) {
    trace("New pod for " . node_name($node));
    $start_count{$node}++;
    $start_offset{$node} = file_size(node_log($node));
  }
  request_start("restart", map { node_expect_file($_) } @nodes);
}

# Wait until the data node has got permission to stop and has begun with it
sub pod_wait_stopping {
  my ($node) = @_;
  my $offset = $stop{$node}->{cluster_offset};
  wait_until(30, sub {
    return read_from(cluster_log(), $offset) =~
      /Node $node: Node shutdown initiated/;
  }) or die "Node $node has not begun to stop";
  trace(node_name($node) . " has begun to stop");
}

# Wait until the new pod has been admitted to the cluster and is recovering
sub pod_wait_starting {
  my ($node) = @_;
  my ($state, $phase);
  wait_until(120, sub {
    ($state, $phase) = node_state($node);
    die "Node $node started before the test could use it" if
      $state eq "started";
    return $state eq "starting" && $phase >= 2;
  }) or die "Node $node is not starting, it is $state";
  trace(node_name($node) . " is starting, phase $phase");
}

# Wait until $stopping is gone. Returns true if the data node process in the
# new pod of $starting had been running for $seconds by then. It normally
# joins the cluster within that time, the log tells if it did.
sub pod_wait_overlap {
  my ($starting, $stopping, $seconds) = @_;
  my $running_since;
  wait_until($grace_period, sub {
    $running_since = time()
      if !defined $running_since &&
         read_from(node_log($starting), $start_offset{$starting}) =~
           /Angel pid: \d+ started child: \d+/;
    return pod_is_gone($stopping);
  });
  my $overlap = defined $running_since ? time() - $running_since : 0;
  my $joined = read_from(node_log($stopping), $stop{$stopping}->{node_offset})
    =~ /Node $starting joined cluster/;
  trace(sprintf("%s was running for %.1f seconds while %s was stopping, " .
                "and had %sjoined the cluster", node_name($starting),
                $overlap, node_name($stopping), $joined ? "" : "not "));
  return $overlap >= $seconds;
}

#
# Management server pod
#

sub mgmd_process {
  foreach my $line (split(/\n/, `ps -axww -o pid= -o command=`)) {
    my ($pid, $program) = $line =~ /^\s*(\d+)\s+(\S+)/ or next;
    return $pid if basename($program) =~ /^ndb_mgmd/ &&
                   $line =~ /--configdir=\Q$mgmd_dir\E(\s|$)/;
  }
  return undef;
}

# SIGKILL to the management server, it stays down until mgmd_start()
sub mgmd_crash {
  my $pid = mgmd_process();
  die "No management server process found" unless defined $pid;
  append_line($mgmd_expect_file, "wait");
  trace("SIGKILL to the management server, process $pid");
  kill('KILL', $pid) == 1 or die "kill -KILL $pid: $!";
  wait_until(60, sub { !is_running($pid) })
    or die "The management server is still running after SIGKILL";
}

sub mgmd_start {
  trace("New management server");
  # It uses the config that it has saved in its configdir. Not --config-change
  # here: that generates a new config, in which the API nodes without a NodeId
  # get other node ids. Data nodes that have the old config cannot connect to
  # the management server then.
  request_start("restart:--no-wait", $mgmd_expect_file);
  # It refuses commands until it has become arbitrator
  my $out;
  wait_until(180, sub {
    $out = `$ndb_mgm -e "SHOW" 2>&1`;
    return $? == 0 && $out !~ /waiting for arbitrator selection/;
  }) or die "The management server does not accept commands: $out";
  trace("The management server accepts commands");
}

#
# Scenarios
#

sub scenario_begin {
  my ($title) = @_;
  trace("==== $title");

  # All data nodes are started and have a node group, one is the master
  my ($master, %group);
  my $out;
  wait_until($start_timeout, sub {
    $out = `$ndb_mgm -e "SHOW" 2>&1`;
    ($master, %group) = (undef);
    foreach my $line (split(/\n/, $out)) {
      next if $line =~ /starting|shutting down|not started/;
      if ($line =~ /^id=(\d+)\s.*Nodegroup: (\d+)(, \*)?\)/) {
        $group{$1} = $2;
        $master = $1 if defined $3;
      }
    }
    return keys(%group) == 4 && defined $master;
  }) or die "Not all data nodes are started:\n$out";

  my ($partner, @rest) =
    grep { $group{$_} == $group{$master} && $_ != $master } sort keys %group;
  my @other = grep { $group{$_} != $group{$master} } sort keys %group;
  die "The test needs two node groups with two data nodes each:\n$out"
    unless defined $partner && !@rest && @other == 2;

  my $nodes = { master => $master, partner => $partner,
                other1 => $other[0], other2 => $other[1] };
  %role = reverse %$nodes;
  %stop = ();
  %start_count = ();
  %start_offset = ();
  @problems = ();
  foreach my $node (keys %role) {
    $begin_offset{$node} = file_size(node_log($node));
    trace(node_name($node) . " is in node group $group{$node}");
  }
  return $nodes;
}

# How many times the data node went down by itself in this scenario. Each new
# pod starts one data node process. If there are more, the data node went
# down and was started again by its angel.
sub node_failures {
  my ($node) = @_;
  my $log = read_from(node_log($node), $begin_offset{$node});
  my $processes = () = $log =~ /Angel pid: \d+ started child: \d+/g;
  return $processes - ($start_count{$node} || 0);
}

# Wait until all data nodes are started again. Returns true if any of them
# went down by itself.
sub scenario_wait_started {
  foreach my $node (sort keys %role) {
    wait_started($node);
    trace(node_name($node) . " is started");
  }
  return scalar(grep { node_failures($_) > 0 } keys %role);
}

# Wait until all data nodes are started again and print the result
sub scenario_end {
  scenario_wait_started();
  foreach my $node (sort keys %role) {
    my $failures = node_failures($node);
    next unless $failures > 0;
    problem(node_name($node) . " went down $failures time(s) by itself");
    my $log = read_from(node_log($node), $begin_offset{$node});
    foreach my $line (split(/\n/, $log)) {
      trace("  $line") if $line =~ /Forced node shutdown completed/;
    }
  }
  if (@problems) {
    print "FAILED: $_\n" foreach @problems;
  } else {
    print "ok\n";
  }
}

1;
