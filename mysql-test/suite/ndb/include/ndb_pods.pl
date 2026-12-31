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
# With NoOfReplicas=1 there is only "master", or "master" and "other1" in a
# cluster with two data nodes.
#
# scenario_end() prints "ok", or one line for each problem. The test goes on
# after a problem, as long as all data nodes can be started again.
#
# A scenario is run in one --perl block, nothing is kept between blocks.
#
# scenario_random() stops and starts data nodes at random between
# scenario_begin() and scenario_end().
#
# Requirements, see ndb_pod_restart.cnf:
#
#   - Two node groups with two data nodes each, or NoOfReplicas=1 and one or
#     two data nodes.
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
my %handled_failures; # Those of node_failures() that are dealt with
my $random_seed;    # Set when the scenario is random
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

# The data node that becomes the master if the master fails. That is the one
# of the others that joined the cluster first.
sub next_master {
  my $mysql = $ENV{'MYSQL'} or die "MYSQL not set";
  my $query = "SELECT successor FROM ndbinfo.membership " .
              "WHERE node_id = president";
  my ($out, $node);
  wait_until(60, sub {
    $out = `$mysql --skip-column-names -e "$query" 2>&1`;
    ($node) = $out =~ /^(\d+)$/m;
    return defined $node && defined $role{$node};
  }) or die "Cannot find the next master: $out";
  trace(node_name($node) . " is the next master");
  return $node;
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

# The pod is gone after pod_stop(). Check that the data node stopped
# gracefully.
sub pod_check_stopped {
  my ($node) = @_;
  trace(sprintf("%s has stopped, it took %.1f seconds", node_name($node),
                time() - $stop{$node}->{time}));
  my $log = read_from(node_log($node), $stop{$node}->{node_offset});
  if ($log =~ /more than (\d+) milliseconds passed without completion/) {
    problem(node_name($node) . " did not stop gracefully, it gave up " .
            "after $1 ms");
  }
}

# The pod is still there when the grace period has passed after pod_stop()
sub pod_grace_period_passed {
  my ($node) = @_;
  problem(node_name($node) . " had not stopped after the grace period " .
          "of $grace_period seconds");
  pod_crash($node);
}

# Wait until the pods are gone after pod_stop(). It is a problem if a data
# node did not stop gracefully. It gets SIGKILL when the grace period has
# passed.
sub pod_wait_stopped {
  my (@nodes) = @_;
  foreach my $node (@nodes) {
    my $left = $stop{$node}->{time} + $grace_period - time();
    if (wait_until($left, sub { pod_is_gone($node) })) {
      pod_check_stopped($node);
    } else {
      pod_grace_period_passed($node);
    }
  }
}

# Wait until the data node has been started again by its angel, since the
# whole cluster has stopped. That is what happens to the other data nodes when
# one of them gets SIGTERM and NoOfReplicas is 1. It is a problem if the data
# node failed instead of restarting on request.
sub pod_wait_restarted {
  my ($node) = @_;
  my $expected = ($handled_failures{$node} || 0) + 1;
  wait_until(60, sub { node_failures($node) >= $expected })
    or die "Node $node was not started again by its angel";
  $handled_failures{$node} = $expected;
  trace(node_name($node) . " was started again by its angel");
  if (read_from(node_log($node), $begin_offset{$node}) =~
        /(Forced node shutdown completed.*)/) {
    problem(node_name($node) . " failed when the cluster stopped: $1");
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

# Wait until the data node process of the new pod has been created. The
# process has just begun to run then, it takes some more tenths of a second
# before it can handle a request to stop in the normal way.
sub pod_wait_created {
  my ($node) = @_;
  wait_until(60, sub { pod_is_up($node) })
    or die "The data node process of node $node was not created";
  trace(node_name($node) . " has been created");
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

# Call it when $stopping is gone, after it was the master. Returns true if it
# told the new pod of $starting to wait with joining the cluster until then.
sub pod_had_to_wait {
  my ($starting, $stopping) = @_;
  my $log = read_from(cluster_log(), $stop{$stopping}->{cluster_offset});
  my ($until) =
    $log =~ /Node $stopping: Node $starting waits to join .* until (.*)/;
  my $waited = defined $until && $until =~ /\b$stopping\b/;
  trace(node_name($starting) . " was " . ($waited ? "" : "not ") .
        "told to wait until " . node_name($stopping) . " was gone");
  return $waited;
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
  my @configured = glob("$cluster_dir/ndbd.*");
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
    return keys(%group) == @configured && defined $master;
  }) or die "Not all data nodes are started:\n$out";

  my @partner =
    grep { $group{$_} == $group{$master} && $_ != $master } sort keys %group;
  my @other = grep { $group{$_} != $group{$master} } sort keys %group;
  die "The test needs two node groups with two data nodes each, or one or " .
      "two data nodes with NoOfReplicas=1:\n$out"
    unless (@partner == 1 && @other == 2) || (@partner == 0 && @other <= 1);
  my $nodes = { master => $master };
  $nodes->{partner} = $partner[0] if @partner;
  $nodes->{other1} = $other[0] if @other > 0;
  $nodes->{other2} = $other[1] if @other > 1;
  %role = reverse %$nodes;
  %stop = ();
  %start_count = ();
  %start_offset = ();
  %handled_failures = ();
  $random_seed = undef;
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
    my $failures = node_failures($node) - ($handled_failures{$node} || 0);
    next unless $failures > 0;
    problem(node_name($node) . " went down $failures time(s) by itself");
    my $log = read_from(node_log($node), $begin_offset{$node});
    foreach my $line (split(/\n/, $log)) {
      trace("  $line") if $line =~ /Forced node shutdown completed/;
    }
  }
  if (@problems) {
    print "FAILED: $_\n" foreach @problems;
    print "Random seed: $random_seed\n" if defined $random_seed;
  } else {
    print "ok\n";
  }
}

#
# Random scenarios
#
# Data nodes get SIGTERM or SIGKILL at random times. A new pod is created up
# to 10 seconds after the old one is gone. The rules are such that the cluster
# has to survive:
#
#   - Only one data node of a node group at a time gets a signal, the other
#     one gets none before the new pod of the first one is there.
#   - SIGTERM is also sent while the other data node of the node group is
#     still starting. The stop has to wait for that one then.
#   - SIGKILL is only sent while the other data node of the node group is
#     started. It is also sent to data nodes that are starting or stopping.
#   - 2 seconds pass between data nodes that go down without a graceful stop.
#     If two of the four go down at once, the arbitrator decides. A cluster
#     that has just lost its president may have none yet.
#
# A data node must then never go down by itself once it is started. One that
# is still starting must not go down when another one stops gracefully. It
# may do so when another one goes down without a graceful stop, that is
# logged and not a problem. A data node that is starting cannot stop
# gracefully, so with SIGTERM only, no such node gets a signal.
#
# The angel must start a data node again each time, so MaxStartFailRetries has
# to be 0, which means no limit. The test gives up when a data node has gone
# down by itself 3 times without being started in between.
#
# The environment can set:
#
#   NDB_POD_SEED             repeat the choices of an earlier run. The data
#                            nodes do not take the same time in each run, so
#                            it is similar but not the same.
#   NDB_POD_RANDOM_SECONDS   for how long to send signals, default 60. Use
#                            --testcase-timeout too for a long run.
#

# The states of all data nodes, with a single command
sub all_node_states {
  my $out = `$ndb_mgm -e "ALL STATUS" 2>&1`;
  my %state;
  while ($out =~ /^Node (\d+): (started|starting|shutting down|not \w+)/mg) {
    $state{$1} = $2;
  }
  return %state;
}

# True if the data node process of the last pod is there. It is started by
# its angel, which has to connect to the management server first.
sub pod_is_up {
  my ($node) = @_;
  return 0 if defined $start_offset{$node} &&
              read_from(node_log($node), $start_offset{$node}) !~
                /Angel pid: \d+ started child: \d+/;
  foreach my $pid (pod_processes($node)) {
    return 0 unless is_running($pid);
  }
  return 1;
}

sub random_loop {
  my ($kill_share, $seconds) = @_;
  my %by_role = reverse %role;
  my %other_of = ($by_role{master} => $by_role{partner},
                  $by_role{partner} => $by_role{master},
                  $by_role{other1} => $by_role{other2},
                  $by_role{other2} => $by_role{other1});
  my @nodes = sort keys %role;

  # What the test has done with the pod, and seen of it:
  #   state          running, stopping (has got SIGTERM) or gone
  #   since          when its last data node process was started
  #   started_since  when that process was first seen to be started
  #   failures       how many times it went down by itself without a reason
  #                  since it was last started
  my %pod;
  foreach my $node (@nodes) {
    $pod{$node} = { state => "running", since => time(),
                    started_since => time() };
  }

  # Data nodes that went down on request. It is abrupt if that can take a
  # starting data node down.
  my @departures;
  my $departed = sub {
    my ($node, $abrupt) = @_;
    # A stop is not coordinated either when the master that has given the
    # permission for it is gone
    $abrupt ||= grep { $_->{abrupt} && $_->{time} >= $stop{$node}->{time} }
                  @departures;
    push(@departures, { node => $node, time => time(), abrupt => $abrupt });
    $pod{$node}->{state} = "gone";
    $pod{$node}->{start_time} = time() + $pod{$node}->{start_delay};
  };
  my $last_abrupt = sub {
    my ($last) = grep { $_->{abrupt} } reverse @departures;
    return defined $last ? $last->{time} : 0;
  };

  my $end = time() + $seconds;
  my $deadline = $end + $grace_period + $start_timeout;
  my $next_signal = time();
  my %signals = (TERM => 0, KILL => 0);
  my @random;     # The random numbers for the next signal

  while (1) {
    my %status = all_node_states();

    # What has happened since the last time
    foreach my $node (@nodes) {
      my $pod = $pod{$node};
      next if $pod->{state} eq "gone";

      if (node_failures($node) > ($handled_failures{$node} || 0)) {
        $handled_failures{$node} = node_failures($node);
        my @causes = grep { $_->{abrupt} && $_->{node} != $node &&
                            $_->{time} >= $pod->{since} } @departures;
        if (defined $pod->{started_since}) {
          problem(node_name($node) . " went down by itself when it was " .
                  "started");
        } elsif (!@causes) {
          problem(node_name($node) . " went down by itself when it was " .
                  "starting");
          die "Node $node cannot start, it went down by itself " .
              "$pod->{failures} times" if ++$pod->{failures} >= 3;
        } else {
          trace(node_name($node) . " went down when it was starting, as " .
                node_name($causes[-1]->{node}) . " did not stop gracefully");
        }
        $pod->{since} = time();
        $pod->{started_since} = undef;
      }

      if ($pod->{state} eq "stopping") {
        if (pod_is_gone($node)) {
          pod_check_stopped($node);
          $departed->($node, $pod->{abrupt});
        } elsif (time() > $stop{$node}->{time} + $grace_period) {
          pod_grace_period_passed($node);
          $departed->($node, 1);
        }
      } elsif (!defined $pod->{started_since} &&
               ($status{$node} || "") eq "started" && pod_is_up($node)) {
        $pod->{started_since} = time();
        $pod->{failures} = 0;
        trace(sprintf("%s is started, it took %.1f seconds",
                      node_name($node), time() - $pod->{since}));
      }
    }

    # New pods
    my @start = grep { $pod{$_}->{state} eq "gone" &&
                       $pod{$_}->{start_time} <= time() } @nodes;
    if (@start) {
      pod_start(@start);
      $pod{$_} = { state => "running", since => time() } foreach @start;
    }

    # The end: send no more signals, wait until all data nodes are started
    if (time() > $end) {
      last unless grep { $pod{$_}->{state} ne "running" ||
                         !defined $pod{$_}->{started_since} } @nodes;
      die "Not all data nodes are started again: " .
          join(", ", map { "node $_ is " . ($status{$_} || "unknown") }
                       @nodes) if time() > $deadline;
      sleep(0.5);
      next;
    }

    if (time() >= $next_signal) {
      # They are kept until the signal can be sent, so that the seed gives the
      # same sequence of signals
      @random = (rand(), rand(), rand(), rand()) unless @random;
      my ($r_signal, $r_node, $r_delay, $r_next) = @random;

      my (@term, @kill);
      foreach my $node (@nodes) {
        my $pod = $pod{$node};
        my $other = $pod{$other_of{$node}};
        next if $pod->{state} eq "gone" || $other->{state} ne "running";
        # Other data nodes may see it as started a little later
        my $other_started = defined $other->{started_since} &&
                            time() - $other->{started_since} > 3;
        my $abrupt_allowed = $kill_share > 0 && $other_started &&
                             time() - $last_abrupt->() > 2;
        push(@term, $node) if $pod->{state} eq "running" &&
          (defined $pod->{started_since} || $abrupt_allowed);
        push(@kill, $node) if $abrupt_allowed;
      }
      my $signal = $r_signal < $kill_share ? "KILL" : "TERM";
      # Do not wait until SIGKILL is possible if SIGTERM can be sent instead
      $signal = "TERM" if $kill_share < 1 && !@kill;
      my @choice = $signal eq "KILL" ? @kill : @term;
      my $node = @choice ? $choice[int($r_node * @choice)] : undef;

      # It cannot get a signal while its angel has not started it
      if (defined $node && pod_is_up($node)) {
        my $pod = $pod{$node};
        $signals{$signal}++;
        $pod->{start_delay} = $r_delay < 0.4 ? 0 : ($r_delay - 0.4) / 0.6 * 10;
        if ($signal eq "KILL") {
          pod_crash($node);
          $departed->($node, 1);
        } else {
          $pod->{abrupt} = !defined $pod->{started_since};
          pod_stop($node);
          $pod->{state} = "stopping";
        }
        # Some of them soon after each other
        $next_signal = time() + ($r_next < 0.4 ? $r_next * 5 : $r_next * 15);
        @random = ();
      }
    }
    sleep(0.2);
  }
  trace("Sent SIGTERM $signals{TERM} times and SIGKILL $signals{KILL} times");
}

# Send signals to data nodes at random, and wait until all of them are
# started again. $kill_share is how many of the signals are SIGKILL, from 0
# for only SIGTERM to 1 for only SIGKILL.
sub scenario_random {
  my ($kill_share) = @_;
  my $seconds = $ENV{'NDB_POD_RANDOM_SECONDS'} || 60;
  $random_seed = $ENV{'NDB_POD_SEED'};
  $random_seed = int(time() * 1000) % 1000000007 unless $random_seed;
  die "NDB_POD_SEED must be a number" unless $random_seed =~ /^\d+$/;
  trace("Random seed $random_seed, signals for $seconds seconds");
  srand($random_seed);
  eval { random_loop($kill_share, $seconds); 1 }
    or die "Random seed $random_seed: $@";
}

1;
