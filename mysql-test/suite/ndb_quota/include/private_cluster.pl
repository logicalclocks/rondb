# Private one-node clusters for ndb_quota tests that restart a data node
# with another configuration: a management server on a free port, one data
# node, and helpers that drive them with ndb_mgm. A --perl block loads it
# with require.
use strict;
use File::Basename;
use File::Path qw(make_path remove_tree);
use IO::Socket::INET;
use POSIX ":sys_wait_h";

our $mgmd = $ENV{'NDB_MGMD_EXE'} or die "NDB_MGMD_EXE not set";
our $bindir = dirname($mgmd);
our $ndbmtd = "$bindir/ndbmtd";
our $waiter = "$bindir/ndb_waiter";
our $mgm = "$bindir/ndb_mgm";

sub spawn {
  my ($log, @cmd) = @_;
  my $pid = fork();
  die "fork: $!" unless defined($pid);
  if ($pid == 0) {
    open(STDOUT, '>>', $log) or die;
    open(STDERR, '>&', \*STDOUT) or die;
    exec(@cmd) or die "exec $cmd[0]: $!";
  }
  return $pid;
}

# Waits up to $secs for $pid to exit; kills it after that.
sub reap {
  my ($pid, $secs) = @_;
  for (my $i = 0; $i < $secs * 10; $i++) {
    return if waitpid($pid, WNOHANG) == $pid;
    select(undef, undef, undef, 0.1);
  }
  kill('KILL', $pid);
  waitpid($pid, 0);
}

sub free_port {
  my $probe = IO::Socket::INET->new(Listen => 1, LocalAddr => '127.0.0.1',
                                    LocalPort => 0) or die "port: $!";
  my $port = $probe->sockport();
  close($probe);
  return $port;
}

# Writes the configuration and starts its management server, which reads
# it afresh (--initial). Returns the server's pid. The data node gets
# $cpus CPUs, 2 when not given, which sets its threads. The redo log is
# the smallest allowed, since MTR copies the data directories of a failed
# test.
sub start_mgmd {
  my ($dir, $port, $extra, $cpus) = @_;
  $cpus = 2 unless defined($cpus);
  open(my $ini, '>', "$dir/config.ini") or die;
  print $ini "[ndbd default]\nNoOfReplicas=1\nDataMemory=32M\n",
             "NoOfFragmentLogFiles=3\nFragmentLogFileSize=4M\n",
             "AutomaticMemoryConfig=0\nAutomaticThreadConfig=1\n",
             "NumCPUs=$cpus\n",
             "StopOnError=1\n$extra",
             "DataDir=$dir\n\n",
             "[ndb_mgmd]\nNodeId=1\nHostName=127.0.0.1\nPortNumber=$port\n",
             "DataDir=$dir\n\n",
             "[ndbd]\nNodeId=2\nHostName=127.0.0.1\n\n[api]\nNodeId=3\n",
             "[api]\nNodeId=4\n";
  close($ini);
  unlink(glob("$dir/ndb_1_config.bin*"));
  my $pid = spawn("$dir/mgmd.log", $mgmd, "--config-file=$dir/config.ini",
                  "--configdir=$dir", "--initial", "--nodaemon");
  for (my $i = 0; $i < 300; $i++) {
    return $pid if IO::Socket::INET->new(PeerAddr => '127.0.0.1',
                                         PeerPort => $port);
    select(undef, undef, undef, 0.1);
  }
  die "The private management server did not start";
}

# Starts the data node and returns 'started', or 'exited' when it stops
# by itself first. The node's logs of an earlier start are removed first,
# so refusal() reads this start's.
sub start_node {
  my ($dir, $cs, @opts) = @_;
  unlink("$dir/ndbmtd.log", glob("$dir/ndb_2_*.log"),
         glob("$dir/ndb_2_trace.log*"));
  my $pid = spawn("$dir/ndbmtd.log", $ndbmtd, "--ndb-connectstring=$cs",
                  "--ndb-nodeid=2", "--nodaemon", @opts);
  for (my $i = 0; $i < 60; $i++) {
    return ('exited', $pid) if waitpid($pid, WNOHANG) == $pid;
    return ('started', $pid)
      if system("$waiter --ndb-connectstring=$cs --timeout=2"
                . " > /dev/null 2>&1") == 0;
  }
  die "The data node neither started nor stopped";
}

sub stop_node {
  my ($cs, $pid) = @_;
  system("$mgm --ndb-connectstring=$cs -e 'ALL STOP' > /dev/null 2>&1");
  reap($pid, 120);
}

sub stop_mgmd {
  my ($pid) = @_;
  kill('TERM', $pid);
  reap($pid, 30);
}

# The node's own words for why it stopped.
sub refusal {
  my ($dir) = @_;
  for my $log (glob("$dir/*.log"), glob("$dir/ndb_2_*")) {
    open(my $f, '<', $log) or next;
    while (my $line = <$f>) {
      return $1 if $line =~ /(Trying to start with less .*)$/;
      return $1 if $line =~ /(Failed to restore schema during restart\..*)$/;
    }
  }
  return 'no refusal found';
}

sub fresh_dir {
  my ($base, $name) = @_;
  my $dir = "$base/$name";
  remove_tree($dir);
  make_path($dir);
  return $dir;
}

sub mgm_cmd {
  my ($cs, $cmd) = @_;
  return `$mgm --ndb-connectstring=$cs -e '$cmd' 2>&1`;
}

sub user_id {
  my ($cs, $name) = @_;
  my ($id) = mgm_cmd($cs, "USER GET $name") =~ /userId = (\d+)/;
  return defined($id) ? $id : 'none';
}

# An alias's id and its target's name.
sub alias_of {
  my ($cs, $name) = @_;
  my $out = mgm_cmd($cs, "USER ALIAS GET $name");
  my ($id) = $out =~ /aliasId = (\d+)/;
  my ($target) = $out =~ /target = (\S+)/;
  return (defined($id) ? $id : 'none', defined($target) ? $target : 'none');
}

# Waits for a local checkpoint that completes after the call. A node that
# stops with no local checkpoint comes back by an initial start, which
# keeps nothing.
sub checkpoint {
  my ($dir, $cs) = @_;
  my $completed = sub {
    open(my $log, '<', "$dir/ndb_1_cluster.log") or die;
    my $n = grep { /Local checkpoint \d+ completed/ } <$log>;
    close($log);
    return $n;
  };
  my $before = $completed->();
  mgm_cmd($cs, "ALL DUMP 7099");
  for (my $i = 0; $i < 600; $i++) {
    return if $completed->() > $before;
    select(undef, undef, undef, 0.2);
  }
  die "No local checkpoint completed";
}

1;
