# ==== Purpose ====
#
# Data nodes are stopped and started the way Kubernetes does it, see
# ndb_pod_restart.test, but at random times. So starts and stops of up to two
# data nodes, one in each node group, are mixed in ways that the tests with
# fixed scenarios do not have.
#
# The node groups always keep a started data node, or one that got SIGTERM and
# has to wait for the other one to start. So the cluster stays up, all data
# nodes start again and no confirmed write is lost. See "Random scenarios" in
# ndb_pods.pl for the rules, and for when a data node may go down by itself.
#
# ==== Usage ====
#
# --let $pod_signals = <text that tells which signals are used>
# --let $pod_kill_share = <0 for only SIGTERM ... 1 for only SIGKILL>
# --source suite/ndb/include/ndb_pod_restart_random.inc
#
# The .cnf file must include suite/ndb/include/ndb_pod_restart_random.cnf.
#
# ==== When it fails ====
#
# It prints its random seed. To run a test with the same choices again:
#
#   NDB_POD_SEED=<seed> ./mtr --suite=ndb ndb_pod_restart_random_mix
#
# To send signals for half an hour:
#
#   NDB_POD_RANDOM_SECONDS=1800 ./mtr --suite=ndb --testcase-timeout=60 \
#     ndb_pod_restart_random_mix

--source suite/ndb/include/ndb_pod_test_begin.inc

--echo # $pod_signals at random times
--let NDB_POD_KILL_SHARE= $pod_kill_share
--perl
  require "$ENV{MYSQL_TEST_DIR}/suite/ndb/include/ndb_pods.pl";
  my $kill_share = $ENV{NDB_POD_KILL_SHARE};
  scenario_begin("Random signals, share of SIGKILL: $kill_share");
  scenario_random($kill_share);
  scenario_end();
EOF
--source suite/ndb/include/ndb_pod_test_check.inc

--source suite/ndb/include/ndb_pod_test_end.inc
