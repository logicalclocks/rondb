# Waits until no local checkpoint runs: the last "Local checkpoint <n>
# started" line of the cluster log has its "completed" line. A table created
# while a checkpoint runs is covered by it. ndbinfo's tab_lcp_status missed a
# checkpoint that had started 60 ms earlier, while the start is in the cluster
# log within milliseconds, so one second first lets a start that came just
# before show there.
--sleep 1
--exec $CTL lcp_idle $CLUSTER_LOG
