# ==== Purpose ====
#
# First part of the tests that stop and start data nodes with ndb_pods.pl.
# Creates the table test.t1 and starts to write to it on a connection of its
# own. The writes go on until ndb_pod_test_end.inc.
#
# Each row is inserted, and updated twice later on. What the cluster has
# confirmed is also written to test.pod_committed, which is not in the
# cluster. A write that failed may or may not have been done, it is not
# recorded there.
#
# ==== Usage ====
#
# --source suite/ndb/include/ndb_pod_test_begin.inc

--source include/have_ndb.inc
# The data nodes are stopped with signals
--source include/not_windows.inc

--disable_query_log
CALL mtr.add_suppression("cluster disconnect");
CALL mtr.add_suppression("Got NDB error");

CREATE TABLE test.t1 (id INT PRIMARY KEY, v INT NOT NULL) ENGINE=NDB;
CREATE TABLE test.pod_committed (id INT PRIMARY KEY, v INT NOT NULL)
  ENGINE=MEMORY;
CREATE TABLE test.pod_control (stop INT NOT NULL) ENGINE=MEMORY;
INSERT INTO test.pod_control VALUES (0);

--delimiter |
CREATE PROCEDURE test.pod_writes()
BEGIN
  DECLARE n INT DEFAULT 0;
  DECLARE failed INT DEFAULT 0;
  DECLARE stopping INT DEFAULT 0;
  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET failed = 1;
  WHILE stopping = 0 DO
    SET n = n + 1;
    SET failed = 0;
    INSERT INTO test.t1 VALUES (n, 0);
    IF failed = 0 THEN
      INSERT INTO test.pod_committed VALUES (n, 0);
    END IF;
    SET failed = 0;
    UPDATE test.t1 SET v = n WHERE id = n DIV 2;
    IF failed = 0 THEN
      UPDATE test.pod_committed SET v = n WHERE id = n DIV 2;
    END IF;
    DO SLEEP(0.01);
    SELECT stop INTO stopping FROM test.pod_control;
  END WHILE;
END|
--delimiter ;

--connect (pod_writes,localhost,root,,test)
--send CALL test.pod_writes()
--connection default
--enable_query_log

--source suite/ndb/include/ndb_pod_test_check.inc
