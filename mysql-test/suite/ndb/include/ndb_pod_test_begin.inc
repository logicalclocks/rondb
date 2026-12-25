# ==== Purpose ====
#
# First part of the tests that stop and start data nodes with ndb_pods.pl.
# Creates the table test.t1 and starts to write to it from a client of its
# own. The writes go on until ndb_pod_test_end.inc.
#
# Each row is inserted, and updated twice later on. What the cluster has
# confirmed is also written to test.pod_committed, which is not in the
# cluster. A write that failed may or may not have been done, it is not
# recorded there.
#
# The writes are done by stored procedures, with a handler that lets them go on
# after an error. A fatal error ends a procedure in spite of the handler. Error
# 4009 is one: no data node is ready to accept reads or writes. That is right
# for applications, but a test with NoOfReplicas=1 takes all data nodes down on
# purpose, and has to write again when they are back. So the writes are not
# done on connections of mysqltest. They are done by mysql clients in the
# background, which call the procedure again after a fatal error. What the
# client printed is in $MYSQLTEST_VARDIR/tmp/pod_writer_<number>.log.
#
# ==== Usage ====
#
# [--let $pod_long_transactions = <number of clients>]
# --source suite/ndb/include/ndb_pod_test_begin.inc
#
# $pod_long_transactions
#   So many more clients insert rows in transactions that take two seconds
#   each. Their commits are spread evenly over time. So there are transactions
#   that begin before a data node is told to stop, and commit at any time
#   while it stops. Default is none.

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

# The writers. Number 0 calls pod_writes(), the others pod_long_transactions().
#   last_id   where the procedure continues when it is called again
#   commits   confirmed commits since ndb_pod_test_check.inc set it to 0
CREATE TABLE test.pod_writers (writer INT PRIMARY KEY, last_id INT NOT NULL,
  commits INT NOT NULL) ENGINE=MEMORY;

# Both procedures return at once when the writes are to stop. The client then
# gets through the rest of its calls quickly. Otherwise they begin with a
# pause, so that the client does not run out of calls when many of them fail.
# The rollback is for the transaction in which the last call ended.
--delimiter |
CREATE PROCEDURE test.pod_writes()
BEGIN
  DECLARE n INT;
  DECLARE failed INT DEFAULT 0;
  DECLARE stopping INT DEFAULT 1;
  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET failed = 1;
  SELECT last_id INTO n FROM test.pod_writers WHERE writer = 0;
  SELECT stop INTO stopping FROM test.pod_control;
  IF stopping = 0 THEN
    DO SLEEP(0.1);
  END IF;
  WHILE stopping = 0 DO
    SET n = n + 1;
    UPDATE test.pod_writers SET last_id = n WHERE writer = 0;
    SET failed = 0;
    INSERT INTO test.t1 VALUES (n, 0);
    IF failed = 0 THEN
      INSERT INTO test.pod_committed VALUES (n, 0);
      UPDATE test.pod_writers SET commits = commits + 1 WHERE writer = 0;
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

CREATE PROCEDURE test.pod_long_transactions(IN writer_no INT)
BEGIN
  DECLARE n INT;
  DECLARE failed INT DEFAULT 0;
  DECLARE stopping INT DEFAULT 1;
  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET failed = 1;
  ROLLBACK;
  SELECT last_id INTO n FROM test.pod_writers WHERE writer = writer_no;
  SELECT stop INTO stopping FROM test.pod_control;
  IF stopping = 0 THEN
    DO SLEEP(writer_no * 0.2);
  END IF;
  WHILE stopping = 0 DO
    SET n = n + 1;
    UPDATE test.pod_writers SET last_id = n WHERE writer = writer_no;
    SET failed = 0;
    START TRANSACTION;
    INSERT INTO test.t1 VALUES (n, 0);
    DO SLEEP(2);
    COMMIT;
    IF failed = 0 THEN
      INSERT INTO test.pod_committed VALUES (n, 0);
      UPDATE test.pod_writers SET commits = commits + 1
        WHERE writer = writer_no;
    ELSE
      ROLLBACK;
    END IF;
    SELECT stop INTO stopping FROM test.pod_control;
  END WHILE;
END|
--delimiter ;

INSERT INTO test.pod_writers VALUES (0, 0, 0);
--let $_pod_i = $pod_long_transactions
while ($_pod_i)
{
  eval INSERT INTO test.pod_writers VALUES ($_pod_i, $_pod_i * 1000000, 0);
  --dec $_pod_i
}

# So many calls that a client does not run out of them during a test, but not
# without end: it must not stay behind if the test fails.
--let _POD_LONG_TRANSACTIONS = $pod_long_transactions
--perl
  use strict;
  foreach my $writer (0 .. ($ENV{'_POD_LONG_TRANSACTIONS'} || 0)) {
    my $file = "$ENV{'MYSQLTEST_VARDIR'}/tmp/pod_writer_$writer.sql";
    my $call = $writer == 0 ? "CALL test.pod_writes();"
                            : "CALL test.pod_long_transactions($writer);";
    open(my $fh, '>', $file) or die "open $file: $!";
    print $fh "$call\n" x 1000;
    close($fh) or die "close $file: $!";
  }
EOF

--let $_pod_i = $pod_long_transactions
while ($_pod_i)
{
  --exec_in_background $MYSQL --force test < $MYSQLTEST_VARDIR/tmp/pod_writer_$_pod_i.sql > $MYSQLTEST_VARDIR/tmp/pod_writer_$_pod_i.log 2>&1
  --dec $_pod_i
}
--exec_in_background $MYSQL --force test < $MYSQLTEST_VARDIR/tmp/pod_writer_0.sql > $MYSQLTEST_VARDIR/tmp/pod_writer_0.log 2>&1
--enable_query_log

--source suite/ndb/include/ndb_pod_test_check.inc
