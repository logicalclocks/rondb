#
# Wait until the backup id is above $old_backup_id, at most 30 seconds.
#
# START BACKUP NOWAIT returns when the master data node has accepted the
# request (BACKUP_CONF for BackupReq::NOWAIT_REPLY), which the node sends
# before it takes the next backup id from the sequence in SYSTAB_0. The
# id read by ndbinfo.backup_id can thus still be the old one just after
# the command returns.
#
let $_backup_id_timeout = 300;
--source include/ndb_backup_id.inc
while ($the_backup_id <= $old_backup_id)
{
  dec $_backup_id_timeout;
  if (!$_backup_id_timeout)
  {
    echo Old backup id: $old_backup_id;
    echo The backup id: $the_backup_id;
    die Timed out waiting for the backup id to increase;
  }
  sleep 0.1;
  --source include/ndb_backup_id.inc
}
