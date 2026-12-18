# Sends "set quotas active" with active: $QUOTAS_ACTIVE (0 or 1), or "get
# quotas active" when QUOTAS_ACTIVE is get, as include/switch_active.inc
# does.
--let SWITCH = quotas
--let SWITCH_ACTIVE = $QUOTAS_ACTIVE
--source suite/ndb_quota/include/switch_active.inc
