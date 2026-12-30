# Sends "set rate limits active" with active: $RATE_LIMITS_ACTIVE (0 or 1),
# or "get rate limits active" when RATE_LIMITS_ACTIVE is get, as
# include/switch_active.inc does.
--let SWITCH = rate limits
--let SWITCH_ACTIVE = $RATE_LIMITS_ACTIVE
--source suite/ndb_quota/include/switch_active.inc
