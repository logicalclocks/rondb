# Committed read through a unique hash index on table $tab while the commit
# of the base row is still pending.
# Expects connections con1 and con2, and no row with uk = 3 in $tab.

--echo # $tab: the unique index row of an insert commits before the base
--echo # row (error insert 5160 delays COMMIT of user table operations).
--echo # Reading in that window gives a temporary error, not "no row".
--exec $NDB_MGM -e "ALL ERROR 5160" >> $NDB_TOOLS_OUTPUT
connection con1;
begin;
eval insert into $tab values (3,3,3);
--send commit
connection con2;
--error 1297
eval select * from $tab where uk = 3;
connection con1;
--reap
--exec $NDB_MGM -e "ALL ERROR 0" >> $NDB_TOOLS_OUTPUT
connection con2;
eval select * from $tab where uk = 3;
