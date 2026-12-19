\set ECHO all
\pset null '[NULL]'

\i ./test/sql/tccdb.sql
\i ./test/sql/tcfdw.sql
\i ./test/sql/tcstart.sql

set log_min_messages=debug5;

-- starting testcases
-- running tc001.sql
\i ./test/sql/tc001.sql
-- running tc002.sql
\i ./test/sql/tc002.sql
-- running tc003.sql
\i ./test/sql/tc003.sql
-- running tc004.sql
\i ./test/sql/tc004.sql
-- running tc005.sql
\i ./test/sql/tc005.sql
-- running tc006.sql
\i ./test/sql/tc006.sql
-- running tc007.sql
\i ./test/sql/tc007.sql
-- running tc008.sql
\i ./test/sql/tc008.sql
-- running tc009.sql
\i ./test/sql/tc009.sql
-- running tc010.sql
\i ./test/sql/tc010.sql
--running tc011.sql
\i ./test/sql/tc011.sql
-- running tc012.sql
\i ./test/sql/tc012.sql
-- running tc013.sql
\i ./test/sql/tc013.sql
-- running tc014.sql
\i ./test/sql/tc014.sql
-- running tc015.sql
\i ./test/sql/tc015.sql
-- running tc016.sql
\i ./test/sql/tc016.sql
-- running tc017.sql
\i ./test/sql/tc017.sql
-- running tc018.sql
\i ./test/sql/tc018.sql
-- running tc019.sql
\i ./test/sql/tc019.sql
-- running tc020.sql
\i ./test/sql/tc020.sql
-- running tc021.sql
\i ./test/sql/tc021.sql
-- running tc022.sql
\i ./test/sql/tc022.sql
-- running tc023.sql
\i ./test/sql/tc023.sql
-- running tc024.sql
\i ./test/sql/tc024.sql
-- running tc025.sql
\i ./test/sql/tc025.sql
-- running tc026.sql
\i ./test/sql/tc026.sql
-- running tc027.sql
\i ./test/sql/tc027.sql
-- running tc028.sql
\i ./test/sql/tc028.sql
-- running tc029.sql
\i ./test/sql/tc029.sql
-- running tc030.sql
\i ./test/sql/tc030.sql
-- running tc031.sql
\i ./test/sql/tc031.sql
-- running tc032.sql
\i ./test/sql/tc032.sql
-- running tc033.sql
\i ./test/sql/tc033.sql
-- running tc034.sql
\i ./test/sql/tc034.sql
-- running tc035.sql
\i ./test/sql/tc035.sql
-- The db2_fdw_xa testcases (tc036, tc037, tc043 to tc046) need db2_fdw_xa
-- installed; tc046 also needs max_prepared_transactions > 0. Without them
-- those testcases are skipped with a SKIPPED line, and the rest still runs.
SELECT EXISTS (SELECT FROM pg_available_extensions WHERE name = 'db2_fdw_xa') AS xa_installed,
       current_setting('max_prepared_transactions')::int > 0 AS xa_prepared
\gset
-- running tc036.sql
\if :xa_installed
\i ./test/sql/tc036.sql
\else
\echo 'SKIPPED: db2_fdw_xa is not installed (make -C db2_fdw_xa install)'
\endif
-- running tc037.sql
\if :xa_installed
\i ./test/sql/tc037.sql
\else
\echo 'SKIPPED: db2_fdw_xa is not installed (make -C db2_fdw_xa install)'
\endif
-- running tc038.sql
\i ./test/sql/tc038.sql
-- running tc039.sql
\i ./test/sql/tc039.sql
-- running tc040.sql
\i ./test/sql/tc040.sql
-- running tc041.sql
\i ./test/sql/tc041.sql
-- running tc042.sql
\i ./test/sql/tc042.sql
-- running tc043.sql
\if :xa_installed
\i ./test/sql/tc043.sql
\else
\echo 'SKIPPED: db2_fdw_xa is not installed (make -C db2_fdw_xa install)'
\endif
-- running tc044.sql
\if :xa_installed
\i ./test/sql/tc044.sql
\else
\echo 'SKIPPED: db2_fdw_xa is not installed (make -C db2_fdw_xa install)'
\endif
-- running tc045.sql
\if :xa_installed
\i ./test/sql/tc045.sql
\else
\echo 'SKIPPED: db2_fdw_xa is not installed (make -C db2_fdw_xa install)'
\endif
-- running tc046.sql
\if :xa_installed
\if :xa_prepared
\i ./test/sql/tc046.sql
\else
\echo 'SKIPPED: max_prepared_transactions is 0 (ALTER SYSTEM SET max_prepared_transactions = 10, then restart PostgreSQL)'
\endif
\else
\echo 'SKIPPED: db2_fdw_xa is not installed (make -C db2_fdw_xa install)'
\endif
-- running tc047.sql
\i ./test/sql/tc047.sql
-- running tc048.sql
\i ./test/sql/tc048.sql
-- running tc049.sql
\i ./test/sql/tc049.sql
-- testcases ended
-- starting cleanup
\i ./test/sql/tcend.sql
-- test finished
