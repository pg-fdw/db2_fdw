--
-- TC045: in-doubt resolution of db2_fdw_xa (2PC Phase 3)
--
-- A two-phase commit whose branches stay prepared in DB2 after the local
-- transaction ended keeps its prepare log ($PGDATA/pg_db2_fdw_xact).
-- db2_fdw_xa_in_doubt() lists such logs with the outcome of their local
-- transaction, and the resolver (a background worker per database, started
-- here by db2_fdw_xa_resolve_now(); with db2_fdw_xa in
-- shared_preload_libraries also at server start and periodically) finishes
-- the branches accordingly: commit if the local transaction committed,
-- rollback otherwise, then removes the log.
--
-- db2_fdw_xa.inject_failure leaves branches in doubt without a crash:
-- 'commit' after a local commit, 'abort_after_prepare' after a local abort.
-- Crashes (backend killed between the phases) were verified by hand, see
-- DISTRIBUTED_TRANSACTIONS.md.
--
-- Requires db2_fdw_xa to be installed and a free background worker slot.
-- Loading db2_fdw_xa cannot be undone in a backend, so the test starts and
-- ends with \c.
--
\c
set log_min_messages=debug5;
\set VERBOSITY default
-- load db2_fdw_xa before the first DB2 connection
CREATE EXTENSION db2_fdw_xa;
SELECT db2_fdw_xa_reset_stats();
CREATE SCHEMA tc045;
CREATE SERVER tc045_a FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE', two_phase_commit 'on');
CREATE SERVER tc045_b FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE1', two_phase_commit 'on');
SELECT format('CREATE USER MAPPING FOR PUBLIC SERVER %I OPTIONS (%s)',
              CASE srvname WHEN 'sample' THEN 'tc045_a' ELSE 'tc045_b' END,
              string_agg(format('%I %L', split_part(o, '=', 1), substr(o, strpos(o, '=') + 1)), ', '))
  FROM pg_user_mappings, unnest(umoptions) AS o
 WHERE srvname IN ('sample', 'sample1') AND usename = 'public'
 GROUP BY srvname
\gexec
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (ORG) FROM SERVER tc045_a INTO tc045;
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (DATAXML) FROM SERVER tc045_b INTO tc045;
ALTER FOREIGN TABLE tc045.org ALTER COLUMN deptnumb OPTIONS (ADD key 'true');
ALTER FOREIGN TABLE tc045.dataxml ALTER COLUMN xmlid OPTIONS (ADD key 'true');
-- original value as an SQL literal (a subquery in SET fails, KNOWN_BUGS.md KB-003)
SELECT coalesce(trycount::text, 'NULL') AS orig_trycount FROM tc045.dataxml WHERE xmlid = 900001 \gset

-- nothing in doubt
SELECT count(*) AS in_doubt FROM db2_fdw_xa_in_doubt();
SELECT db2_fdw_xa_resolve_now() AS left_in_doubt;

-- committed locally, branches left prepared: the resolver commits them
SET db2_fdw_xa.inject_failure = 'commit';
BEGIN;
UPDATE tc045.org SET location = 'TC045 commit' WHERE deptnumb = 10;
UPDATE tc045.dataxml SET trycount = 4501 WHERE xmlid = 900001;
-- terse: the details name the prepare log, whose gtrid differs on every run
\set VERBOSITY terse
COMMIT;
\set VERBOSITY default
RESET db2_fdw_xa.inject_failure;
SELECT status, database, role, branches FROM db2_fdw_xa_in_doubt();
-- readers are not blocked, they see the values before the transaction
SELECT location FROM tc045.org WHERE deptnumb = 10;
SELECT db2_fdw_xa_resolve_now() AS left_in_doubt;
SELECT count(*) AS in_doubt FROM db2_fdw_xa_in_doubt();
SELECT location FROM tc045.org WHERE deptnumb = 10;
SELECT trycount FROM tc045.dataxml WHERE xmlid = 900001;

-- aborted locally after every branch was prepared, branches left prepared:
-- the resolver rolls them back
SET db2_fdw_xa.inject_failure = 'abort_after_prepare';
BEGIN;
UPDATE tc045.org SET location = 'TC045 abort' WHERE deptnumb = 10;
UPDATE tc045.dataxml SET trycount = 4502 WHERE xmlid = 900001;
-- terse: the details name the prepare log, whose gtrid differs on every run
\set VERBOSITY terse
COMMIT;
\set VERBOSITY default
RESET db2_fdw_xa.inject_failure;
SELECT status, database, role, branches FROM db2_fdw_xa_in_doubt();
SELECT db2_fdw_xa_resolve_now() AS left_in_doubt;
SELECT count(*) AS in_doubt FROM db2_fdw_xa_in_doubt();
SELECT location FROM tc045.org WHERE deptnumb = 10;
SELECT trycount FROM tc045.dataxml WHERE xmlid = 900001;

-- the manual override only removes logs, and only by gtrid
SELECT db2_fdw_xa_forget('pg-0000000000000000-0-0-0');
SELECT db2_fdw_xa_forget('../postgresql.conf');
-- db2_fdw_xa.enabled is fixed for the session
SET db2_fdw_xa.enabled = off;

-- restore
BEGIN;
UPDATE tc045.org SET location = 'New York' WHERE deptnumb = 10;
UPDATE tc045.dataxml SET trycount = :orig_trycount WHERE xmlid = 900001;
COMMIT;
SELECT location FROM tc045.org WHERE deptnumb = 10;
SELECT trycount IS NOT DISTINCT FROM :orig_trycount AS restored FROM tc045.dataxml WHERE xmlid = 900001;
SELECT count(*) AS in_doubt FROM db2_fdw_xa_in_doubt();

-- cleanup
DROP SCHEMA tc045 CASCADE;
DROP EXTENSION db2_fdw_xa;
DROP USER MAPPING FOR PUBLIC SERVER tc045_a;
DROP USER MAPPING FOR PUBLIC SERVER tc045_b;
DROP SERVER tc045_a;
DROP SERVER tc045_b;
\c
set log_min_messages=debug5;
--
-- END of TC045
--
