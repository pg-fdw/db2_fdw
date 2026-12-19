--
-- TC043: XA branches through db2_fdw_xa (2PC Phase 1)
--
-- With db2_fdw_xa loaded, a remote transaction on a foreign server with
-- two_phase_commit on runs as an XA branch: xa_start when it begins, and at
-- commit xa_end + xa_commit (one-phase, since the commit guard allows writes
-- to one DB2 database only), at abort xa_end + xa_rollback. Servers with
-- two_phase_commit off keep the plain SQLEndTran commit and rollback.
--
-- DB2 only enrolls connections opened after xa_open, so the coordinator
-- xa_opens every database before db2_fdw connects to it, and refuses a branch
-- on a connection opened before it was loaded. In an XA environment DB2 also
-- refuses SQL_ATTR_CLIENT_CODEPAGE: db2_fdw then checks that the codepage
-- DB2 derived from the environment matches server_encoding.
--
-- Requires db2_fdw_xa to be installed. Loading db2_fdw_xa cannot be undone in
-- a backend, so the test starts and ends with \c.
--
\c
set log_min_messages=debug5;
\set VERBOSITY default
CREATE SCHEMA tc043;
CREATE SERVER tc043_xa FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE', two_phase_commit 'on');
SELECT format('CREATE USER MAPPING FOR PUBLIC SERVER tc043_xa OPTIONS (%s)',
              string_agg(format('%I %L', split_part(o, '=', 1), substr(o, strpos(o, '=') + 1)), ', '))
  FROM pg_user_mappings, unnest(umoptions) AS o
 WHERE srvname = 'sample' AND usename = 'public'
\gexec
-- ORG in database SAMPLE through the XA server, DATAXML in database SAMPLE1 (two_phase_commit off)
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (ORG) FROM SERVER tc043_xa INTO tc043;
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (DATAXML) FROM SERVER sample1 INTO tc043;
ALTER FOREIGN TABLE tc043.org ALTER COLUMN deptnumb OPTIONS (ADD key 'true');
ALTER FOREIGN TABLE tc043.dataxml ALTER COLUMN xmlid OPTIONS (ADD key 'true');

-- a connection opened before db2_fdw_xa was loaded cannot become a branch
SELECT count(*) FROM tc043.org;
CREATE EXTENSION db2_fdw_xa;
SELECT db2_fdw_xa_reset_stats();
SELECT count(*) FROM tc043.org;
\c
set log_min_messages=debug5;
\set VERBOSITY default

-- load db2_fdw_xa first: from now on every connection is opened after xa_open
SELECT db2_fdw_xa_reset_stats();

-- commit: xa_start, then xa_end + one-phase xa_commit
BEGIN;
UPDATE tc043.org SET location = 'TC043 commit' WHERE deptnumb = 10;
COMMIT;
SELECT location FROM tc043.org WHERE deptnumb = 10;
SELECT xa_opens, xa_starts, xa_commits, xa_rollbacks, passthroughs FROM db2_fdw_xa_stats();

-- rollback: xa_end(TMFAIL) + xa_rollback
SELECT db2_fdw_xa_reset_stats();
BEGIN;
UPDATE tc043.org SET location = 'TC043 rollbk' WHERE deptnumb = 10;
ROLLBACK;
SELECT location FROM tc043.org WHERE deptnumb = 10;
-- an error aborts the branch too
BEGIN;
UPDATE tc043.org SET location = 'TC043 error' WHERE deptnumb = 10;
SELECT 1/0;
COMMIT;
SELECT location FROM tc043.org WHERE deptnumb = 10;
-- a savepoint inside a branch
BEGIN;
UPDATE tc043.org SET location = 'TC043 sp1' WHERE deptnumb = 10;
SAVEPOINT a;
UPDATE tc043.org SET location = 'TC043 sp2' WHERE deptnumb = 15;
ROLLBACK TO a;
COMMIT;
SELECT deptnumb, location FROM tc043.org WHERE deptnumb IN (10, 15) ORDER BY deptnumb;
SELECT xa_opens, xa_starts, xa_commits, xa_rollbacks, passthroughs FROM db2_fdw_xa_stats();

-- two_phase_commit off: plain commit and rollback, though the database is xa_open'ed too
SELECT db2_fdw_xa_reset_stats();
BEGIN;
UPDATE tc043.dataxml SET trycount = trycount WHERE xmlid = 900001;
SELECT count(*) FROM tc043.org;
COMMIT;
SELECT xa_opens, xa_starts, xa_commits, xa_rollbacks, passthroughs FROM db2_fdw_xa_stats();

-- the commit guard still refuses writes to two databases
BEGIN;
UPDATE tc043.org SET location = 'TC043 guard' WHERE deptnumb = 10;
UPDATE tc043.dataxml SET trycount = trycount WHERE xmlid = 900001;
COMMIT;
SELECT location FROM tc043.org WHERE deptnumb = 10;

-- servers sample (off) and tc043_xa (on) share the connection to SAMPLE: not in one transaction
BEGIN;
SELECT count(*) FROM tc043.org;
SELECT count(*) FROM sample.org;
ROLLBACK;

-- closed connections are reopened in the same XA environment
SELECT db2_close_connections();
SELECT db2_fdw_xa_reset_stats();
UPDATE tc043.org SET location = 'New York' WHERE deptnumb = 10;
SELECT location FROM tc043.org WHERE deptnumb = 10;
SELECT xa_opens, xa_starts, xa_commits, connected_calls FROM db2_fdw_xa_stats();

-- cleanup
DROP SCHEMA tc043 CASCADE;
DROP EXTENSION db2_fdw_xa;
DROP USER MAPPING FOR PUBLIC SERVER tc043_xa;
DROP SERVER tc043_xa;
\c
set log_min_messages=debug5;
--
-- END of TC043
--
