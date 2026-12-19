--
-- TC044: two-phase commit across two DB2 databases through db2_fdw_xa (2PC Phase 2)
--
-- A transaction that modified data in two or more DB2 databases, all through
-- foreign servers with two_phase_commit on, is committed with two-phase
-- commit when db2_fdw_xa is loaded: at pre-commit the coordinator writes a
-- durable prepare log ($PGDATA/pg_db2_fdw_xact/<gtrid>) and prepares every
-- database's XA branch (xa_end + xa_prepare); after the local commit it
-- commits them (xa_commit) and removes the log. Any failure before the local
-- commit rolls everything back, also branches already prepared.
--
-- db2_fdw_xa.inject_failure = 'prepare' simulates a failed xa_prepare of the
-- second database. The 'commit' failure (branches left in doubt after the
-- local commit) is not part of the test: resolving it needs Phase 3 or a
-- manual procedure (DISTRIBUTED_TRANSACTIONS.md).
--
-- Requires db2_fdw_xa to be installed. Loading db2_fdw_xa cannot be undone in
-- a backend, so the test starts and ends with \c.
--
\c
set log_min_messages=debug5;
\set VERBOSITY default
-- load db2_fdw_xa before the first DB2 connection
CREATE EXTENSION db2_fdw_xa;
SELECT db2_fdw_xa_reset_stats();
CREATE SCHEMA tc044;
CREATE SERVER tc044_a FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE', two_phase_commit 'on');
CREATE SERVER tc044_b FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE1', two_phase_commit 'on');
SELECT format('CREATE USER MAPPING FOR PUBLIC SERVER %I OPTIONS (%s)',
              CASE srvname WHEN 'sample' THEN 'tc044_a' ELSE 'tc044_b' END,
              string_agg(format('%I %L', split_part(o, '=', 1), substr(o, strpos(o, '=') + 1)), ', '))
  FROM pg_user_mappings, unnest(umoptions) AS o
 WHERE srvname IN ('sample', 'sample1') AND usename = 'public'
 GROUP BY srvname
\gexec
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (ORG) FROM SERVER tc044_a INTO tc044;
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (DATAXML) FROM SERVER tc044_b INTO tc044;
ALTER FOREIGN TABLE tc044.org ALTER COLUMN deptnumb OPTIONS (ADD key 'true');
ALTER FOREIGN TABLE tc044.dataxml ALTER COLUMN xmlid OPTIONS (ADD key 'true');
CREATE TABLE tc044.loc (t text);
-- original value as an SQL literal (a subquery in SET fails, KNOWN_BUGS.md KB-003)
SELECT coalesce(trycount::text, 'NULL') AS orig_trycount FROM tc044.dataxml WHERE xmlid = 900001 \gset

-- both databases written: prepared and committed together with the local insert
SELECT db2_fdw_xa_reset_stats();
BEGIN;
UPDATE tc044.org SET location = 'TC044 commit' WHERE deptnumb = 10;
UPDATE tc044.dataxml SET trycount = 4401 WHERE xmlid = 900001;
INSERT INTO tc044.loc VALUES ('commit');
COMMIT;
SELECT xa_prepares, xa_commits, xa_rollbacks FROM db2_fdw_xa_stats();
SELECT count(*) AS prepare_logs FROM pg_ls_dir('pg_db2_fdw_xact', true, false);
SELECT location FROM tc044.org WHERE deptnumb = 10;
SELECT trycount FROM tc044.dataxml WHERE xmlid = 900001;

-- rollback, and an error: neither database changes
SELECT db2_fdw_xa_reset_stats();
BEGIN;
UPDATE tc044.org SET location = 'TC044 rollbk' WHERE deptnumb = 10;
UPDATE tc044.dataxml SET trycount = 4402 WHERE xmlid = 900001;
ROLLBACK;
BEGIN;
UPDATE tc044.org SET location = 'TC044 error' WHERE deptnumb = 10;
UPDATE tc044.dataxml SET trycount = 4403 WHERE xmlid = 900001;
SELECT 1/0;
COMMIT;
SELECT xa_prepares, xa_commits, xa_rollbacks FROM db2_fdw_xa_stats();
SELECT location FROM tc044.org WHERE deptnumb = 10;
SELECT trycount FROM tc044.dataxml WHERE xmlid = 900001;

-- a failed prepare: the database prepared first is rolled back too
SELECT db2_fdw_xa_reset_stats();
SET db2_fdw_xa.inject_failure = 'prepare';
BEGIN;
UPDATE tc044.org SET location = 'TC044 prepare' WHERE deptnumb = 10;
UPDATE tc044.dataxml SET trycount = 4404 WHERE xmlid = 900001;
INSERT INTO tc044.loc VALUES ('prepare');
COMMIT;
RESET db2_fdw_xa.inject_failure;
SELECT xa_prepares, xa_commits, xa_rollbacks FROM db2_fdw_xa_stats();
SELECT count(*) AS prepare_logs FROM pg_ls_dir('pg_db2_fdw_xact', true, false);
SELECT location FROM tc044.org WHERE deptnumb = 10;
SELECT trycount FROM tc044.dataxml WHERE xmlid = 900001;

-- one database written, the other read: one-phase commit, no prepare
SELECT db2_fdw_xa_reset_stats();
BEGIN;
UPDATE tc044.org SET location = 'New York' WHERE deptnumb = 10;
SELECT count(*) FROM tc044.dataxml;
COMMIT;
SELECT xa_prepares, xa_commits, xa_rollbacks FROM db2_fdw_xa_stats();

-- restore DATAXML together with a second two-phase commit
BEGIN;
UPDATE tc044.org SET location = 'New York' WHERE deptnumb = 10;
UPDATE tc044.dataxml SET trycount = :orig_trycount WHERE xmlid = 900001;
COMMIT;
SELECT location FROM tc044.org WHERE deptnumb = 10;
SELECT trycount IS NOT DISTINCT FROM :orig_trycount AS restored FROM tc044.dataxml WHERE xmlid = 900001;
SELECT * FROM tc044.loc;

-- cleanup
DROP SCHEMA tc044 CASCADE;
DROP EXTENSION db2_fdw_xa;
DROP USER MAPPING FOR PUBLIC SERVER tc044_a;
DROP USER MAPPING FOR PUBLIC SERVER tc044_b;
DROP SERVER tc044_a;
DROP SERVER tc044_b;
\c
set log_min_messages=debug5;
--
-- END of TC044
--
