--
-- TC036: one transaction writing through two DB2 connections,
--        without and with the db2_fdw_xa companion extension (2PC Phase 0)
--
-- db2_fdw caches connections by (dbserver, user), comparing dbserver
-- case-sensitively, while DB2 resolves the database alias case-insensitively.
-- So server sample (dbserver 'SAMPLE') and the test's own server sample_xa
-- (dbserver 'sample') give two separate DB2 connections to the same SAMPLE
-- database without a second DB2 instance. Each connection updates a different
-- table (ORG via sample, DEPARTMENT via sample_xa), so they never wait on
-- each other's locks.
--
-- Phase 0 of DISTRIBUTED_TRANSACTIONS.md: db2_fdw_xa only registers itself and
-- passes every connection back for db2_fdw's own one-phase commit, so commit
-- and rollback must behave identically with and without it. The only visible
-- difference is db2_fdw_xa_stats(), which proves db2_fdw consulted the
-- coordinator once per connection with an open remote transaction at commit
-- and abort, and on every connect and disconnect (ABI 1.1 hooks).
--
-- Requires db2_fdw_xa to be installed (make -C db2_fdw_xa install).
-- Loading db2_fdw_xa cannot be undone in a backend, so the test ends with \c
-- to give any following testcase a backend without the companion.
--
CREATE SERVER sample_xa FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'sample');
CREATE USER MAPPING FOR PUBLIC SERVER sample_xa OPTIONS (user 'db2app', password 's2+5=%-AT1X08Qb2Ix');
CREATE SCHEMA tc036;
-- DEPARTMENT's primary key DEPTNO is imported with key 'true'
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (DEPARTMENT) FROM SERVER sample_xa INTO tc036;
-- ORG has no primary key in DB2; tc006 marked DEPTNUMB as key
ALTER FOREIGN TABLE sample.org
  ALTER COLUMN deptnumb OPTIONS (SET key 'true');

-- baseline (ORG.LOCATION is VARCHAR(13), so ORG markers stay short)
SELECT deptnumb, location FROM sample.org WHERE deptnumb = 10;
SELECT deptno, deptname FROM tc036.department WHERE deptno = 'A00';
SELECT location AS org_loc FROM sample.org WHERE deptnumb = 10 \gset
SELECT deptname AS dept_name FROM tc036.department WHERE deptno = 'A00' \gset

--
-- Part 1: db2_fdw_xa not loaded
--
-- commit across both connections
BEGIN;
UPDATE sample.org       SET location = 'TC036 commit' WHERE deptnumb = 10;
UPDATE tc036.department SET deptname = 'TC036 commit' WHERE deptno = 'A00';
COMMIT;
SELECT deptnumb, location FROM sample.org WHERE deptnumb = 10;
SELECT deptno, deptname FROM tc036.department WHERE deptno = 'A00';

-- rollback across both connections
BEGIN;
UPDATE sample.org       SET location = 'TC036 rollbk' WHERE deptnumb = 10;
UPDATE tc036.department SET deptname = 'TC036 rollback' WHERE deptno = 'A00';
ROLLBACK;
SELECT deptnumb, location FROM sample.org WHERE deptnumb = 10;
SELECT deptno, deptname FROM tc036.department WHERE deptno = 'A00';

-- revert to baseline
BEGIN;
UPDATE sample.org       SET location = :'org_loc'   WHERE deptnumb = 10;
UPDATE tc036.department SET deptname = :'dept_name' WHERE deptno = 'A00';
COMMIT;

--
-- Part 2: db2_fdw_xa loaded (calling its function loads the library)
--
-- install the oldest version and update it, to exercise the upgrade scripts
CREATE EXTENSION db2_fdw_xa VERSION '0.1.0';
ALTER EXTENSION db2_fdw_xa UPDATE;
SELECT extversion FROM pg_extension WHERE extname = 'db2_fdw_xa';
SELECT db2_fdw_xa_reset_stats();
SELECT * FROM db2_fdw_xa_stats();

-- commit across both connections: coordinator consulted for both, both passed through
BEGIN;
UPDATE sample.org       SET location = 'TC036 xa cmt' WHERE deptnumb = 10;
UPDATE tc036.department SET deptname = 'TC036 xa commit' WHERE deptno = 'A00';
COMMIT;
SELECT * FROM db2_fdw_xa_stats();
SELECT deptnumb, location FROM sample.org WHERE deptnumb = 10;
SELECT deptno, deptname FROM tc036.department WHERE deptno = 'A00';

-- rollback across both connections: abort_branch consulted for both, both passed through
SELECT db2_fdw_xa_reset_stats();
BEGIN;
UPDATE sample.org       SET location = 'TC036 xa rbk' WHERE deptnumb = 10;
UPDATE tc036.department SET deptname = 'TC036 xa rollback' WHERE deptno = 'A00';
ROLLBACK;
SELECT * FROM db2_fdw_xa_stats();
SELECT deptnumb, location FROM sample.org WHERE deptnumb = 10;
SELECT deptno, deptname FROM tc036.department WHERE deptno = 'A00';

-- a transaction touching no DB2 table must not reach the coordinator
SELECT db2_fdw_xa_reset_stats();
BEGIN;
SELECT 1 AS local_only;
COMMIT;
SELECT * FROM db2_fdw_xa_stats();

-- connections closed and opened while the coordinator is loaded go through
-- disconnected, before_connect and connected (one per cached connection)
SELECT db2_fdw_xa_reset_stats();
SELECT db2_close_connections();
SELECT disconnected_calls > 0 AS closed_through_coordinator FROM db2_fdw_xa_stats();
SELECT db2_fdw_xa_reset_stats();

-- revert to baseline, over two new connections
BEGIN;
UPDATE sample.org       SET location = :'org_loc'   WHERE deptnumb = 10;
UPDATE tc036.department SET deptname = :'dept_name' WHERE deptno = 'A00';
COMMIT;
SELECT * FROM db2_fdw_xa_stats();
SELECT deptnumb, location FROM sample.org WHERE deptnumb = 10;
SELECT deptno, deptname FROM tc036.department WHERE deptno = 'A00';

-- cleanup
DROP EXTENSION db2_fdw_xa;
DROP SCHEMA tc036 CASCADE;
DROP USER MAPPING FOR PUBLIC SERVER sample_xa;
DROP SERVER sample_xa;
\c
set log_min_messages=debug5;
--
-- END of TC036
--
