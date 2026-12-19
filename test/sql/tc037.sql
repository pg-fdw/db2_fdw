--
-- TC037: foreign server option two_phase_commit (2PC Phase 1)
--
-- two_phase_commit is a boolean server option (default off). db2_fdw passes
-- it to the db2_fdw_xa coordinator when it begins a remote transaction on a
-- connection (begin_transaction hook), which then xa_starts a branch (tc043).
--
-- Foreign servers with the same dbserver and user share one cached DB2
-- connection, and with it one remote transaction, so within one local
-- transaction they must agree on two_phase_commit: server tc037_on
-- (dbserver 'SAMPLE', two_phase_commit on) shares its connection with server
-- sample (dbserver 'SAMPLE', option not set = off).
--
-- Requires db2_fdw_xa to be installed. db2_fdw_xa must be loaded before the
-- first DB2 connection (it xa_opens the database first) and cannot be
-- unloaded from a backend, so the test starts and ends with \c.
--
\c
set log_min_messages=debug5;

-- validator: boolean values only, and only on the foreign server
CREATE SERVER tc037_bad FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE', two_phase_commit 'maybe');
CREATE FOREIGN TABLE tc037_bad (id integer) SERVER sample OPTIONS (table 'ORG', two_phase_commit 'on');
CREATE USER MAPPING FOR CURRENT_USER SERVER sample1 OPTIONS (user 'db2app', two_phase_commit 'on');

CREATE EXTENSION db2_fdw_xa;
SELECT db2_fdw_xa_reset_stats();

CREATE SERVER tc037_on FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE', two_phase_commit 'on');
CREATE USER MAPPING FOR PUBLIC SERVER tc037_on OPTIONS (user 'db2app', password 's2+5=%-AT1X08Qb2Ix');
SELECT srvname, srvoptions FROM pg_foreign_server WHERE srvname = 'tc037_on';
ALTER SERVER tc037_on OPTIONS (SET two_phase_commit 'yes');
ALTER SERVER tc037_on OPTIONS (SET two_phase_commit 'true');
CREATE SCHEMA tc037;
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (ORG) FROM SERVER tc037_on INTO tc037;

-- the coordinator sees the option when a remote transaction begins
SELECT db2_fdw_xa_reset_stats();
SELECT count(*) FROM tc037.org;
SELECT begin_calls, two_phase_begins FROM db2_fdw_xa_stats();
SELECT db2_fdw_xa_reset_stats();
SELECT count(*) FROM sample.org;
SELECT begin_calls, two_phase_begins FROM db2_fdw_xa_stats();

-- one transaction may use both servers' tables only if they agree
BEGIN;
SELECT count(*) FROM sample.org;
SELECT count(*) FROM tc037.org;
ROLLBACK;
BEGIN;
SELECT count(*) FROM tc037.org;
SELECT count(*) FROM sample.org;
ROLLBACK;

-- each server on its own, in separate transactions, is fine
SELECT count(*) FROM sample.org;
SELECT count(*) FROM tc037.org;

-- once they agree, they can share the transaction
ALTER SERVER tc037_on OPTIONS (SET two_phase_commit 'off');
SELECT db2_fdw_xa_reset_stats();
BEGIN;
SELECT count(*) FROM sample.org;
SELECT count(*) FROM tc037.org;
COMMIT;
SELECT begin_calls, two_phase_begins FROM db2_fdw_xa_stats();

-- cleanup
DROP EXTENSION db2_fdw_xa;
DROP SCHEMA tc037 CASCADE;
DROP USER MAPPING FOR PUBLIC SERVER tc037_on;
DROP SERVER tc037_on;
\c
set log_min_messages=debug5;
--
-- END of TC037
--
