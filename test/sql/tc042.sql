--
-- TC042: commit guard for transactions that write to two or more DB2 databases
--
-- Every DB2 connection commits on its own, so a transaction that modified
-- data in two DB2 databases could end up committed in one and rolled back in
-- the other. Until db2_fdw_xa commits such transactions with two-phase
-- commit, db2_fdw refuses to commit them: an ERROR before any connection
-- commits, so the local transaction aborts and every connection rolls back.
-- Reading from any number of databases while writing to at most one is
-- unaffected, and so is writing to one database through several connections
-- (foreign servers whose dbserver differs only in case, or other users).
-- Also: db2_close_connections() refuses while the current transaction uses a
-- DB2 connection, checked per connection.
--
\set VERBOSITY default
CREATE SCHEMA tc042;
-- ORG in database SAMPLE and DATAXML in database SAMPLE1, both with a key for UPDATE
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (ORG) FROM SERVER sample INTO tc042;
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (DATAXML) FROM SERVER sample1 INTO tc042;
ALTER FOREIGN TABLE tc042.org ALTER COLUMN deptnumb OPTIONS (ADD key 'true');
ALTER FOREIGN TABLE tc042.dataxml ALTER COLUMN xmlid OPTIONS (ADD key 'true');
-- a second foreign server for database SAMPLE, spelled in lower case, with the mapping of server sample
CREATE SERVER tc042_lc FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'sample');
SELECT format('CREATE USER MAPPING FOR PUBLIC SERVER tc042_lc OPTIONS (%s)',
              string_agg(format('%I %L', split_part(o, '=', 1), substr(o, strpos(o, '=') + 1)), ', '))
  FROM pg_user_mappings, unnest(umoptions) AS o
 WHERE srvname = 'sample' AND usename = 'public'
\gexec
CREATE FOREIGN TABLE tc042.department_lc (deptno character(3) OPTIONS (key 'true'), location character(16))
  SERVER tc042_lc OPTIONS (schema 'DB2INST1', table 'DEPARTMENT');

-- writes to SAMPLE and SAMPLE1: refused, and both are rolled back
BEGIN;
UPDATE tc042.org SET location = 'TC042 A' WHERE deptnumb = 10;
UPDATE tc042.dataxml SET trycount = trycount WHERE xmlid = 900001;
COMMIT;
SELECT location FROM tc042.org WHERE deptnumb = 10;
-- the same through INSERT
BEGIN;
INSERT INTO tc042.org (deptnumb, deptname) VALUES (98, 'TC042 insert');
UPDATE tc042.dataxml SET trycount = trycount WHERE xmlid = 900001;
COMMIT;
SELECT count(*) FROM tc042.org WHERE deptnumb = 98;
-- a write rolled back to a savepoint still counts
BEGIN;
UPDATE tc042.org SET location = 'TC042 sp' WHERE deptnumb = 10;
SAVEPOINT s;
UPDATE tc042.dataxml SET trycount = trycount WHERE xmlid = 900001;
ROLLBACK TO s;
COMMIT;
SELECT location FROM tc042.org WHERE deptnumb = 10;

-- write to SAMPLE, read from SAMPLE1: commits
BEGIN;
UPDATE tc042.org SET location = 'TC042 B' WHERE deptnumb = 10;
SELECT count(*) FROM tc042.dataxml;
COMMIT;
SELECT location FROM tc042.org WHERE deptnumb = 10;
-- writes to SAMPLE through two connections (dbserver 'SAMPLE' and 'sample'): one database, commits
BEGIN;
UPDATE tc042.org SET location = 'TC042 C' WHERE deptnumb = 10;
UPDATE tc042.department_lc SET location = location WHERE deptno = 'A00';
COMMIT;
SELECT location FROM tc042.org WHERE deptnumb = 10;
-- separate transactions: fine; the guard is reset after a refused transaction
UPDATE tc042.org SET location = 'New York' WHERE deptnumb = 10;
UPDATE tc042.dataxml SET trycount = trycount WHERE xmlid = 900001;
SELECT location FROM tc042.org WHERE deptnumb = 10;

-- the hint names what is missing
ALTER SERVER sample OPTIONS (ADD two_phase_commit 'on');
BEGIN;
UPDATE tc042.org SET location = 'TC042 D' WHERE deptnumb = 10;
UPDATE tc042.dataxml SET trycount = trycount WHERE xmlid = 900001;
COMMIT;
ALTER SERVER sample1 OPTIONS (ADD two_phase_commit 'on');
BEGIN;
UPDATE tc042.org SET location = 'TC042 D' WHERE deptnumb = 10;
UPDATE tc042.dataxml SET trycount = trycount WHERE xmlid = 900001;
COMMIT;
CREATE EXTENSION db2_fdw_xa;
-- reconnect, so db2_fdw_xa enrolls the connections
SELECT db2_close_connections();
SELECT db2_fdw_xa_reset_stats();
BEGIN;
UPDATE tc042.org SET location = 'TC042 D' WHERE deptnumb = 10;
UPDATE tc042.dataxml SET trycount = trycount WHERE xmlid = 900001;
COMMIT;
-- refused before the coordinator was asked to commit anything
SELECT pre_commit_calls FROM db2_fdw_xa_stats();
DROP EXTENSION db2_fdw_xa;
ALTER SERVER sample OPTIONS (DROP two_phase_commit);
ALTER SERVER sample1 OPTIONS (DROP two_phase_commit);
SELECT location FROM tc042.org WHERE deptnumb = 10;

-- db2_close_connections() while the transaction uses a connection, even read-only
BEGIN;
SELECT count(*) FROM tc042.org;
SELECT db2_close_connections();
ROLLBACK;
SELECT db2_close_connections();

-- cleanup
DROP SCHEMA tc042 CASCADE;
DROP USER MAPPING FOR PUBLIC SERVER tc042_lc;
DROP SERVER tc042_lc;
-- db2_fdw_xa was loaded above, which cannot be undone in a backend
\c
set log_min_messages=debug5;
--
-- END of TC042
--
