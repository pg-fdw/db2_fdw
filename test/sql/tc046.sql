--
-- TC046: PREPARE TRANSACTION with db2_fdw_xa (2PC Phase 4)
--
-- PREPARE TRANSACTION prepares the XA branch of every DB2 database the
-- transaction modified (also a single one) and logs it like a two-phase
-- commit; the branches stay prepared until COMMIT PREPARED or ROLLBACK
-- PREPARED decides the local transaction. In a session that has db2_fdw_xa
-- loaded, those commands run the in-doubt resolver for the database right
-- away; elsewhere db2_fdw_xa_resolve_now() (or the periodic pass with
-- db2_fdw_xa in shared_preload_libraries) finishes them.
--
-- Requires max_prepared_transactions > 0, db2_fdw_xa to be installed and a
-- free background worker slot. Loading db2_fdw_xa cannot be undone in a
-- backend, so the test starts and ends with \c.
--
\c
set log_min_messages=debug5;
\set VERBOSITY default
-- load db2_fdw_xa before the first DB2 connection
CREATE EXTENSION db2_fdw_xa;
SELECT db2_fdw_xa_reset_stats();
CREATE SCHEMA tc046;
CREATE TABLE tc046.local (id integer, note text);
CREATE SERVER tc046_a FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE', two_phase_commit 'on');
CREATE SERVER tc046_b FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE1', two_phase_commit 'on');
CREATE SERVER tc046_off FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE');
SELECT format('CREATE USER MAPPING FOR PUBLIC SERVER %I OPTIONS (%s)', s.name,
              string_agg(format('%I %L', split_part(o, '=', 1), substr(o, strpos(o, '=') + 1)), ', '))
  FROM pg_user_mappings, unnest(umoptions) AS o,
       (VALUES ('tc046_a', 'sample'), ('tc046_b', 'sample1'), ('tc046_off', 'sample')) AS s(name, source)
 WHERE srvname = s.source AND usename = 'public'
 GROUP BY s.name
\gexec
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (ORG) FROM SERVER tc046_a INTO tc046;
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (DATAXML) FROM SERVER tc046_b INTO tc046;
CREATE FOREIGN TABLE tc046.org_off (deptnumb smallint OPTIONS (key 'true'), location varchar(13))
  SERVER tc046_off OPTIONS (schema 'DB2INST1', table 'ORG');
ALTER FOREIGN TABLE tc046.org ALTER COLUMN deptnumb OPTIONS (ADD key 'true');
ALTER FOREIGN TABLE tc046.dataxml ALTER COLUMN xmlid OPTIONS (ADD key 'true');
-- original value as an SQL literal (a subquery in SET fails, KNOWN_BUGS.md KB-003)
SELECT coalesce(trycount::text, 'NULL') AS orig_trycount FROM tc046.dataxml WHERE xmlid = 900001 \gset
SELECT location FROM tc046.org_off WHERE deptnumb = 10;

-- the session has DB2 connections, the transaction does not use them
BEGIN;
INSERT INTO tc046.local VALUES (1, 'local only');
PREPARE TRANSACTION 'tc046_local';
COMMIT PREPARED 'tc046_local';

-- DB2 only read: committed at PREPARE TRANSACTION, nothing to log
BEGIN;
SELECT location FROM tc046.org WHERE deptnumb = 10;
SELECT trycount IS NOT DISTINCT FROM :orig_trycount AS unchanged FROM tc046.dataxml WHERE xmlid = 900001;
INSERT INTO tc046.local VALUES (2, 'read only');
PREPARE TRANSACTION 'tc046_read';
SELECT count(*) AS in_doubt FROM db2_fdw_xa_in_doubt();
COMMIT PREPARED 'tc046_read';
-- also through a server with two_phase_commit off
BEGIN;
SELECT location FROM tc046.org_off WHERE deptnumb = 10;
PREPARE TRANSACTION 'tc046_read_off';
COMMIT PREPARED 'tc046_read_off';

-- two databases, then COMMIT PREPARED
BEGIN;
UPDATE tc046.org SET location = 'TC046 commit' WHERE deptnumb = 10;
UPDATE tc046.dataxml SET trycount = 4601 WHERE xmlid = 900001;
INSERT INTO tc046.local VALUES (3, 'two databases');
PREPARE TRANSACTION 'tc046_commit';
SELECT status, database, role, branches, prepared_gid FROM db2_fdw_xa_in_doubt();
-- the resolver leaves a prepared transaction alone
SELECT db2_fdw_xa_resolve_now() AS left_in_doubt;
-- readers are not blocked, they see the values before the transaction
SELECT location FROM tc046.org WHERE deptnumb = 10;
COMMIT PREPARED 'tc046_commit';
SELECT count(*) AS in_doubt FROM db2_fdw_xa_in_doubt();
SELECT location FROM tc046.org WHERE deptnumb = 10;
SELECT trycount FROM tc046.dataxml WHERE xmlid = 900001;

-- one database, then ROLLBACK PREPARED
BEGIN;
UPDATE tc046.org SET location = 'TC046 rollbk' WHERE deptnumb = 10;
PREPARE TRANSACTION 'tc046_rollback';
SELECT status, branches, prepared_gid FROM db2_fdw_xa_in_doubt();
ROLLBACK PREPARED 'tc046_rollback';
SELECT count(*) AS in_doubt FROM db2_fdw_xa_in_doubt();
SELECT location FROM tc046.org WHERE deptnumb = 10;

-- PREPARE TRANSACTION fails after the branches were prepared: rolled back
BEGIN;
INSERT INTO tc046.local VALUES (4, 'gid in use');
PREPARE TRANSACTION 'tc046_dup';
BEGIN;
UPDATE tc046.org SET location = 'TC046 dup' WHERE deptnumb = 10;
UPDATE tc046.dataxml SET trycount = 4602 WHERE xmlid = 900001;
PREPARE TRANSACTION 'tc046_dup';
ROLLBACK PREPARED 'tc046_dup';
SELECT count(*) AS in_doubt FROM db2_fdw_xa_in_doubt();
SELECT location FROM tc046.org WHERE deptnumb = 10;
SELECT trycount FROM tc046.dataxml WHERE xmlid = 900001;

-- modified through a server with two_phase_commit off: refused
BEGIN;
UPDATE tc046.org_off SET location = 'TC046 off' WHERE deptnumb = 10;
PREPARE TRANSACTION 'tc046_off';
SELECT location FROM tc046.org WHERE deptnumb = 10;

SELECT xa_prepares FROM db2_fdw_xa_stats();

-- COMMIT PREPARED in a session without db2_fdw_xa loaded leaves the
-- branches prepared, db2_fdw_xa_resolve_now() then commits them
BEGIN;
UPDATE tc046.org SET location = 'TC046 later' WHERE deptnumb = 10;
UPDATE tc046.dataxml SET trycount = 4603 WHERE xmlid = 900001;
PREPARE TRANSACTION 'tc046_later';
\c
set log_min_messages=debug5;
COMMIT PREPARED 'tc046_later';
SELECT status, branches, prepared_gid FROM db2_fdw_xa_in_doubt();
SELECT db2_fdw_xa_resolve_now() AS left_in_doubt;
SELECT location FROM tc046.org WHERE deptnumb = 10;
SELECT trycount FROM tc046.dataxml WHERE xmlid = 900001;
SELECT id, note FROM tc046.local ORDER BY id;

-- restore
BEGIN;
UPDATE tc046.org SET location = 'New York' WHERE deptnumb = 10;
UPDATE tc046.dataxml SET trycount = :orig_trycount WHERE xmlid = 900001;
COMMIT;
SELECT location FROM tc046.org WHERE deptnumb = 10;
SELECT trycount IS NOT DISTINCT FROM :orig_trycount AS restored FROM tc046.dataxml WHERE xmlid = 900001;
SELECT count(*) AS in_doubt FROM db2_fdw_xa_in_doubt();
SELECT count(*) AS prepared FROM pg_prepared_xacts WHERE gid LIKE 'tc046%';

-- cleanup
DROP SCHEMA tc046 CASCADE;
DROP EXTENSION db2_fdw_xa;
DROP USER MAPPING FOR PUBLIC SERVER tc046_a;
DROP USER MAPPING FOR PUBLIC SERVER tc046_b;
DROP USER MAPPING FOR PUBLIC SERVER tc046_off;
DROP SERVER tc046_a;
DROP SERVER tc046_b;
DROP SERVER tc046_off;
\c
set log_min_messages=debug5;
--
-- END of TC046
--
