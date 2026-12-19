--
-- TC049: TRUNCATE of a DB2 foreign table (KB-002)
--
-- db2_fdw runs DB2's TRUNCATE ... IMMEDIATE, which must be the first
-- statement of a unit of work and cannot be undone. It is refused when it
-- would commit changes of the open transaction, inside a subtransaction and
-- on a two_phase_commit server; in a transaction block it warns that
-- ROLLBACK does not undo it.
--
-- Uses DB2INST1.EMPLOYEE_EMPTY, which is empty and is left empty.
--
\set VERBOSITY default
CREATE SCHEMA tc049;
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (EMPLOYEE_EMPTY, ORG) FROM SERVER sample INTO tc049;
ALTER FOREIGN TABLE tc049.employee_empty ALTER COLUMN empno OPTIONS (ADD key 'true');
ALTER FOREIGN TABLE tc049.org ALTER COLUMN deptnumb OPTIONS (ADD key 'true');
CREATE SERVER tc049_2pc FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE', two_phase_commit 'on');
SELECT format('CREATE USER MAPPING FOR PUBLIC SERVER tc049_2pc OPTIONS (%s)',
              string_agg(format('%I %L', split_part(o, '=', 1), substr(o, strpos(o, '=') + 1)), ', '))
  FROM pg_user_mappings, unnest(umoptions) AS o
 WHERE srvname = 'sample' AND usename = 'public'
\gexec
CREATE FOREIGN TABLE tc049.employee_empty_2pc (empno char(6) OPTIONS (key 'true'))
  SERVER tc049_2pc OPTIONS (schema 'DB2INST1', table 'EMPLOYEE_EMPTY');
CREATE FOREIGN TABLE tc049.employee_empty_2 (empno char(6) OPTIONS (key 'true'))
  SERVER sample OPTIONS (schema 'DB2INST1', table 'EMPLOYEE_EMPTY');
CREATE VIEW tc049.rows AS SELECT empno, lastname FROM tc049.employee_empty ORDER BY empno;

-- autocommit: the table is emptied (this crashed the backend before)
INSERT INTO tc049.employee_empty (empno, firstnme, lastname, edlevel) VALUES ('T49001', 'Ann', 'First', 1), ('T49002', 'Bob', 'Second', 2);
SELECT * FROM tc049.rows;
TRUNCATE tc049.employee_empty;
SELECT * FROM tc049.rows;
-- two foreign tables in one statement
INSERT INTO tc049.employee_empty (empno, firstnme, lastname, edlevel) VALUES ('T49003', 'Cid', 'Third', 3);
TRUNCATE tc049.employee_empty, tc049.employee_empty_2;
SELECT * FROM tc049.rows;

-- refused: the transaction already changed data in the same DB2 database,
-- which the TRUNCATE would commit; the change is rolled back as usual
INSERT INTO tc049.employee_empty (empno, firstnme, lastname, edlevel) VALUES ('T49004', 'Dan', 'Fourth', 4);
BEGIN;
UPDATE tc049.employee_empty SET lastname = 'Changed' WHERE empno = 'T49004';
TRUNCATE tc049.employee_empty;
ROLLBACK;
SELECT * FROM tc049.rows;
-- also when the change was made in another table of the same database
BEGIN;
UPDATE tc049.org SET location = location WHERE deptnumb = 10;
TRUNCATE tc049.employee_empty;
ROLLBACK;

-- refused inside a subtransaction
BEGIN;
SAVEPOINT s1;
TRUNCATE tc049.employee_empty;
ROLLBACK;
DO $$
BEGIN
  BEGIN
    TRUNCATE tc049.employee_empty;
  EXCEPTION WHEN active_sql_transaction THEN
    RAISE NOTICE 'refused in exception block: %', SQLERRM;
  END;
END $$;
SELECT * FROM tc049.rows;

-- refused on a two_phase_commit server
TRUNCATE tc049.employee_empty_2pc;

-- in a transaction block after reads only: allowed, with a warning, and
-- ROLLBACK does not bring the rows back
BEGIN;
SELECT count(*) FROM tc049.employee_empty;
TRUNCATE tc049.employee_empty;
SELECT count(*) FROM tc049.employee_empty;
-- later changes in the same transaction are still transactional
INSERT INTO tc049.employee_empty (empno, firstnme, lastname, edlevel) VALUES ('T49005', 'Eve', 'Fifth', 5);
ROLLBACK;
SELECT * FROM tc049.rows;

DROP SCHEMA tc049 CASCADE;
DROP SERVER tc049_2pc CASCADE;
