--
-- TC038: JWT token must survive into pushed-down joins
--
-- The planner state of a pushed-down join was copied from the outer
-- relation's state field by field, without jwt_token. With a JWT user
-- mapping the join then connected through the user/password path, without
-- the token. The same field was missing in the copy db2PlanForeignModify
-- serializes for INSERT/UPDATE/DELETE.
--
-- The dev DB2 server does not accept JWT tokens, so the token here is
-- deliberately invalid and every connection attempt fails. What matters is
-- *how* it fails: with the token, DB2 rejects the token ("cannot
-- authenticate with JWT token"); without it, the user/password path fails
-- with SQL30082N reason 3 (PASSWORD MISSING). The join must fail like the
-- plain scan. (The modify paths cannot be observed this way: planning the
-- target table already connects with the token and fails first.)
--
-- The foreign tables are declared with full column options, so planning
-- does not need a connection to describe them.
--
\set VERBOSITY terse
CREATE SERVER tc038_jwt FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE');
CREATE USER MAPPING FOR PUBLIC SERVER tc038_jwt OPTIONS (jwt_token 'invalid.jwt.token');
CREATE SCHEMA tc038;
CREATE FOREIGN TABLE tc038.org (
  deptnumb smallint              OPTIONS (db2type '5',  db2size '5',  db2bytes '2',  db2chars '5', db2scale '0', db2null '0', db2ccsid '0'),
  deptname character varying(14) OPTIONS (db2type '12', db2size '14', db2bytes '14', db2chars '0', db2scale '0', db2null '1', db2ccsid '1208'),
  manager  smallint              OPTIONS (db2type '5',  db2size '5',  db2bytes '2',  db2chars '5', db2scale '0', db2null '1', db2ccsid '0'),
  division character varying(10) OPTIONS (db2type '12', db2size '10', db2bytes '10', db2chars '0', db2scale '0', db2null '1', db2ccsid '1208'),
  location character varying(13) OPTIONS (db2type '12', db2size '13', db2bytes '13', db2chars '0', db2scale '0', db2null '1', db2ccsid '1208')
) SERVER tc038_jwt OPTIONS (schema 'DB2INST1', table 'ORG');

-- plain scan: the token is used
SELECT deptnumb FROM tc038.org;
-- pushed-down join: the token must be used as well
SELECT a.deptnumb FROM tc038.org a JOIN tc038.org b ON a.deptnumb = b.deptnumb;
EXPLAIN (COSTS OFF) SELECT a.deptnumb FROM tc038.org a JOIN tc038.org b ON a.deptnumb = b.deptnumb;

-- cleanup
DROP SCHEMA tc038 CASCADE;
DROP USER MAPPING FOR PUBLIC SERVER tc038_jwt;
DROP SERVER tc038_jwt;
\set VERBOSITY default
--
-- END of TC038
--
