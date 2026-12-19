--
-- TC047: parameters in remote queries (KB-003)
--
-- A remote query gets a "?" marker for every value known only at execution
-- time: a subquery result (InitPlan) or a $n of a generic plan. The values
-- are bound in the order of the markers, for SELECT and for a pushed-down
-- UPDATE/DELETE ("Foreign Update"/"Foreign Delete" in EXPLAIN).
--
\set VERBOSITY default
CREATE SCHEMA tc047;
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (ORG) FROM SERVER sample INTO tc047;
ALTER FOREIGN TABLE tc047.org ALTER COLUMN deptnumb OPTIONS (ADD key 'true');
CREATE TABLE tc047.v (n integer, s varchar(13));
INSERT INTO tc047.v VALUES (20, 'TC047 sub');

-- SELECT with parameters of a generic plan
SET plan_cache_mode = force_generic_plan;
PREPARE tc047_s1(int) AS SELECT deptnumb FROM tc047.org WHERE deptnumb = $1;
EXECUTE tc047_s1(10);
-- two parameters of different types (string and number)
PREPARE tc047_s2(varchar, int) AS SELECT deptnumb, location FROM tc047.org WHERE location = $1 AND deptnumb = $2;
EXECUTE tc047_s2('Boston', 15);
EXECUTE tc047_s2('Boston', 10);
-- the same parameter twice, and numeric / bigint
PREPARE tc047_s3(int) AS SELECT deptnumb FROM tc047.org WHERE deptnumb = $1 OR manager = $1 ORDER BY 1;
EXECUTE tc047_s3(10);
PREPARE tc047_s4(numeric, bigint) AS SELECT deptnumb FROM tc047.org WHERE deptnumb = $1 OR manager = $2 ORDER BY 1;
EXECUTE tc047_s4(51, 290);
-- a "?" in a string literal is no marker
PREPARE tc047_s5(int) AS SELECT deptnumb FROM tc047.org WHERE location <> 'what?' AND deptnumb < $1 ORDER BY 1;
EXECUTE tc047_s5(20);
-- a subquery value
SELECT deptnumb FROM tc047.org WHERE deptnumb = (SELECT n FROM tc047.v);

-- pushed-down UPDATE with a subquery value in SET and in WHERE
-- (only the plan line that matters: InitPlan labels differ between versions)
DO $$
DECLARE
  l text;
BEGIN
  FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) UPDATE tc047.org SET location = (SELECT s FROM tc047.v) WHERE deptnumb = (SELECT n FROM tc047.v)' LOOP
    IF l LIKE '%Foreign Update%' THEN
      RAISE NOTICE '%', btrim(l);
    END IF;
  END LOOP;
END;
$$;
UPDATE tc047.org SET location = (SELECT s FROM tc047.v) WHERE deptnumb = (SELECT n FROM tc047.v);
SELECT location FROM tc047.org WHERE deptnumb = 20;
-- pushed-down UPDATE and DELETE with parameters of a generic plan
PREPARE tc047_u(varchar, int) AS UPDATE tc047.org SET location = $1 WHERE deptnumb = $2;
EXPLAIN (COSTS OFF) EXECUTE tc047_u('Washington', 20);
EXECUTE tc047_u('Washington', 20);
SELECT location FROM tc047.org WHERE deptnumb = 20;
PREPARE tc047_d(int) AS DELETE FROM tc047.org WHERE deptnumb = $1 + 1000;
EXPLAIN (COSTS OFF) EXECUTE tc047_d(20);
EXECUTE tc047_d(20);
-- with RETURNING
UPDATE tc047.org SET location = location WHERE deptnumb = (SELECT n FROM tc047.v) RETURNING deptnumb, location;
RESET plan_cache_mode;

-- PL/pgSQL switches to a generic plan after five executions
CREATE FUNCTION tc047.relocate(d int, l varchar) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  UPDATE tc047.org SET location = l WHERE deptnumb = d;
END;
$$;
SELECT tc047.relocate(20, 'TC047 ' || i) FROM generate_series(1, 7) AS i;
SELECT location FROM tc047.org WHERE deptnumb = 20;
SELECT tc047.relocate(20, 'Washington');
SELECT deptnumb, location FROM tc047.org ORDER BY deptnumb;

-- cleanup
DEALLOCATE ALL;
DROP SCHEMA tc047 CASCADE;
--
-- END of TC047
--
