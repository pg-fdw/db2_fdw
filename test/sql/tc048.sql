--
-- TC048: computed expressions next to a pushed-down aggregate (KB-001)
--
-- An expression in the select list of a pushed-down GROUP BY is computed in
-- DB2. Its result must keep its own length and type, not the length and type
-- of the column it is computed from: lpad() of a VARCHAR(10) is longer than
-- 10 characters, deptnumb * 1000 does not fit the SMALLINT column.
-- Each query is compared with the same query computed locally (the
-- materialized CTE keeps PostgreSQL from pushing it down).
--
\set VERBOSITY default
CREATE SCHEMA tc048;
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO (ORG, EMPLOYEE) FROM SERVER sample INTO tc048;

-- the expression is part of the DB2 query
DO $$
DECLARE
  l text;
BEGIN
  FOR l IN EXPLAIN (VERBOSE, COSTS OFF) SELECT lpad(division, 25, '*'), count(*) FROM tc048.org GROUP BY division LOOP
    IF l LIKE '%DB2 query:%' THEN
      RAISE NOTICE '%', trim(l);
    END IF;
  END LOOP;
END $$;

-- strings longer than the column
SELECT lpad(division, 25, '*'), count(*) FROM tc048.org GROUP BY division ORDER BY 1;
SELECT replace(division, 'e', 'eeeee'), count(*) FROM tc048.org GROUP BY division ORDER BY 1;
-- numbers wider than the column
SELECT deptnumb * 1000, count(*) FROM tc048.org GROUP BY deptnumb ORDER BY 1 DESC;
SELECT salary * 1000, count(*) FROM tc048.employee WHERE salary IS NOT NULL GROUP BY salary ORDER BY 1 DESC LIMIT 3;
-- the same over a pushed-down join
SELECT a.deptnumb * 1000, count(*)
FROM tc048.org a JOIN tc048.org b ON a.deptnumb = b.deptnumb
GROUP BY a.deptnumb ORDER BY 1 DESC;
-- an expression over an aggregate, and a date expression of the column's own type
SELECT workdept, sum(salary) * 1000, count(*) + 1000000 FROM tc048.employee WHERE workdept IN ('A00', 'B01') GROUP BY workdept ORDER BY 1;
SELECT hiredate + 30, count(*) FROM tc048.employee WHERE empno IN ('000010', '000020') GROUP BY hiredate ORDER BY 1;

-- pushed-down and local results are the same (no rows)
(SELECT lpad(division, 25, '*'), replace(division, 'e', 'eeeee'), count(*) FROM tc048.org GROUP BY division
 EXCEPT
 SELECT lpad(division, 25, '*'), replace(division, 'e', 'eeeee'), count(*) FROM (WITH t AS MATERIALIZED (SELECT * FROM tc048.org) SELECT * FROM t) l GROUP BY division)
UNION ALL
(SELECT lpad(division, 25, '*'), replace(division, 'e', 'eeeee'), count(*) FROM (WITH t AS MATERIALIZED (SELECT * FROM tc048.org) SELECT * FROM t) l GROUP BY division
 EXCEPT
 SELECT lpad(division, 25, '*'), replace(division, 'e', 'eeeee'), count(*) FROM tc048.org GROUP BY division);
(SELECT salary * 1000, salary / 7, count(*) FROM tc048.employee GROUP BY salary
 EXCEPT
 SELECT salary * 1000, salary / 7, count(*) FROM (WITH t AS MATERIALIZED (SELECT * FROM tc048.employee) SELECT * FROM t) l GROUP BY salary)
UNION ALL
(SELECT salary * 1000, salary / 7, count(*) FROM (WITH t AS MATERIALIZED (SELECT * FROM tc048.employee) SELECT * FROM t) l GROUP BY salary
 EXCEPT
 SELECT salary * 1000, salary / 7, count(*) FROM tc048.employee GROUP BY salary);

DROP SCHEMA tc048 CASCADE;
