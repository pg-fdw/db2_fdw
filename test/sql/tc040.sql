--
-- TC040: pushed-down GROUP BY names its grouping expressions
--
-- The GROUP BY clause of a pushed-down aggregate was deparsed by column
-- position ("GROUP BY 1"), as postgres_fdw does.  DB2 has no positional
-- GROUP BY: it groups by the constant 1, so every pushed-down GROUP BY with
-- a column in the select list failed with SQL0119N.  The grouping
-- expressions themselves must be sent instead.
--
-- single table, grouping column in the select list
EXPLAIN (VERBOSE, COSTS OFF)
SELECT division, count(*) FROM sample.org GROUP BY division ORDER BY 1;
SELECT division, count(*) FROM sample.org GROUP BY division ORDER BY 1;
-- pushed-down join
EXPLAIN (VERBOSE, COSTS OFF)
SELECT a.division, count(*) FROM sample.org a JOIN sample.org b ON a.deptnumb = b.deptnumb GROUP BY a.division ORDER BY 1;
SELECT a.division, count(*) FROM sample.org a JOIN sample.org b ON a.deptnumb = b.deptnumb GROUP BY a.division ORDER BY 1;
SELECT d.deptname, count(*), avg(e.salary)::numeric(9,2) FROM sample.employee e JOIN sample.department d ON e.workdept = d.deptno GROUP BY d.deptname ORDER BY 1;
-- several grouping columns, HAVING
SELECT division, location, count(*) FROM sample.org GROUP BY division, location ORDER BY 1, 2;
SELECT workdept, sum(salary), max(edlevel) FROM sample.employee GROUP BY workdept HAVING count(*) > 3 ORDER BY 1;
-- grouping expressions
SELECT upper(division), count(*) FROM sample.org GROUP BY upper(division) ORDER BY 1;
SELECT edlevel + 1, count(*) FROM sample.employee GROUP BY edlevel + 1 ORDER BY 1;
-- grouping column not in the select list
SELECT count(*) FROM sample.org GROUP BY division ORDER BY 1;
-- reference: the HAVING query evaluated locally
WITH t AS MATERIALIZED (SELECT * FROM sample.employee)
SELECT workdept, sum(salary), max(edlevel) FROM t GROUP BY workdept HAVING count(*) > 3 ORDER BY 1;
--
-- END of TC040
--
