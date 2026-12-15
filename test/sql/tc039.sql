--
-- TC039: COUNT(*) over a pushed-down join
--
-- When no column of a pushed-down join is needed above the join (only
-- COUNT(*) is selected), the join relation's column list is empty.  Building
-- the COUNT result column read the encoding option of the first column of
-- that list, so planning crashed the backend (signal 11).  These queries must
-- be pushed down as SELECT COUNT(*) FROM (... JOIN ...) and return the same
-- counts as the local join.
--
-- only COUNT(*) above the join: no join output column at all
EXPLAIN (VERBOSE, COSTS OFF)
SELECT count(*) FROM sample.org a JOIN sample.org b ON a.deptnumb = b.deptnumb;
SELECT count(*) FROM sample.org a JOIN sample.org b ON a.deptnumb = b.deptnumb;
SELECT count(*) FROM sample.employee e JOIN sample.department d ON e.workdept = d.deptno;
-- with a pushed-down WHERE clause on a join input
SELECT count(*) FROM sample.org a JOIN sample.org b ON a.deptnumb = b.deptnumb WHERE a.division = 'Eastern';
-- COUNT(*) next to aggregates that do need join output columns
SELECT count(*), count(a.division), max(b.location) FROM sample.org a JOIN sample.org b ON a.deptnumb = b.deptnumb;
-- reference: the same counts from a local join
WITH e AS MATERIALIZED (SELECT * FROM sample.employee), d AS MATERIALIZED (SELECT * FROM sample.department)
SELECT count(*) FROM e JOIN d ON e.workdept = d.deptno;
--
-- END of TC039
--
