--
-- TC041: constants in the select list of a pushed-down aggregate
--
-- A constant has no column whose DB2 layout its result column could borrow.
-- It was bound without a buffer, so fetching failed with SQLSTATE 22003
-- ("SELECT 1, COUNT(*) ...").  It must be fetched and converted like any
-- other result.  Constants the deparser has no DB2 form for (boolean, the
-- empty string) were rendered as nothing ("SELECT , COUNT(*)"); they must
-- be evaluated locally while the aggregate is still pushed down.
--
EXPLAIN (VERBOSE, COSTS OFF)
SELECT 1, count(*) FROM sample.org;
SELECT 1, count(*) FROM sample.org;
SELECT 'abc', 2.5, 10000000000, 1.5::float8, count(*), sum(deptnumb) FROM sample.org;
SELECT NULL::int, DATE '2020-01-02', count(*) FROM sample.org;
SELECT length(repeat('z', 300)), length(c), n FROM (SELECT repeat('z', 300) AS c, count(*) AS n FROM sample.org) s;
-- with GROUP BY, also on a constant grouping key, and over a pushed-down join
SELECT 1, division, count(*) FROM sample.org GROUP BY 1, division ORDER BY 2;
SELECT 'k', a.division, count(*) FROM sample.org a JOIN sample.org b ON a.deptnumb = b.deptnumb GROUP BY a.division ORDER BY 2;
-- no DB2 form: evaluated locally, the aggregate is still pushed down
EXPLAIN (VERBOSE, COSTS OFF)
SELECT true, count(*) FROM sample.org;
SELECT true AS t, NULL::bool AS b, '' AS empty, count(*) FROM sample.org;
-- IN lists (array constants) are still pushed down
SELECT deptnumb FROM sample.org WHERE deptnumb IN (10, 20) ORDER BY 1;
--
-- END of TC041
--
