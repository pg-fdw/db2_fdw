--
-- TC035: empty (non-NULL) CLOB / BLOB values
--
-- For an empty LOB the bound indicator is 0, so convertTuple() marks the
-- column NOT NULL and calls db2GetLob(). Its first SQLGetData call also
-- returns ind == 0, which db2GetLob() treated like SQL_NULL_DATA: no buffer
-- was allocated and *value stayed NULL. That NULL pointer was then passed to
-- the type input function and the backend died with signal 11 (#146).
-- Empty LOBs must come back as '' / '\x', NULL LOBs still as NULL.
--
-- The LOBs are built in a DB2-side subquery, so no fixture table is needed.
--
DROP FOREIGN TABLE IF EXISTS sample.emptylob;
CREATE FOREIGN TABLE sample.emptylob (
    id  INTEGER
   ,c   TEXT
   ,b   BYTEA
)
SERVER sample
OPTIONS ( table '(SELECT 1 AS id, CAST('''' AS CLOB(1K)) AS c, CAST(BLOB(X'''') AS BLOB(1K)) AS b FROM SYSIBM.SYSDUMMY1 UNION ALL SELECT 2, CAST(NULL AS CLOB(1K)), CAST(NULL AS BLOB(1K)) FROM SYSIBM.SYSDUMMY1 UNION ALL SELECT 3, CAST(''abc'' AS CLOB(1K)), CAST(BLOB(X''414243'') AS BLOB(1K)) FROM SYSIBM.SYSDUMMY1)');
--
\d+ sample.emptylob;
--
-- empty, NULL and non-empty CLOB/BLOB in one result set
SELECT id, c, length(c) AS clen, c IS NULL AS c_null,
           b, length(b) AS blen, b IS NULL AS b_null
FROM sample.emptylob ORDER BY id;
--
-- the backend must still be alive and the values usable in expressions
SELECT count(*) AS empty_rows FROM sample.emptylob WHERE c = '' AND b = '\x'::bytea;
--
DROP FOREIGN TABLE sample.emptylob;
--
-- END of TC035
--
