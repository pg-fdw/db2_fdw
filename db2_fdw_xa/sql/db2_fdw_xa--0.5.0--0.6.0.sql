-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION db2_fdw_xa UPDATE TO '0.6.0'" to load this file. \quit

-- Phase 4: PREPARE TRANSACTION; in_doubt shows the prepared transaction
DROP FUNCTION db2_fdw_xa_in_doubt();

CREATE FUNCTION db2_fdw_xa_xact_status(xid bigint)
RETURNS text
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT VOLATILE;

COMMENT ON FUNCTION db2_fdw_xa_xact_status(bigint)
IS 'pg_xact_status() of a full transaction id, or in the future for one not yet assigned';

CREATE FUNCTION db2_fdw_xa_in_doubt(
    OUT gtrid        text,
    OUT xid          xid8,
    OUT status       text,
    OUT database     name,
    OUT role         name,
    OUT branches     text[],
    OUT logged_at    timestamptz,
    OUT prepared_gid text)
RETURNS SETOF record
LANGUAGE sql STRICT VOLATILE
SET search_path FROM CURRENT
AS $$
  SELECT l.gtrid, l.xid::text::xid8,
         CASE WHEN p.gid IS NOT NULL THEN 'prepared'
              ELSE db2_fdw_xa_xact_status(l.xid) END,
         d.datname, r.rolname, l.branches, l.logged_at, p.gid
    FROM db2_fdw_xa_prepare_logs() l
         LEFT JOIN pg_catalog.pg_database d ON d.oid = l.dboid
         LEFT JOIN pg_catalog.pg_roles r ON r.oid = l.roleid
         LEFT JOIN pg_catalog.pg_prepared_xacts p
                ON p.transaction::text::bigint = l.xid % 4294967296 AND p.database = d.datname
   ORDER BY l.logged_at, l.gtrid
$$;

COMMENT ON FUNCTION db2_fdw_xa_in_doubt()
IS 'two-phase commits whose XA branches may still be prepared in DB2, with the outcome of their local transaction (prepared: PREPARE TRANSACTION as prepared_gid, waiting for COMMIT PREPARED or ROLLBACK PREPARED; NULL: too old to tell; in the future: cannot be decided)';

REVOKE ALL ON FUNCTION db2_fdw_xa_xact_status(bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION db2_fdw_xa_in_doubt() FROM PUBLIC;
