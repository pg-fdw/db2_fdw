-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION db2_fdw_xa" to load this file. \quit

CREATE FUNCTION db2_fdw_xa_stats(
    OUT pre_commit_calls     bigint,
    OUT abort_calls          bigint,
    OUT passthroughs         bigint,
    OUT before_connect_calls bigint,
    OUT connected_calls      bigint,
    OUT disconnected_calls   bigint,
    OUT begin_calls          bigint,
    OUT two_phase_begins     bigint,
    OUT xa_opens             bigint,
    OUT xa_starts            bigint,
    OUT xa_commits           bigint,
    OUT xa_rollbacks         bigint,
    OUT xa_prepares          bigint)
RETURNS record
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT VOLATILE;

COMMENT ON FUNCTION db2_fdw_xa_stats()
IS 'per-backend counters of the calls db2_fdw made into the coordinator, of the branches passed back for a plain commit or rollback, and of the XA calls made';

CREATE FUNCTION db2_fdw_xa_reset_stats()
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT VOLATILE;

COMMENT ON FUNCTION db2_fdw_xa_reset_stats()
IS 'resets the per-backend counters of db2_fdw_xa_stats()';

-- Phase 3: prepare logs left in doubt, and their resolution
CREATE FUNCTION db2_fdw_xa_prepare_logs(
    OUT gtrid     text,
    OUT xid       bigint,
    OUT dboid     oid,
    OUT roleid    oid,
    OUT branches  text[],
    OUT logged_at timestamptz)
RETURNS SETOF record
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT VOLATILE;

COMMENT ON FUNCTION db2_fdw_xa_prepare_logs()
IS 'the prepare logs in $PGDATA/pg_db2_fdw_xact, raw';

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

CREATE FUNCTION db2_fdw_xa_resolve_now()
RETURNS integer
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT VOLATILE;

COMMENT ON FUNCTION db2_fdw_xa_resolve_now()
IS 'resolves the prepare logs now (one background worker per database); returns the number left';

CREATE FUNCTION db2_fdw_xa_forget(gtrid text)
RETURNS boolean
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT VOLATILE;

COMMENT ON FUNCTION db2_fdw_xa_forget(text)
IS 'removes a prepare log without resolving its XA branches (manual override)';

REVOKE ALL ON FUNCTION db2_fdw_xa_prepare_logs() FROM PUBLIC;
REVOKE ALL ON FUNCTION db2_fdw_xa_xact_status(bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION db2_fdw_xa_in_doubt() FROM PUBLIC;
REVOKE ALL ON FUNCTION db2_fdw_xa_resolve_now() FROM PUBLIC;
REVOKE ALL ON FUNCTION db2_fdw_xa_forget(text) FROM PUBLIC;
