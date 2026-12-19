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
