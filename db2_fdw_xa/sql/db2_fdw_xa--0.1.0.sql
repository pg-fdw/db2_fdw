-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION db2_fdw_xa" to load this file. \quit

CREATE FUNCTION db2_fdw_xa_stats(
    OUT pre_commit_calls bigint,
    OUT passthroughs     bigint)
RETURNS record
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT VOLATILE;

COMMENT ON FUNCTION db2_fdw_xa_stats()
IS 'per-backend counters: connections db2_fdw handed to the coordinator at pre-commit, and how many it passed back for a plain commit';

CREATE FUNCTION db2_fdw_xa_reset_stats()
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT VOLATILE;

COMMENT ON FUNCTION db2_fdw_xa_reset_stats()
IS 'resets the per-backend counters of db2_fdw_xa_stats()';
