-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION db2_fdw_xa UPDATE TO '0.2.0'" to load this file. \quit

-- ABI 1.1: db2_fdw_xa_stats() reports the new hooks too
DROP FUNCTION db2_fdw_xa_stats();

CREATE FUNCTION db2_fdw_xa_stats(
    OUT pre_commit_calls     bigint,
    OUT abort_calls          bigint,
    OUT passthroughs         bigint,
    OUT before_connect_calls bigint,
    OUT connected_calls      bigint,
    OUT disconnected_calls   bigint,
    OUT begin_calls          bigint,
    OUT two_phase_begins     bigint)
RETURNS record
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT VOLATILE;

COMMENT ON FUNCTION db2_fdw_xa_stats()
IS 'per-backend counters of the calls db2_fdw made into the coordinator, and how many branches it passed back for a plain commit or rollback';
