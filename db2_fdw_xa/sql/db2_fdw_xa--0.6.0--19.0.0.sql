-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION db2_fdw_xa UPDATE TO '19.0.0'" to load this file. \quit

-- First release: db2_fdw_xa now carries the version of db2_fdw (they are
-- released together and must be used with the same version). No changes to
-- the SQL objects since 0.6.0.
