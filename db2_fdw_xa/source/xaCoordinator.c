/*-------------------------------------------------------------------------------
 *
 * xaCoordinator.c
 * Global commit coordinator of db2_fdw_xa, the optional two-phase commit
 * companion extension of db2_fdw (see DISTRIBUTED_TRANSACTIONS.md).
 *
 * Phase 0: the coordinator only publishes itself to db2_fdw and passes every
 * branch straight back for db2_fdw's own one-phase commit. No XA calls yet.
 *
 * The library must be loaded in a backend before that backend's commits are
 * routed through it: list it in shared_preload_libraries or
 * session_preload_libraries, LOAD it, or call one of its SQL functions.
 *
 *-------------------------------------------------------------------------------
 */
#include <postgres.h>
#include <fmgr.h>
#include <funcapi.h>
#include <access/htup_details.h>
#include "DB2FdwXaAbi.h"

PG_MODULE_MAGIC;

#define DB2_FDW_XA_VERSION "0.1.0"

extern PGDLLEXPORT void _PG_init (void);
PG_FUNCTION_INFO_V1(db2_fdw_xa_stats);
PG_FUNCTION_INFO_V1(db2_fdw_xa_reset_stats);

static int xaPreCommit (void* branch, int is_parallel);

/* per-backend counters, see db2_fdw_xa_stats() */
static uint64 preCommitCalls = 0;
static uint64 passthroughs   = 0;

/* the struct published to db2_fdw, layout owned by DB2FdwXaAbi.h */
static DB2FdwXaAbi coordinator = {
  .magic            = DB2_FDW_XA_ABI_MAGIC,
  .struct_size      = sizeof(DB2FdwXaAbi),
  .abi_major        = DB2_FDW_XA_ABI_MAJOR,
  .abi_minor        = DB2_FDW_XA_ABI_MINOR,
  .provider_version = DB2_FDW_XA_VERSION,
  .pre_commit       = xaPreCommit,
};

/* _PG_init
 * Publish the coordinator through the rendezvous variable db2_fdw looks up.
 */
void _PG_init (void) {
  void** slot = find_rendezvous_variable (DB2_FDW_XA_RENDEZVOUS);

  if (*slot != NULL && *slot != (void*) &coordinator)
    ereport (WARNING, (errmsg ("db2_fdw_xa: replacing a coordinator already registered as \"%s\"", DB2_FDW_XA_RENDEZVOUS)));
  *slot = (void*) &coordinator;
}

/* xaPreCommit
 * Called by db2_fdw for every DB2 connection with an open remote transaction
 * at pre-commit. Phase 0: count it and let db2_fdw commit it as before.
 */
static int xaPreCommit (void* branch, int is_parallel) {
  preCommitCalls++;
  passthroughs++;
  return DB2_FDW_XA_PASSTHROUGH;
}

/* db2_fdw_xa_stats
 * Returns the per-backend counters as (pre_commit_calls, passthroughs).
 */
Datum db2_fdw_xa_stats (PG_FUNCTION_ARGS) {
  TupleDesc tupdesc;
  Datum     values[2];
  bool      nulls[2] = { false, false };

  if (get_call_result_type (fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
    ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED), errmsg ("function returning record called in context that cannot accept type record")));
  tupdesc   = BlessTupleDesc (tupdesc);
  values[0] = Int64GetDatum ((int64) preCommitCalls);
  values[1] = Int64GetDatum ((int64) passthroughs);
  PG_RETURN_DATUM (HeapTupleGetDatum (heap_form_tuple (tupdesc, values, nulls)));
}

/* db2_fdw_xa_reset_stats
 * Resets the per-backend counters.
 */
Datum db2_fdw_xa_reset_stats (PG_FUNCTION_ARGS) {
  preCommitCalls = 0;
  passthroughs   = 0;
  PG_RETURN_VOID ();
}
