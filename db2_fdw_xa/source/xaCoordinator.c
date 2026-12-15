/*-------------------------------------------------------------------------------
 *
 * xaCoordinator.c
 * Global commit coordinator of db2_fdw_xa, the optional two-phase commit
 * companion extension of db2_fdw (see DISTRIBUTED_TRANSACTIONS.md).
 *
 * It implements ABI 1.1 (DB2FdwXaAbi.h), but so far only counts the calls and
 * passes every branch straight back for db2_fdw's own one-phase commit or
 * rollback. No XA calls yet.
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

#define DB2_FDW_XA_VERSION "0.2.0"

extern PGDLLEXPORT void _PG_init (void);
PG_FUNCTION_INFO_V1(db2_fdw_xa_stats);
PG_FUNCTION_INFO_V1(db2_fdw_xa_reset_stats);

static int  xaPreCommit     (void* branch, int is_parallel);
static void xaBeforeConnect (const char* dbserver, const char* user, const char* password, const char* jwt_token);
static void xaConnected     (void* branch, const char* dbserver, const char* user);
static void xaDisconnected  (void* branch);
static int  xaAbortBranch   (void* branch, int is_parallel);
static void xaBeginTransaction (void* branch, int two_phase_commit);

/* per-backend counters, see db2_fdw_xa_stats() */
static uint64 preCommitCalls     = 0;
static uint64 abortCalls         = 0;
static uint64 passthroughs       = 0;
static uint64 beforeConnectCalls = 0;
static uint64 connectedCalls     = 0;
static uint64 disconnectedCalls  = 0;
static uint64 beginCalls         = 0;
static uint64 twoPhaseBegins     = 0;

/* the struct published to db2_fdw, layout owned by DB2FdwXaAbi.h */
static DB2FdwXaAbi coordinator = {
  .magic            = DB2_FDW_XA_ABI_MAGIC,
  .struct_size      = sizeof(DB2FdwXaAbi),
  .abi_major        = DB2_FDW_XA_ABI_MAJOR,
  .abi_minor        = DB2_FDW_XA_ABI_MINOR,
  .provider_version = DB2_FDW_XA_VERSION,
  .pre_commit       = xaPreCommit,
  .before_connect   = xaBeforeConnect,
  .connected        = xaConnected,
  .disconnected     = xaDisconnected,
  .abort_branch     = xaAbortBranch,
  .begin_transaction = xaBeginTransaction,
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
 * at pre-commit. Not enrolled yet: count it and let db2_fdw commit it.
 */
static int xaPreCommit (void* branch, int is_parallel) {
  preCommitCalls++;
  passthroughs++;
  return DB2_FDW_XA_PASSTHROUGH;
}

/* xaAbortBranch
 * Called by db2_fdw for every DB2 connection with an open remote transaction
 * when the local transaction aborts. Not enrolled yet: let db2_fdw roll back.
 */
static int xaAbortBranch (void* branch, int is_parallel) {
  abortCalls++;
  passthroughs++;
  return DB2_FDW_XA_PASSTHROUGH;
}

/* xaBeginTransaction
 * Called when db2_fdw begins a remote transaction on a connection. Will
 * xa_start a branch when two_phase_commit is on.
 */
static void xaBeginTransaction (void* branch, int two_phase_commit) {
  beginCalls++;
  if (two_phase_commit)
    twoPhaseBegins++;
}

/* xaBeforeConnect
 * Called before db2_fdw opens a new DB2 connection. Will xa_open the database.
 */
static void xaBeforeConnect (const char* dbserver, const char* user, const char* password, const char* jwt_token) {
  beforeConnectCalls++;
}

/* xaConnected
 * Called once the new connection is open and cached.
 */
static void xaConnected (void* branch, const char* dbserver, const char* user) {
  connectedCalls++;
}

/* xaDisconnected
 * Called before db2_fdw closes the connection and frees "branch".
 */
static void xaDisconnected (void* branch) {
  disconnectedCalls++;
}

/* db2_fdw_xa_stats
 * Returns the per-backend counters as (pre_commit_calls, abort_calls,
 * passthroughs, before_connect_calls, connected_calls, disconnected_calls,
 * begin_calls, two_phase_begins).
 */
Datum db2_fdw_xa_stats (PG_FUNCTION_ARGS) {
  TupleDesc tupdesc;
  Datum     values[8];
  bool      nulls[8] = { false, false, false, false, false, false, false, false };

  if (get_call_result_type (fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
    ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED), errmsg ("function returning record called in context that cannot accept type record")));
  tupdesc   = BlessTupleDesc (tupdesc);
  values[0] = Int64GetDatum ((int64) preCommitCalls);
  values[1] = Int64GetDatum ((int64) abortCalls);
  values[2] = Int64GetDatum ((int64) passthroughs);
  values[3] = Int64GetDatum ((int64) beforeConnectCalls);
  values[4] = Int64GetDatum ((int64) connectedCalls);
  values[5] = Int64GetDatum ((int64) disconnectedCalls);
  values[6] = Int64GetDatum ((int64) beginCalls);
  values[7] = Int64GetDatum ((int64) twoPhaseBegins);
  PG_RETURN_DATUM (HeapTupleGetDatum (heap_form_tuple (tupdesc, values, nulls)));
}

/* db2_fdw_xa_reset_stats
 * Resets the per-backend counters.
 */
Datum db2_fdw_xa_reset_stats (PG_FUNCTION_ARGS) {
  preCommitCalls     = 0;
  abortCalls         = 0;
  passthroughs       = 0;
  beforeConnectCalls = 0;
  connectedCalls     = 0;
  disconnectedCalls  = 0;
  beginCalls         = 0;
  twoPhaseBegins     = 0;
  PG_RETURN_VOID ();
}
