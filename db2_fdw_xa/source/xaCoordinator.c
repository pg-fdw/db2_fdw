/*-------------------------------------------------------------------------------
 *
 * xaCoordinator.c
 * Global commit coordinator of db2_fdw_xa, the optional two-phase commit
 * companion extension of db2_fdw (see DISTRIBUTED_TRANSACTIONS.md).
 *
 * It implements ABI 1.1 (DB2FdwXaAbi.h) with DB2's static XA switch
 * (db2xa_switch_static_std): XA governs the transaction boundaries, while
 * db2_fdw keeps executing SQL through CLI.
 *
 * - Every database db2_fdw connects to while the library is loaded is
 *   xa_open'ed first (before_connect). DB2 only enrolls connections opened
 *   after xa_open, and after the first xa_open in a process it refuses
 *   connections to databases that were not xa_open'ed (SQL1248N). One XA
 *   resource manager (RM) per database: foreign servers whose dbserver
 *   differs only in case share it.
 * - A remote transaction begun through a foreign server with
 *   two_phase_commit on starts an XA branch on the database's RM
 *   (begin_transaction, xa_start); every XA connection to that database then
 *   works inside the branch. With two_phase_commit off the connection's SQL
 *   runs as a local transaction outside any branch, and db2_fdw commits it
 *   with SQLEndTran as before.
 * - At pre-commit the branch is ended and committed in one phase
 *   (xa_end + xa_commit TMONEPHASE); db2_fdw is told the connection is
 *   handled, since SQLEndTran is refused inside a branch (SQL0925N). db2_fdw's
 *   commit guard has already refused any transaction that wrote to more than
 *   one database, so one-phase commits never split a transaction. Committing
 *   across databases with two-phase commit is Phase 2.
 * - On abort the branch is ended and rolled back (xa_end + xa_rollback).
 *
 * Limits of a backend that has the library loaded (accepted, see
 * DISTRIBUTED_TRANSACTIONS.md, "Still open after the prototype"): JWT
 * authentication cannot be used (xa_open takes no token), one DB2 user per
 * database, dbserver must be a catalog alias, and connections opened before
 * the library was loaded cannot join a branch.
 *
 * The library must be loaded in a backend before that backend's commits are
 * routed through it: list it in shared_preload_libraries or
 * session_preload_libraries, LOAD it, or call one of its SQL functions.
 * It stays active in the backend after DROP EXTENSION.
 *
 *-------------------------------------------------------------------------------
 */
#include <postgres.h>
#include <fmgr.h>
#include <funcapi.h>
#include <miscadmin.h>
#include <access/htup_details.h>
#include <access/xlog.h>
#include <storage/proc.h>
#include <utils/memutils.h>
#include "DB2FdwXaAbi.h"

PG_MODULE_MAGIC;

#define DB2_FDW_XA_VERSION "0.3.0"

/* ---- X/Open XA definitions (the DB2 client ships no xa.h) ---- */
#define XIDDATASIZE  128
#define MAXGTRIDSIZE  64
#define MAXBQUALSIZE  64
typedef struct { long formatID; long gtrid_length; long bqual_length; char data[XIDDATASIZE]; } XID;
struct xa_switch_t {
  char name[32]; long flags; long version;
  int (*xa_open_entry)(char*, int, long);
  int (*xa_close_entry)(char*, int, long);
  int (*xa_start_entry)(XID*, int, long);
  int (*xa_end_entry)(XID*, int, long);
  int (*xa_rollback_entry)(XID*, int, long);
  int (*xa_prepare_entry)(XID*, int, long);
  int (*xa_commit_entry)(XID*, int, long);
  int (*xa_recover_entry)(XID*, long, int, long);
  int (*xa_forget_entry)(XID*, int, long);
  int (*xa_complete_entry)(int*, int*, int, long);
};
/* static registration: the coordinator calls xa_start itself (the dynamic
 * db2xa_switch_std would expect a transaction manager's ax_reg instead) */
extern struct xa_switch_t db2xa_switch_static_std;
#define TMNOFLAGS    0x00000000L
#define TMFAIL       0x20000000L
#define TMSUCCESS    0x04000000L
#define TMONEPHASE   0x40000000L
#define XA_OK        0
#define XA_RDONLY    3
#define XA_RBBASE    100
#define XA_RBEND     107
#define XAER_NOTA    (-4)

/* formatID of every XID db2_fdw_xa creates: 'D2FX'. Recovery (Phase 3) must
 * only ever touch XIDs with this formatID. */
#define DB2_FDW_XA_FORMAT_ID 0x44324658L

extern PGDLLEXPORT void _PG_init (void);
PG_FUNCTION_INFO_V1(db2_fdw_xa_stats);
PG_FUNCTION_INFO_V1(db2_fdw_xa_reset_stats);

static int  xaPreCommit     (void* branch, int is_parallel);
static void xaBeforeConnect (const char* dbserver, const char* user, const char* password, const char* jwt_token);
static void xaConnected     (void* branch, const char* dbserver, const char* user);
static void xaDisconnected  (void* branch);
static int  xaAbortBranch   (void* branch, int is_parallel);
static void xaBeginTransaction (void* branch, int two_phase_commit);

/* ---- per-backend state ---- */

/* what a resource manager's database does in the current local transaction */
typedef enum { RM_UNUSED = 0, RM_LOCAL, RM_BRANCH } RmMode;
/* state of the XA branch of the current local transaction */
typedef enum { BR_NONE = 0, BR_STARTED, BR_ENDED, BR_DONE } BranchState;

/* one XA resource manager = one xa_open'ed database */
typedef struct {
  char*              dbserver;   /* as first given, compared case-insensitively */
  char*              user;       /* DB2 user it was opened for ("" for none)    */
  int                rmid;
  LocalTransactionId lxid;       /* local transaction the fields below are for  */
  RmMode             mode;
  BranchState        state;
  XID                xid;
} XaRm;

/* one db2_fdw connection ("branch" in the ABI) and the RM it belongs to */
typedef struct {
  void* branch;
  int   rm;                      /* index into rms */
} XaConn;

static XaRm*   rms     = NULL;
static int     nrms    = 0;
static int     maxrms  = 0;
static XaConn* conns   = NULL;
static int     nconns  = 0;
static int     maxconns = 0;

/* per-backend counters, see db2_fdw_xa_stats() */
static uint64 preCommitCalls     = 0;
static uint64 abortCalls         = 0;
static uint64 passthroughs       = 0;
static uint64 beforeConnectCalls = 0;
static uint64 connectedCalls     = 0;
static uint64 disconnectedCalls  = 0;
static uint64 beginCalls         = 0;
static uint64 twoPhaseBegins     = 0;
static uint64 xaOpens            = 0;
static uint64 xaStarts           = 0;
static uint64 xaCommits          = 0;
static uint64 xaRollbacks        = 0;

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

/* ---- helpers ---- */

/* xaResult
 * Name of an XA return code, for messages.
 */
static const char* xaResult (int rc) {
  switch (rc) {
    case 0:  return "XA_OK";
    case 3:  return "XA_RDONLY";
    case 4:  return "XA_RETRY";
    case 5:  return "XA_HEURMIX";
    case 6:  return "XA_HEURRB";
    case 7:  return "XA_HEURCOM";
    case 8:  return "XA_HEURHAZ";
    case -2: return "XAER_ASYNC";
    case -3: return "XAER_RMERR";
    case -4: return "XAER_NOTA";
    case -5: return "XAER_INVAL";
    case -6: return "XAER_PROTO";
    case -7: return "XAER_RMFAIL";
    case -8: return "XAER_DUPID";
    case -9: return "XAER_OUTSIDE";
  }
  if (rc >= XA_RBBASE && rc <= XA_RBEND)
    return "XA_RB* (branch rolled back)";
  return "unknown XA result";
}

/* currentLxid
 * Local id of the current top-level transaction, InvalidLocalTransactionId
 * once the transaction has ended (e.g. in abort callbacks).
 */
static LocalTransactionId currentLxid (void) {
  #if PG_VERSION_NUM >= 170000
  return MyProc->vxid.lxid;
  #else
  return MyProc->lxid;
  #endif
}

/* rmSync
 * Return the RM's per-transaction state to "unused" when a new local
 * transaction has started. Abort callbacks run after PostgreSQL cleared the
 * local transaction id, so an invalid id means "still the same transaction".
 * A branch left open by an earlier transaction (never expected) is rolled
 * back.
 */
static void rmSync (XaRm* rm) {
  LocalTransactionId lxid = currentLxid ();

  if (lxid == InvalidLocalTransactionId || lxid == rm->lxid)
    return;
  if (rm->state == BR_STARTED || rm->state == BR_ENDED) {
    int rc = XA_OK;

    if (rm->state == BR_STARTED)
      (void) db2xa_switch_static_std.xa_end_entry (&rm->xid, rm->rmid, TMFAIL);
    rc = db2xa_switch_static_std.xa_rollback_entry (&rm->xid, rm->rmid, TMNOFLAGS);
    ereport (WARNING, (errmsg ("db2_fdw_xa: rolled back an XA branch left open on database \"%s\" by an earlier transaction: %s", rm->dbserver, xaResult (rc))));
  }
  rm->lxid  = lxid;
  rm->mode  = RM_UNUSED;
  rm->state = BR_NONE;
}

/* findRm
 * The RM of a database, or -1.
 */
static int findRm (const char* dbserver) {
  int i;

  for (i = 0; i < nrms; i++)
    if (pg_strcasecmp (rms[i].dbserver, dbserver) == 0)
      return i;
  return -1;
}

/* rmOfBranch
 * The RM a db2_fdw connection belongs to, or NULL for a connection opened
 * before the library was loaded (it is not XA-associated).
 */
static XaRm* rmOfBranch (void* branch) {
  int i;

  for (i = 0; i < nconns; i++)
    if (conns[i].branch == branch)
      return &rms[conns[i].rm];
  return NULL;
}

/* checkXaOpenValue
 * The xa_open string is a comma separated list of KEY=value pairs without
 * quoting, so a value containing a comma cannot be passed.
 */
static void checkXaOpenValue (const char* what, const char* value, const char* dbserver) {
  if (value != NULL && strchr (value, ',') != NULL)
    ereport (ERROR, (errcode (ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION)
                    , errmsg ("db2_fdw_xa cannot open database \"%s\" for XA: the %s contains a comma", dbserver, what)
                    , errdetail ("The XA open string has no quoting for commas.")));
}

/* ---- ABI hooks ---- */

/* xaBeforeConnect
 * Called before db2_fdw opens a new DB2 connection: xa_open the database,
 * unless it already is. Refuses what XA cannot do here.
 */
static void xaBeforeConnect (const char* dbserver, const char* user, const char* password, const char* jwt_token) {
  int           i;
  int           rc;
  StringInfoData info;
  MemoryContext oldcxt;

  beforeConnectCalls++;
  if (user == NULL)
    user = "";
  if (jwt_token != NULL && jwt_token[0] != '\0')
    ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED)
                    , errmsg ("db2_fdw_xa does not support JWT authentication (database \"%s\")", dbserver)
                    , errdetail ("While db2_fdw_xa is loaded, every DB2 database is opened for XA, and the XA open string cannot carry a token.")
                    , errhint ("Use a user mapping with user and password, or use this server in a session that does not load db2_fdw_xa.")));
  i = findRm (dbserver);
  if (i >= 0) {
    if (strcmp (rms[i].user, user) != 0)
      ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED)
                      , errmsg ("db2_fdw_xa cannot connect to database \"%s\" as DB2 user \"%s\"", dbserver, user)
                      , errdetail ("Database \"%s\" is already opened for XA as DB2 user \"%s\"; DB2 allows one XA open per database and process.", rms[i].dbserver, rms[i].user)
                      , errhint ("Use one DB2 user per database in a session that loads db2_fdw_xa.")));
    return;
  }

  checkXaOpenValue ("dbserver", dbserver, dbserver);
  checkXaOpenValue ("user name", user, dbserver);
  checkXaOpenValue ("password", password, dbserver);
  initStringInfo (&info);
  appendStringInfo (&info, "DB=%s", dbserver);
  if (user[0] != '\0')
    appendStringInfo (&info, ",UID=%s,PWD=%s", user, password != NULL ? password : "");
  rc = db2xa_switch_static_std.xa_open_entry (info.data, nrms + 1, TMNOFLAGS);
  /* the string holds the password */
  memset (info.data, 0, info.len);
  pfree (info.data);
  if (rc != XA_OK)
    ereport (ERROR, (errcode (ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION)
                    , errmsg ("db2_fdw_xa could not open database \"%s\" for XA: %s", dbserver, xaResult (rc))
                    , errhint ("dbserver must be a DB2 catalog alias, and each database must be reached through one alias and one DB2 user per session.")));
  xaOpens++;

  oldcxt = MemoryContextSwitchTo (TopMemoryContext);
  if (nrms == maxrms) {
    maxrms = maxrms == 0 ? 4 : 2 * maxrms;
    rms    = rms == NULL ? palloc (maxrms * sizeof (XaRm)) : repalloc (rms, maxrms * sizeof (XaRm));
  }
  memset (&rms[nrms], 0, sizeof (XaRm));
  rms[nrms].dbserver = pstrdup (dbserver);
  rms[nrms].user     = pstrdup (user);
  rms[nrms].rmid     = nrms + 1;
  rms[nrms].lxid     = InvalidLocalTransactionId;
  nrms++;
  MemoryContextSwitchTo (oldcxt);
}

/* xaConnected
 * Called once the new connection is open and cached: remember its RM.
 */
static void xaConnected (void* branch, const char* dbserver, const char* user) {
  int           i = findRm (dbserver);
  MemoryContext oldcxt;

  connectedCalls++;
  if (i < 0)
    return;
  oldcxt = MemoryContextSwitchTo (TopMemoryContext);
  if (nconns == maxconns) {
    maxconns = maxconns == 0 ? 8 : 2 * maxconns;
    conns    = conns == NULL ? palloc (maxconns * sizeof (XaConn)) : repalloc (conns, maxconns * sizeof (XaConn));
  }
  conns[nconns].branch = branch;
  conns[nconns].rm     = i;
  nconns++;
  MemoryContextSwitchTo (oldcxt);
}

/* xaDisconnected
 * Called before db2_fdw closes the connection and frees "branch". The RM
 * stays open: DB2 would refuse to reconnect to a database that is not
 * xa_open'ed anyway (SQL1248N, also after xa_close).
 */
static void xaDisconnected (void* branch) {
  int i;

  disconnectedCalls++;
  for (i = 0; i < nconns; i++) {
    if (conns[i].branch == branch) {
      conns[i] = conns[--nconns];
      return;
    }
  }
}

/* xaBeginTransaction
 * Called when db2_fdw begins a remote transaction on a connection. With
 * two_phase_commit on, start the database's XA branch for this local
 * transaction (once per database). Every server using the same database in
 * one transaction must agree on two_phase_commit: the off server's SQL would
 * otherwise run inside the branch, where db2_fdw's SQLEndTran is refused.
 */
static void xaBeginTransaction (void* branch, int two_phase_commit) {
  XaRm* rm = rmOfBranch (branch);
  int   rc;

  beginCalls++;
  if (two_phase_commit)
    twoPhaseBegins++;
  if (rm == NULL) {
    if (two_phase_commit)
      ereport (ERROR, (errcode (ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE)
                      , errmsg ("db2_fdw_xa cannot enroll a DB2 connection that was opened before db2_fdw_xa was loaded")
                      , errdetail ("DB2 only enrolls connections opened after the database was opened for XA.")
                      , errhint ("Run SELECT db2_close_connections() outside a transaction, or load db2_fdw_xa through session_preload_libraries.")));
    return;
  }
  rmSync (rm);
  if (rm->mode != RM_UNUSED) {
    if ((rm->mode == RM_BRANCH) != (two_phase_commit != 0))
      ereport (ERROR, (errcode (ERRCODE_FDW_ERROR)
                      , errmsg ("foreign servers for DB2 database \"%s\" disagree on two_phase_commit", rm->dbserver)
                      , errdetail ("This transaction already uses database \"%s\" with two_phase_commit %s.", rm->dbserver, rm->mode == RM_BRANCH ? "on" : "off")
                      , errhint ("Set two_phase_commit to the same value on every foreign server for this database.")));
    return;
  }
  if (!two_phase_commit) {
    rm->mode = RM_LOCAL;
    return;
  }

  /* gtrid: system identifier, backend pid, local transaction; bqual: RM */
  memset (&rm->xid, 0, sizeof (XID));
  rm->xid.formatID     = DB2_FDW_XA_FORMAT_ID;
  rm->xid.gtrid_length = snprintf (rm->xid.data, MAXGTRIDSIZE, "pg-%016llx-%d-%u", (unsigned long long) GetSystemIdentifier (), MyProcPid, (unsigned) rm->lxid);
  rm->xid.bqual_length = snprintf (rm->xid.data + rm->xid.gtrid_length, MAXBQUALSIZE, "rm%d", rm->rmid);
  rc = db2xa_switch_static_std.xa_start_entry (&rm->xid, rm->rmid, TMNOFLAGS);
  if (rc != XA_OK)
    ereport (ERROR, (errcode (ERRCODE_FDW_UNABLE_TO_CREATE_EXECUTION)
                    , errmsg ("db2_fdw_xa could not start an XA branch on database \"%s\": %s", rm->dbserver, xaResult (rc))));
  xaStarts++;
  rm->mode  = RM_BRANCH;
  rm->state = BR_STARTED;
}

/* xaPreCommit
 * Called by db2_fdw for every DB2 connection with an open remote transaction
 * at pre-commit. A connection inside a branch is committed through XA in one
 * phase; the others are passed back for db2_fdw's SQLEndTran.
 */
static int xaPreCommit (void* branch, int is_parallel) {
  XaRm* rm = rmOfBranch (branch);
  int   rc;

  preCommitCalls++;
  if (rm != NULL)
    rmSync (rm);
  if (rm == NULL || rm->mode != RM_BRANCH) {
    passthroughs++;
    return DB2_FDW_XA_PASSTHROUGH;
  }
  /* another connection to the same database committed the branch already */
  if (rm->state == BR_DONE)
    return DB2_FDW_XA_HANDLED;

  if (rm->state == BR_STARTED) {
    rc = db2xa_switch_static_std.xa_end_entry (&rm->xid, rm->rmid, TMSUCCESS);
    if (rc != XA_OK) {
      if (rc >= XA_RBBASE && rc <= XA_RBEND)
        rm->state = BR_DONE;
      ereport (ERROR, (errcode (ERRCODE_TRANSACTION_ROLLBACK)
                      , errmsg ("db2_fdw_xa could not end the XA branch on database \"%s\": %s", rm->dbserver, xaResult (rc))));
    }
    rm->state = BR_ENDED;
  }
  /* db2_fdw's commit guard allows at most one written database, so one
   * phase never splits a transaction */
  rc = db2xa_switch_static_std.xa_commit_entry (&rm->xid, rm->rmid, TMONEPHASE);
  if (rc != XA_OK && rc != XA_RDONLY) {
    if (rc >= XA_RBBASE && rc <= XA_RBEND)
      rm->state = BR_DONE;
    ereport (ERROR, (errcode (ERRCODE_TRANSACTION_ROLLBACK)
                    , errmsg ("db2_fdw_xa could not commit the XA branch on database \"%s\": %s", rm->dbserver, xaResult (rc))));
  }
  xaCommits++;
  rm->state = BR_DONE;
  return DB2_FDW_XA_HANDLED;
}

/* xaAbortBranch
 * Called by db2_fdw for every DB2 connection with an open remote transaction
 * when the local transaction aborts. A branch is ended and rolled back
 * through XA; other connections are passed back for SQLEndTran. Runs during
 * abort: problems are reported as WARNING.
 */
static int xaAbortBranch (void* branch, int is_parallel) {
  XaRm* rm = rmOfBranch (branch);
  int   rc;

  abortCalls++;
  if (rm != NULL)
    rmSync (rm);
  if (rm == NULL || rm->mode != RM_BRANCH) {
    passthroughs++;
    return DB2_FDW_XA_PASSTHROUGH;
  }
  if (rm->state == BR_STARTED) {
    rc = db2xa_switch_static_std.xa_end_entry (&rm->xid, rm->rmid, TMFAIL);
    if (rc != XA_OK && !(rc >= XA_RBBASE && rc <= XA_RBEND))
      ereport (WARNING, (errmsg ("db2_fdw_xa could not end the XA branch on database \"%s\": %s", rm->dbserver, xaResult (rc))));
    rm->state = BR_ENDED;
  }
  if (rm->state == BR_ENDED) {
    rc = db2xa_switch_static_std.xa_rollback_entry (&rm->xid, rm->rmid, TMNOFLAGS);
    if (rc != XA_OK && rc != XAER_NOTA && !(rc >= XA_RBBASE && rc <= XA_RBEND))
      ereport (WARNING, (errmsg ("db2_fdw_xa could not roll back the XA branch on database \"%s\": %s", rm->dbserver, xaResult (rc))));
    else
      xaRollbacks++;
    rm->state = BR_DONE;
  }
  /* SQLEndTran is refused for a connection of a branch, also after it ended */
  return DB2_FDW_XA_HANDLED;
}

/* ---- SQL functions ---- */

/* db2_fdw_xa_stats
 * Returns the per-backend counters: the calls db2_fdw made into the
 * coordinator, the branches passed back for SQLEndTran, and the XA calls made.
 */
Datum db2_fdw_xa_stats (PG_FUNCTION_ARGS) {
  TupleDesc tupdesc;
  Datum     values[12];
  bool      nulls[12];

  memset (nulls, 0, sizeof (nulls));
  if (get_call_result_type (fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
    ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED), errmsg ("function returning record called in context that cannot accept type record")));
  tupdesc    = BlessTupleDesc (tupdesc);
  values[0]  = Int64GetDatum ((int64) preCommitCalls);
  values[1]  = Int64GetDatum ((int64) abortCalls);
  values[2]  = Int64GetDatum ((int64) passthroughs);
  values[3]  = Int64GetDatum ((int64) beforeConnectCalls);
  values[4]  = Int64GetDatum ((int64) connectedCalls);
  values[5]  = Int64GetDatum ((int64) disconnectedCalls);
  values[6]  = Int64GetDatum ((int64) beginCalls);
  values[7]  = Int64GetDatum ((int64) twoPhaseBegins);
  values[8]  = Int64GetDatum ((int64) xaOpens);
  values[9]  = Int64GetDatum ((int64) xaStarts);
  values[10] = Int64GetDatum ((int64) xaCommits);
  values[11] = Int64GetDatum ((int64) xaRollbacks);
  /* an older SQL definition (0.2.0) declares the first 8 columns only */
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
  xaOpens            = 0;
  xaStarts           = 0;
  xaCommits          = 0;
  xaRollbacks        = 0;
  PG_RETURN_VOID ();
}
