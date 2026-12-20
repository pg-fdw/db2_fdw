/*-------------------------------------------------------------------------------
 *
 * xaCoordinator.c
 * Global commit coordinator of db2_fdw_xa, the optional two-phase commit
 * companion extension of db2_fdw (see DISTRIBUTED_TRANSACTIONS.md).
 *
 * It implements ABI 1.3 (DB2FdwXaAbi.h) with DB2's static XA switch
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
 * - A transaction that modified data in two or more databases is committed
 *   with two-phase commit: db2_fdw's commit guard calls prepare_transaction
 *   at the first pre-commit callback. It writes a durable prepare log
 *   ($PGDATA/pg_db2_fdw_xact/<gtrid>, with the local transaction id, which
 *   it forces to be assigned, and a synchronous local commit), then ends and
 *   prepares each database's branch (xa_end + xa_prepare). After the local
 *   commit the coordinator's own transaction callback commits every prepared
 *   branch (xa_commit) and removes the log; failures there are WARNINGs and
 *   keep the log for recovery (Phase 3). If the local transaction aborts
 *   instead, the prepared branches are rolled back.
 * - PREPARE TRANSACTION (client_prepare) prepares the same way, also for a
 *   single database, but leaves the branches prepared: COMMIT PREPARED or
 *   ROLLBACK PREPARED decides the local transaction later, possibly in
 *   another session or after a restart. Where the library is loaded, those
 *   commands run the resolver for the database right away (utility hook);
 *   elsewhere its next pass, or db2_fdw_xa_resolve_now(), finishes them.
 * - Otherwise, at pre-commit a branch is ended and committed in one phase
 *   (xa_end + xa_commit TMONEPHASE); db2_fdw is told the connection is
 *   handled, since SQLEndTran is refused inside a branch (SQL0925N).
 * - On abort a branch is ended and rolled back (xa_end + xa_rollback).
 * - Branches left in doubt (a crash or a lost DB2 connection between the two
 *   phases) are finished by the resolver in xaResolver.c.
 * - db2_fdw_xa.enabled (default on, fixed at session start) turns all of
 *   this off for a session, for installations that put the library into
 *   shared_preload_libraries to run the resolver.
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
#include <access/transam.h>
#include <access/xact.h>
#include <access/xlog.h>
#include <replication/message.h>
#include <storage/fd.h>
#include <storage/proc.h>
#include <tcop/utility.h>
#include <utils/guc.h>
#include <utils/memutils.h>
#include <sys/stat.h>
#include <unistd.h>
#include "DB2FdwXaAbi.h"
#include "xa.h"

PG_MODULE_MAGIC;

/* DB2_FDW_XA_VERSION comes from default_version in db2_fdw_xa.control (Makefile) */
#ifndef DB2_FDW_XA_VERSION
#error "DB2_FDW_XA_VERSION is not defined: build db2_fdw_xa with its Makefile"
#endif

extern PGDLLEXPORT void _PG_init (void);
PG_FUNCTION_INFO_V1(db2_fdw_xa_stats);
PG_FUNCTION_INFO_V1(db2_fdw_xa_reset_stats);

static int  xaPreCommit     (void* branch, int is_parallel);
static void xaBeforeConnect (const char* dbserver, const char* user, const char* password, const char* jwt_token);
static void xaConnected     (void* branch, const char* dbserver, const char* user);
static void xaDisconnected  (void* branch);
static int  xaAbortBranch   (void* branch, int is_parallel);
static void xaBeginTransaction (void* branch, int two_phase_commit);
static int  xaPrepareTransaction (void* const* branches, int n);
static int  xaClientPrepare (void* const* branches, int n);
static void xaProcessUtility (PlannedStmt* pstmt, const char* queryString, bool readOnlyTree, ProcessUtilityContext context,
                              ParamListInfo params, QueryEnvironment* queryEnv, DestReceiver* dest, QueryCompletion* qc);
static void xaXactCallback  (XactEvent event, void* arg);

/* ---- per-backend state ---- */

/* what a resource manager's database does in the current local transaction */
typedef enum { RM_UNUSED = 0, RM_LOCAL, RM_BRANCH } RmMode;
/* state of the XA branch of the current local transaction */
typedef enum { BR_NONE = 0, BR_STARTED, BR_ENDED, BR_PREPARED, BR_DONE } BranchState;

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
static uint64 xaPrepares         = 0;

/* the prepare log of the current transaction, while it has prepared branches */
static bool   logPending = false;
static char   logPath[MAXPGPATH];

/* the next ProcessUtility hook in the chain */
static ProcessUtility_hook_type prevProcessUtility = NULL;

/* db2_fdw_xa.inject_failure: for tests only, see _PG_init */
static char*  injectFailure = NULL;

/* db2_fdw_xa.enabled: coordinate DB2 transactions in this session */
bool          xaEnabled     = true;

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
  .prepare_transaction = xaPrepareTransaction,
  .client_prepare   = xaClientPrepare,
};

/* _PG_init
 * Publish the coordinator through the rendezvous variable db2_fdw looks up.
 */
void _PG_init (void) {
  void** slot = find_rendezvous_variable (DB2_FDW_XA_RENDEZVOUS);

  if (*slot != NULL && *slot != (void*) &coordinator)
    ereport (WARNING, (errmsg ("db2_fdw_xa: replacing a coordinator already registered as \"%s\"", DB2_FDW_XA_RENDEZVOUS)));
  *slot = (void*) &coordinator;

  /* finishes prepared branches after the local commit or abort */
  RegisterXactCallback (xaXactCallback, NULL);
  /* finishes them after COMMIT PREPARED or ROLLBACK PREPARED */
  prevProcessUtility  = ProcessUtility_hook;
  ProcessUtility_hook = xaProcessUtility;

  DefineCustomBoolVariable ("db2_fdw_xa.enabled",
                            "Coordinates the session's DB2 transactions through XA.",
                            "When off, the session does not open DB2 databases for XA and refuses foreign servers "
                            "with two_phase_commit on. Fixed at session start, e.g. per database or role while "
                            "db2_fdw_xa is in shared_preload_libraries for the in-doubt resolver.",
                            &xaEnabled, true, PGC_BACKEND, 0, NULL, NULL, NULL);
  DefineCustomStringVariable ("db2_fdw_xa.inject_failure",
                              "Simulates a failure during two-phase commit (for tests only).",
                              "\"prepare\": the transaction fails after preparing the first database; "
                              "\"commit\": after the local commit, the prepared branches are not committed (they stay in doubt); "
                              "\"abort_after_prepare\": the transaction fails after preparing every database, and the abort "
                              "leaves the branches prepared; \"pause_after_prepare\", \"pause_before_commit\": sleep 60 s "
                              "there (to kill the backend).",
                              &injectFailure, "", PGC_SUSET, GUC_NOT_IN_SAMPLE, NULL, NULL, NULL);
  xaResolverInit ();
  #if PG_VERSION_NUM >= 150000
  MarkGUCPrefixReserved ("db2_fdw_xa");
  #else
  EmitWarningsOnPlaceholders ("db2_fdw_xa");
  #endif
}

/* injected
 * Is the test failure "what" requested through db2_fdw_xa.inject_failure?
 */
bool xaInjected (const char* what) {
  return injectFailure != NULL && strcmp (injectFailure, what) == 0;
}

/* ---- helpers ---- */

/* xaResult
 * Name of an XA return code, for messages.
 */
const char* xaResult (int rc) {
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
  if (!xaEnabled)
    return;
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
  if (i < 0 || !xaEnabled)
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
  if (!xaEnabled) {
    if (two_phase_commit)
      ereport (ERROR, (errcode (ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE)
                      , errmsg ("foreign server has two_phase_commit on, but db2_fdw_xa.enabled is off in this session")
                      , errhint ("Set db2_fdw_xa.enabled to on for this database or role (it takes effect for new sessions).")));
    return;
  }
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

  /* gtrid: system identifier, backend start time and pid, local transaction
   * (unique also across server restarts, where prepared branches survive);
   * bqual: RM. All databases of one local transaction share the gtrid. */
  memset (&rm->xid, 0, sizeof (XID));
  rm->xid.formatID     = DB2_FDW_XA_FORMAT_ID;
  rm->xid.gtrid_length = snprintf (rm->xid.data, MAXGTRIDSIZE, "pg-%016llx-%llx-%d-%u", (unsigned long long) GetSystemIdentifier (), (unsigned long long) MyStartTime, MyProcPid, (unsigned) rm->lxid);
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
  /* prepared by prepare_transaction (finished after the local commit), or
   * another connection to the same database committed the branch already */
  if (rm->state == BR_PREPARED || rm->state == BR_DONE)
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
  /* a database read only, or the only one written: one phase never splits
   * a transaction (two or more written ones went through prepare_transaction) */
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
  /* a prepared branch is rolled back by xaXactCallback */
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

/* ---- two-phase commit ---- */

/* checkLogValue
 * Values in the prepare log are separated by blanks, one entry per line.
 */
static void checkLogValue (const char* what, const char* value) {
  if (value[0] == '\0' || strpbrk (value, " \t\r\n") != NULL)
    ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED)
                    , errmsg ("db2_fdw_xa cannot log %s \"%s\" for two-phase commit", what, value)
                    , errdetail ("The value must be non-empty and contain no white space.")));
}

/* writePrepareLog
 * Durably write the prepare log of the current transaction before any
 * branch is prepared: everything recovery (Phase 3) needs to finish the
 * branches if the backend or server dies between prepare and commit. Its
 * outcome is the local transaction's: "xid" committed means commit every
 * branch, otherwise roll them back.
 *   db2_fdw_xa prepare log 1
 *   gtrid <gtrid>
 *   xid <full local transaction id>
 *   database <oid>
 *   role <oid>
 *   branch <formatID> <bqual> <dbserver> <DB2 user>     (one per database)
 */
static void writePrepareLog (XaRm** prm, int n, const char* gtrid) {
  StringInfoData buf;
  char           tmpPath[MAXPGPATH];
  int            fd;
  int            i;
  struct stat    st;

  initStringInfo (&buf);
  appendStringInfo (&buf, "db2_fdw_xa prepare log 1\ngtrid %s\nxid " UINT64_FORMAT "\ndatabase %u\nrole %u\n",
                    gtrid, U64FromFullTransactionId (GetTopFullTransactionId ()), MyDatabaseId, GetUserId ());
  for (i = 0; i < n; i++) {
    checkLogValue ("dbserver", prm[i]->dbserver);
    checkLogValue ("DB2 user", prm[i]->user[0] != '\0' ? prm[i]->user : "-");
    appendStringInfo (&buf, "branch %ld %.*s %s %s\n", prm[i]->xid.formatID, (int) prm[i]->xid.bqual_length,
                      prm[i]->xid.data + prm[i]->xid.gtrid_length, prm[i]->dbserver, prm[i]->user[0] != '\0' ? prm[i]->user : "-");
  }

  if (stat (XA_LOG_DIR, &st) != 0) {
    if (MakePGDirectory (XA_LOG_DIR) != 0 && errno != EEXIST)
      ereport (ERROR, (errcode_for_file_access (), errmsg ("db2_fdw_xa could not create directory \"%s\": %m", XA_LOG_DIR)));
    fsync_fname (".", true);
  }
  snprintf (logPath, MAXPGPATH, "%s/%s", XA_LOG_DIR, gtrid);
  snprintf (tmpPath, MAXPGPATH, "%s.tmp", logPath);
  fd = OpenTransientFile (tmpPath, O_CREAT | O_TRUNC | O_WRONLY | PG_BINARY);
  if (fd < 0)
    ereport (ERROR, (errcode_for_file_access (), errmsg ("db2_fdw_xa could not create file \"%s\": %m", tmpPath)));
  errno = 0;
  if (write (fd, buf.data, buf.len) != buf.len || pg_fsync (fd) != 0) {
    int save_errno = errno ? errno : ENOSPC;

    CloseTransientFile (fd);
    unlink (tmpPath);
    errno = save_errno;
    ereport (ERROR, (errcode_for_file_access (), errmsg ("db2_fdw_xa could not write file \"%s\": %m", tmpPath)));
  }
  CloseTransientFile (fd);
  pfree (buf.data);
  /* rename and fsync the directory, or fail */
  if (durable_rename (tmpPath, logPath, ERROR) != 0)
    ereport (ERROR, (errcode_for_file_access (), errmsg ("db2_fdw_xa could not rename file \"%s\": %m", tmpPath)));
  logPending = true;
}

/* prepareBranches
 * Phase one of two-phase commit: write the prepare log, then end and
 * prepare the branch of every database written. A database that turns out
 * read-only (XA_RDONLY) needs no commit. Any failure raises an ERROR; the
 * abort then rolls back what was prepared. Passes back a transaction that
 * wrote to fewer than "minDatabases" databases, or to a database outside a
 * branch.
 */
static int prepareBranches (void* const* branches, int n, int minDatabases) {
  XaRm**    prm   = palloc (n * sizeof (XaRm*));
  int       nprm  = 0;
  int       i;
  int       j;
  char      gtrid[MAXGTRIDSIZE + 1];

  if (IsInParallelMode ())
    ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED)
                    , errmsg ("db2_fdw_xa cannot run two-phase commit in parallel mode")));
  /* the databases written, each once */
  for (i = 0; i < n; i++) {
    XaRm* rm = rmOfBranch (branches[i]);

    if (rm == NULL)
      return DB2_FDW_XA_PASSTHROUGH;
    rmSync (rm);
    if (rm->mode != RM_BRANCH || rm->state != BR_STARTED)
      return DB2_FDW_XA_PASSTHROUGH;
    for (j = 0; j < nprm && prm[j] != rm; j++)
      ;
    if (j == nprm)
      prm[nprm++] = rm;
  }
  if (nprm < minDatabases)
    return DB2_FDW_XA_PASSTHROUGH;

  /* The local commit decides the outcome: it needs a transaction id, and its
   * commit record must be flushed before any branch is committed. The id
   * must also be in flushed WAL before the log names it: assigning it writes
   * no WAL, and a transaction that changed only DB2 data writes none with
   * it, so after a crash PostgreSQL would hand out the same id again, and an
   * unrelated transaction's outcome would decide this log. A transactional
   * WAL record with the id makes crash recovery advance past it, and the
   * crashed transaction then reads as aborted. */
  memcpy (gtrid, prm[0]->xid.data, prm[0]->xid.gtrid_length);
  gtrid[prm[0]->xid.gtrid_length] = '\0';
  (void) GetTopFullTransactionId ();
  ForceSyncCommit ();
  #if PG_VERSION_NUM >= 170000
  XLogFlush (LogLogicalMessage ("db2_fdw_xa", gtrid, strlen (gtrid), true, true));
  #else
  XLogFlush (LogLogicalMessage ("db2_fdw_xa", gtrid, strlen (gtrid), true));
  #endif
  writePrepareLog (prm, nprm, gtrid);

  for (i = 0; i < nprm; i++) {
    XaRm* rm = prm[i];
    int   rc;

    if (i == nprm - 1 && xaInjected ("prepare"))
      ereport (ERROR, (errcode (ERRCODE_TRANSACTION_ROLLBACK)
                      , errmsg ("db2_fdw_xa could not prepare the XA branch on database \"%s\": injected failure", rm->dbserver)));
    rc = db2xa_switch_static_std.xa_end_entry (&rm->xid, rm->rmid, TMSUCCESS);
    if (rc != XA_OK) {
      rm->state = (rc >= XA_RBBASE && rc <= XA_RBEND) ? BR_DONE : BR_ENDED;
      ereport (ERROR, (errcode (ERRCODE_TRANSACTION_ROLLBACK)
                      , errmsg ("db2_fdw_xa could not end the XA branch on database \"%s\": %s", rm->dbserver, xaResult (rc))));
    }
    rm->state = BR_ENDED;
    rc = db2xa_switch_static_std.xa_prepare_entry (&rm->xid, rm->rmid, TMNOFLAGS);
    if (rc == XA_RDONLY) {
      rm->state = BR_DONE;
      continue;
    }
    if (rc != XA_OK) {
      if (rc >= XA_RBBASE && rc <= XA_RBEND)
        rm->state = BR_DONE;
      ereport (ERROR, (errcode (ERRCODE_TRANSACTION_ROLLBACK)
                      , errmsg ("db2_fdw_xa could not prepare the XA branch on database \"%s\": %s", rm->dbserver, xaResult (rc))));
    }
    xaPrepares++;
    rm->state = BR_PREPARED;
  }
  pfree (prm);
  if (xaInjected ("pause_after_prepare"))
    pg_usleep (60L * 1000000L);
  if (xaInjected ("abort_after_prepare"))
    ereport (ERROR, (errcode (ERRCODE_TRANSACTION_ROLLBACK)
                    , errmsg ("db2_fdw_xa failed after preparing the XA branches: injected failure")));
  return DB2_FDW_XA_HANDLED;
}

/* xaPrepareTransaction
 * Two-phase commit for a transaction that modified data in two or more
 * databases (ABI 1.2, called by db2_fdw's commit guard). xaXactCallback
 * finishes the branches after the local commit or abort.
 */
static int xaPrepareTransaction (void* const* branches, int n) {
  return prepareBranches (branches, n, 2);
}

/* xaClientPrepare
 * PREPARE TRANSACTION of a transaction that modified data in one or more
 * databases (ABI 1.3). The branches stay prepared after the local PREPARE
 * TRANSACTION; the prepare log names the local transaction, so the resolver
 * leaves them alone while it is prepared ("in progress") and finishes them
 * once COMMIT PREPARED or ROLLBACK PREPARED has decided it.
 */
static int xaClientPrepare (void* const* branches, int n) {
  return prepareBranches (branches, n, 1);
}

/* xaXactCallback
 * Phase two: after the local commit, commit every prepared branch; after an
 * abort, roll them back. The local transaction is already decided here, so
 * failures are WARNINGs and keep the prepare log for recovery (Phase 3).
 * After PREPARE TRANSACTION the branches stay prepared, and so does the log.
 */
static void xaXactCallback (XactEvent event, void* arg) {
  bool commit = false;
  bool clean  = true;
  int  i;

  if (event == XACT_EVENT_PREPARE) {
    if (logPending) {
      for (i = 0; i < nrms; i++)
        if (rms[i].state == BR_PREPARED)
          rms[i].state = BR_DONE;
      logPending = false;
    }
    return;
  }
  if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_COMMIT)
    commit = true;
  else if (event != XACT_EVENT_ABORT && event != XACT_EVENT_PARALLEL_ABORT)
    return;
  if (!logPending)
    return;
  for (i = 0; i < nrms; i++) {
    XaRm* rm = &rms[i];
    int   rc;

    if (rm->state != BR_PREPARED)
      continue;
    if (commit) {
      if (xaInjected ("commit")) {
        ereport (WARNING, (errmsg ("db2_fdw_xa did not commit the prepared XA branch on database \"%s\": injected failure", rm->dbserver)
                          , errdetail ("The branch stays prepared; prepare log \"%s\".", logPath)));
        clean = false;
        rm->state = BR_DONE;
        continue;
      }
      if (xaInjected ("pause_before_commit"))
        pg_usleep (60L * 1000000L);
      rc = db2xa_switch_static_std.xa_commit_entry (&rm->xid, rm->rmid, TMNOFLAGS);
      /* XAER_NOTA: the in-doubt resolver already finished it */
      if (rc == XA_OK || rc == XA_HEURCOM || rc == XAER_NOTA)
        xaCommits++;
      else {
        ereport (WARNING, (errmsg ("db2_fdw_xa could not commit the prepared XA branch on database \"%s\": %s", rm->dbserver, xaResult (rc))
                          , errdetail ("The local transaction committed; the branch stays prepared until it is committed. Prepare log \"%s\".", logPath)));
        clean = false;
      }
    } else {
      if (xaInjected ("abort_after_prepare")) {
        ereport (WARNING, (errmsg ("db2_fdw_xa did not roll back the prepared XA branch on database \"%s\": injected failure", rm->dbserver)
                          , errdetail ("The branch stays prepared; prepare log \"%s\".", logPath)));
        clean = false;
        rm->state = BR_DONE;
        continue;
      }
      rc = db2xa_switch_static_std.xa_rollback_entry (&rm->xid, rm->rmid, TMNOFLAGS);
      if (rc == XA_OK || rc == XAER_NOTA || (rc >= XA_RBBASE && rc <= XA_RBEND))
        xaRollbacks++;
      else {
        ereport (WARNING, (errmsg ("db2_fdw_xa could not roll back the prepared XA branch on database \"%s\": %s", rm->dbserver, xaResult (rc))
                          , errdetail ("The local transaction aborted; the branch stays prepared until it is rolled back. Prepare log \"%s\".", logPath)));
        clean = false;
      }
    }
    rm->state = BR_DONE;
  }
  if (clean && unlink (logPath) != 0 && errno != ENOENT)
    ereport (WARNING, (errcode_for_file_access (), errmsg ("db2_fdw_xa could not remove file \"%s\": %m", logPath)));
  logPending = false;
}

/* xaProcessUtility
 * After COMMIT PREPARED or ROLLBACK PREPARED, finish the XA branches the
 * transaction left prepared (if it was one of ours): the resolver runs for
 * this database and decides by the now known local outcome. If that fails,
 * its periodic pass or db2_fdw_xa_resolve_now() finishes them later.
 */
static void xaProcessUtility (PlannedStmt* pstmt, const char* queryString, bool readOnlyTree, ProcessUtilityContext context,
                              ParamListInfo params, QueryEnvironment* queryEnv, DestReceiver* dest, QueryCompletion* qc) {
  Node* parsetree = pstmt->utilityStmt;
  bool  finish    = false;

  if (IsA (parsetree, TransactionStmt)) {
    TransactionStmtKind kind = ((TransactionStmt*) parsetree)->kind;

    finish = kind == TRANS_STMT_COMMIT_PREPARED || kind == TRANS_STMT_ROLLBACK_PREPARED;
  }
  if (prevProcessUtility != NULL)
    prevProcessUtility (pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
  else
    standard_ProcessUtility (pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
  if (finish && xaHasLogs (MyDatabaseId) && !xaResolveDatabase (MyDatabaseId))
    ereport (WARNING, (errmsg ("db2_fdw_xa could not run the in-doubt resolver for this database")
                      , errhint ("The XA branches of the prepared transaction may still be prepared in DB2; run SELECT db2_fdw_xa_resolve_now() or wait for the next periodic pass.")));
}

/* ---- SQL functions ---- */

/* db2_fdw_xa_stats
 * Returns the per-backend counters: the calls db2_fdw made into the
 * coordinator, the branches passed back for SQLEndTran, and the XA calls made.
 */
Datum db2_fdw_xa_stats (PG_FUNCTION_ARGS) {
  TupleDesc tupdesc;
  Datum     values[13];
  bool      nulls[13];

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
  values[12] = Int64GetDatum ((int64) xaPrepares);
  /* an older SQL definition declares fewer columns; the extra values are ignored */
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
  xaPrepares         = 0;
  PG_RETURN_VOID ();
}
