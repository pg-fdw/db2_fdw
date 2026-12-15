#include <postgres.h>
#include <utils/elog.h>
#include <access/xact.h>
#include <fmgr.h>
#include "db2_fdw.h"
#include "DB2FdwXaAbi.h"

/** eternal variables */
extern bool dml_in_transaction;

/** external prototypes */
extern void         db2EndTransaction         (void* arg, int is_commit, int noerror);
extern void         db2EndSubtransaction      (void* arg, int nest_level, int is_commit);
extern void         db2ForgetTransaction      (void* arg);
extern int          db2HasOpenTransaction     (void* arg);

/** local prototypes */
void db2RegisterCallback   (void* arg);
void db2UnregisterCallback (void* arg);
void transactionCallback   (XactEvent event, void *arg);
void subtransactionCallback(SubXactEvent event, SubTransactionId mySubid, SubTransactionId parentSubid, void* arg);
void db2XaBeforeConnect    (const char* dbserver, const char* user, const char* password, const char* jwt_token);
void db2XaConnected        (void* conn, const char* dbserver, const char* user);
void db2XaDisconnected     (void* conn);
void db2XaBegin            (void* conn, int two_phase_commit);
static const DB2FdwXaAbi* db2XaCoordinator (void);
static void db2PreCommit   (void* arg, int is_parallel);
static void db2Abort       (void* arg, int is_parallel);

/* db2XaCoordinator
 * Returns the two-phase commit coordinator published by the optional
 * companion extension db2_fdw_xa, or NULL if it isn't loaded in this backend
 * or isn't compatible with this build (see DB2FdwXaAbi.h). An incompatible
 * coordinator is reported once per backend and then ignored, i.e. db2_fdw
 * behaves as if db2_fdw_xa were not installed.
 */
static const DB2FdwXaAbi* db2XaCoordinator (void) {
  static void**             slot     = NULL;
  static const DB2FdwXaAbi* rejected = NULL;
  const DB2FdwXaAbi*        xa       = NULL;

  if (slot == NULL)
    slot = find_rendezvous_variable (DB2_FDW_XA_RENDEZVOUS);
  xa = (const DB2FdwXaAbi*) *slot;
  if (xa == NULL || xa == rejected)
    return NULL;
  if (xa->magic       != DB2_FDW_XA_ABI_MAGIC
   || xa->abi_major   != DB2_FDW_XA_ABI_MAJOR
   || xa->struct_size <  DB2_FDW_XA_ABI_MIN_SIZE
   || xa->pre_commit  == NULL) {
    rejected = xa;
    if (xa->magic == DB2_FDW_XA_ABI_MAGIC)
      ereport (WARNING, (errmsg ("db2_fdw: ignoring incompatible db2_fdw_xa coordinator")
                        , errdetail ("The coordinator provides ABI %u.%u with a %u byte struct; this db2_fdw requires ABI %d.x with at least %zu bytes."
                                    , (unsigned) xa->abi_major, (unsigned) xa->abi_minor, (unsigned) xa->struct_size
                                    , DB2_FDW_XA_ABI_MAJOR, (size_t) DB2_FDW_XA_ABI_MIN_SIZE)
                        , errhint ("Install db2_fdw and db2_fdw_xa from the same release.")));
    else
      ereport (WARNING, (errmsg ("db2_fdw: ignoring unrecognized value in rendezvous variable \"%s\"", DB2_FDW_XA_RENDEZVOUS)));
    return NULL;
  }
  return xa;
}

/* db2PreCommit
 * Commit one DB2 connection at pre-commit time. If db2_fdw_xa is loaded, its
 * coordinator is consulted first for every connection with an open remote
 * transaction; without it this is exactly the plain one-phase commit.
 */
static void db2PreCommit (void* arg, int is_parallel) {
  const DB2FdwXaAbi* xa = db2HasOpenTransaction (arg) ? db2XaCoordinator () : NULL;

  if (xa != NULL) {
    int verdict = xa->pre_commit (arg, is_parallel);
    if (verdict == DB2_FDW_XA_HANDLED) {
      /* committed through XA: SQLEndTran is not allowed on this connection */
      db2ForgetTransaction (arg);
      return;
    }
    if (verdict != DB2_FDW_XA_PASSTHROUGH)
      ereport (ERROR, (errcode (ERRCODE_FDW_ERROR)
                      , errmsg ("db2_fdw_xa coordinator returned unsupported result %d at pre-commit", verdict)));
  }
  db2EndTransaction (arg, 1, 0);
}

/* db2Abort
 * Roll back one DB2 connection when the local transaction aborts. A
 * coordinator offering abort_branch (ABI 1.1) is consulted first. Runs during
 * abort, so nothing here may raise an ERROR.
 */
static void db2Abort (void* arg, int is_parallel) {
  const DB2FdwXaAbi* xa = db2HasOpenTransaction (arg) ? db2XaCoordinator () : NULL;

  if (xa != NULL && DB2_FDW_XA_HAS (xa, abort_branch)) {
    int verdict = xa->abort_branch (arg, is_parallel);
    if (verdict == DB2_FDW_XA_HANDLED) {
      /* rolled back through XA: SQLEndTran is not allowed on this connection */
      db2ForgetTransaction (arg);
      return;
    }
    if (verdict != DB2_FDW_XA_PASSTHROUGH)
      ereport (WARNING, (errmsg ("db2_fdw_xa coordinator returned unsupported result %d at abort, rolling back with SQLEndTran", verdict)));
  }
  db2EndTransaction (arg, 0, 1);
}

/* db2XaBeforeConnect
 * Called before db2_fdw opens a new DB2 connection. A coordinator offering
 * before_connect (ABI 1.1) must xa_open the database now: DB2 only enrolls
 * connections opened after that. The coordinator may raise an ERROR to
 * refuse the connection.
 */
void db2XaBeforeConnect (const char* dbserver, const char* user, const char* password, const char* jwt_token) {
  const DB2FdwXaAbi* xa = db2XaCoordinator ();

  if (xa != NULL && DB2_FDW_XA_HAS (xa, before_connect))
    xa->before_connect (dbserver, user, password, jwt_token);
}

/* db2XaConnected
 * Called once a new DB2 connection is open and cached.
 */
void db2XaConnected (void* conn, const char* dbserver, const char* user) {
  const DB2FdwXaAbi* xa = db2XaCoordinator ();

  if (xa != NULL && DB2_FDW_XA_HAS (xa, connected))
    xa->connected (conn, dbserver, user);
}

/* db2XaBegin
 * Called when db2_fdw begins a remote transaction on a connection, so a
 * coordinator offering begin_transaction can start its XA branch (xa_start).
 */
void db2XaBegin (void* conn, int two_phase_commit) {
  const DB2FdwXaAbi* xa = db2XaCoordinator ();

  if (xa != NULL && DB2_FDW_XA_HAS (xa, begin_transaction))
    xa->begin_transaction (conn, two_phase_commit);
}

/* db2XaDisconnected
 * Called before a DB2 connection is closed and freed, so the coordinator
 * drops every reference to it.
 */
void db2XaDisconnected (void* conn) {
  const DB2FdwXaAbi* xa = db2XaCoordinator ();

  if (xa != NULL && DB2_FDW_XA_HAS (xa, disconnected))
    xa->disconnected (conn);
}

/* db2RegisterCallback
 * Register a callback for PostgreSQL transaction events.
 */
void db2RegisterCallback (void *arg) {
  db2Entry1("(arg: %x)",arg);
  RegisterXactCallback (transactionCallback, arg);
  RegisterSubXactCallback (subtransactionCallback, arg);
  db2Exit1();
}

/* db2UnregisterCallback
 * Unregister a callback for PostgreSQL transaction events.
 */
void db2UnregisterCallback (void *arg) {
  db2Entry1("(arg: %x)",arg);
  UnregisterXactCallback (transactionCallback, arg);
  UnregisterSubXactCallback (subtransactionCallback, arg);
  db2Exit1();
}

/* transactionCallback
 * Commit or rollback DB2 transactions when appropriate.
 */
void transactionCallback (XactEvent event, void *arg) {
  db2Entry1("(event: %d, arg: %x)", event, arg);
  switch (event) {
    case XACT_EVENT_PRE_COMMIT:
    case XACT_EVENT_PARALLEL_PRE_COMMIT:
      /* remote commit, via the db2_fdw_xa coordinator if one is loaded */
      db2PreCommit (arg, event == XACT_EVENT_PARALLEL_PRE_COMMIT);
    break;
    case XACT_EVENT_PRE_PREPARE:
      ereport (ERROR, (errcode (ERRCODE_FDW_UNABLE_TO_CREATE_EXECUTION), errmsg ("cannot prepare a transaction that used remote tables")));
    break;
    case XACT_EVENT_COMMIT:
    case XACT_EVENT_PREPARE:
    case XACT_EVENT_PARALLEL_COMMIT:
      /*
       * Commit the remote transaction ignoring errors.
       * In 9.3 or higher, the transaction must already be closed, so this does nothing.
       * In 9.2 or lower, this is ok since nothing can have been modified remotely.
       */
      db2EndTransaction (arg, 1, 1);
    break;
    case XACT_EVENT_ABORT:
    case XACT_EVENT_PARALLEL_ABORT:
      /* remote rollback, via the db2_fdw_xa coordinator if one is loaded */
      db2Abort (arg, event == XACT_EVENT_PARALLEL_ABORT);
    break;
  }
  dml_in_transaction = false;
  db2Exit1();
}

/* subtransactionCallback
 * Set or rollback to DB2 savepoints when appropriate.
 */
void subtransactionCallback (SubXactEvent event, SubTransactionId mySubid, SubTransactionId parentSubid, void *arg) {
    db2Entry1();
  /* rollback to the appropriate savepoint on subtransaction abort */
  if (event == SUBXACT_EVENT_ABORT_SUB || event == SUBXACT_EVENT_PRE_COMMIT_SUB)
    db2EndSubtransaction (arg, GetCurrentTransactionNestLevel (), event == SUBXACT_EVENT_PRE_COMMIT_SUB);
  db2Exit1();
}
