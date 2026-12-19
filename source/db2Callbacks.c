#include <postgres.h>
#include <utils/elog.h>
#include <access/xact.h>
#include <fmgr.h>
#include "db2_fdw.h"
#include "DB2FdwXaAbi.h"


/** external prototypes */
extern void         db2EndTransaction         (void* arg, int is_commit, int noerror);
extern void         db2EndSubtransaction      (void* arg, int nest_level, int is_commit);
extern void         db2ForgetTransaction      (void* arg);
extern int          db2HasOpenTransaction     (void* arg);
extern int          db2WrittenDatabases       (const char** first, const char** second, int* all_two_phase);
extern int          db2WrittenConnections     (void** conns, int max);
extern int          db2OpenConnections        (void** conns, int max);
extern void         db2ConnectionInfo         (void* arg, int* wrote, int* two_phase, const char** dbserver);

/** local prototypes */
void db2RegisterCallback   (void* arg);
void db2UnregisterCallback (void* arg);
void transactionCallback   (XactEvent event, void *arg);
void subtransactionCallback(SubXactEvent event, SubTransactionId mySubid, SubTransactionId parentSubid, void* arg);
void db2XaBeforeConnect    (const char* dbserver, const char* user, const char* password, const char* jwt_token);
void db2XaConnected        (void* conn, const char* dbserver, const char* user);
void db2XaDisconnected     (void* conn);
int  db2XaEnrolsConnections(void);
void db2XaBegin            (void* conn, int two_phase_commit);
static const DB2FdwXaAbi* db2XaCoordinator (void);
static void db2PreCommit   (void* arg, int is_parallel);
static void db2Abort       (void* arg, int is_parallel);
static void db2CheckCommitGuard (void);
static void db2PrePrepare  (void);

/* set once the commit guard ran for the current transaction, see db2CheckCommitGuard */
static bool commit_guard_done = false;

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

/* db2CheckCommitGuard
 * Handle a transaction that wrote to two or more DB2 databases. Every DB2
 * connection commits on its own, so a failure between two commits would
 * leave one database committed and the other rolled back. If every writing
 * connection runs with two_phase_commit on and db2_fdw_xa offers
 * prepare_transaction (ABI 1.2), the coordinator prepares all of them now
 * (two-phase commit) and finishes them after the local commit. Otherwise the
 * only safe answer is an ERROR before anything is committed; the local
 * transaction then aborts and every connection is rolled back. Reading from
 * any number of databases while writing to at most one is unaffected.
 *
 * db2_fdw registers one transaction callback per connection, so this runs at
 * the first pre-commit callback of a transaction, before any connection has
 * committed, and looks at all connections at once.
 */
static void db2CheckCommitGuard (void) {
  const char*        first         = NULL;
  const char*        second        = NULL;
  int                all_two_phase = 0;
  int                written       = db2WrittenDatabases (&first, &second, &all_two_phase);
  const DB2FdwXaAbi* xa            = NULL;
  const char*        hint          = NULL;

  if (written < 2)
    return;
  xa = all_two_phase ? db2XaCoordinator () : NULL;
  if (xa != NULL && DB2_FDW_XA_HAS (xa, prepare_transaction)) {
    int    n     = db2WrittenConnections (NULL, 0);
    void** conns = palloc (n * sizeof (void*));

    db2WrittenConnections (conns, n);
    if (xa->prepare_transaction ((void* const*) conns, n) == DB2_FDW_XA_HANDLED) {
      pfree (conns);
      return;
    }
    pfree (conns);
  }
  if (!all_two_phase)
    hint = "Write to one DB2 database per transaction, or set two_phase_commit to on for every foreign server involved and load db2_fdw_xa to commit with two-phase commit.";
  else if (db2XaCoordinator () == NULL)
    hint = "Write to one DB2 database per transaction. two_phase_commit is on, but the db2_fdw_xa extension, which would coordinate the commit, is not loaded.";
  else
    hint = "Write to one DB2 database per transaction. The loaded version of db2_fdw_xa does not commit across DB2 databases with two-phase commit.";
  ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED)
                  , errmsg ("cannot commit a transaction that modified data in %d DB2 databases", written)
                  , errdetail ("The transaction modified data in DB2 databases \"%s\" and \"%s\". Committing them one after the other could leave one committed and the other rolled back.", first, second)
                  , errhint ("%s", hint)));
}

/* db2PrePrepare
 * A client runs PREPARE TRANSACTION. The local transaction's outcome is then
 * decided later by COMMIT PREPARED or ROLLBACK PREPARED, possibly in another
 * session, so DB2 data modified here must stay prepared until then. Only
 * db2_fdw_xa can do that (client_prepare, ABI 1.3), and only for connections
 * whose remote transaction began with two_phase_commit on; for any other
 * modification the only safe answer is an ERROR. Connections that only read
 * are committed now: there is nothing to keep.
 *
 * Runs at the first pre-prepare callback of the transaction and handles all
 * connections at once, like db2CheckCommitGuard.
 */
static void db2PrePrepare (void) {
  int                n       = db2OpenConnections (NULL, 0);
  void**             open    = NULL;
  void**             written = NULL;
  int                nwritten = 0;
  const DB2FdwXaAbi* xa      = NULL;
  int                i;

  if (n == 0)
    return;
  open    = palloc (n * sizeof (void*));
  written = palloc (n * sizeof (void*));
  db2OpenConnections (open, n);
  xa = db2XaCoordinator ();
  for (i = 0; i < n; i++) {
    int         wrote     = 0;
    int         two_phase = 0;
    const char* dbserver  = NULL;

    db2ConnectionInfo (open[i], &wrote, &two_phase, &dbserver);
    if (!wrote)
      continue;
    if (!two_phase)
      ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED)
                      , errmsg ("cannot prepare a transaction that modified data in DB2 database \"%s\"", dbserver)
                      , errdetail ("The foreign server used has two_phase_commit off.")
                      , errhint ("Set two_phase_commit to on for every foreign server the transaction modifies data through, and load db2_fdw_xa.")));
    if (xa == NULL || !DB2_FDW_XA_HAS (xa, client_prepare))
      ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED)
                      , errmsg ("cannot prepare a transaction that modified data in DB2 database \"%s\"", dbserver)
                      , errhint ("%s", xa == NULL ? "two_phase_commit is on, but the db2_fdw_xa extension, which would prepare the DB2 data, is not loaded."
                                                  : "The loaded version of db2_fdw_xa does not support PREPARE TRANSACTION.")));
    written[nwritten++] = open[i];
  }
  if (nwritten > 0 && xa->client_prepare ((void* const*) written, nwritten) != DB2_FDW_XA_HANDLED)
    ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED)
                    , errmsg ("cannot prepare a transaction that modified data in DB2")
                    , errdetail ("The db2_fdw_xa coordinator did not prepare the DB2 data.")));
  /* the prepared branches are handled; commit what was only read */
  for (i = 0; i < n; i++)
    db2PreCommit (open[i], 0);
  pfree (written);
  pfree (open);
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

/* db2XaEnrolsConnections
 * True when a coordinator offering before_connect (ABI 1.1) is loaded: it
 * xa_opens every database before connecting, so each new connection is
 * part of DB2's XA environment, which refuses SQL_ATTR_CLIENT_CODEPAGE.
 */
int db2XaEnrolsConnections (void) {
  const DB2FdwXaAbi* xa = db2XaCoordinator ();

  return (xa != NULL && DB2_FDW_XA_HAS (xa, before_connect)) ? 1 : 0;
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
      /* before the first connection commits, check that this transaction may commit at all */
      if (!commit_guard_done) {
        commit_guard_done = true;
        db2CheckCommitGuard ();
      }
      /* remote commit, via the db2_fdw_xa coordinator if one is loaded */
      db2PreCommit (arg, event == XACT_EVENT_PARALLEL_PRE_COMMIT);
    break;
    case XACT_EVENT_PRE_PREPARE:
      /* PREPARE TRANSACTION: once for all connections, see db2PrePrepare */
      if (!commit_guard_done) {
        commit_guard_done = true;
        db2PrePrepare ();
      }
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
  /* the commit guard runs again in the next transaction; every pre-commit
   * callback of this one has run before any of these events */
  if (event != XACT_EVENT_PRE_COMMIT && event != XACT_EVENT_PARALLEL_PRE_COMMIT && event != XACT_EVENT_PRE_PREPARE)
    commit_guard_done = false;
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
