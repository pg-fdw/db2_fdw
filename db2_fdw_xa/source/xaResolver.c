/*-------------------------------------------------------------------------------
 *
 * xaResolver.c
 * In-doubt resolution of db2_fdw_xa (Phase 3, see DISTRIBUTED_TRANSACTIONS.md).
 *
 * A prepare log ($PGDATA/pg_db2_fdw_xact/<gtrid>, written by xaCoordinator.c
 * before any branch is prepared) that is still there after its transaction
 * ended means some branches may be left prepared: the backend or the server
 * died between the two phases, or DB2 could not be reached for the second
 * one. The log's local transaction decides the outcome: committed, commit
 * every branch; aborted (also: in progress when the server crashed), roll
 * them back. A transaction still in progress is left alone.
 *
 * - The resolver is a background worker per database (a log names its
 *   database, whose user mappings hold the DB2 passwords). It xa_opens each
 *   branch's DB2 database, finishes the branch with xa_commit or xa_rollback
 *   (XAER_NOTA: already finished, e.g. by the owning backend or DB2), and
 *   removes the log once every branch is finished.
 * - db2_fdw_xa_resolve_now() starts one resolver per database with logs and
 *   waits for them; it needs no shared_preload_libraries.
 * - With db2_fdw_xa in shared_preload_libraries a launcher worker does the
 *   same at server start (removing *.tmp files of interrupted log writes) and
 *   then every db2_fdw_xa.resolve_interval seconds.
 * - db2_fdw_xa_prepare_logs() lists the logs (db2_fdw_xa_in_doubt() in SQL
 *   adds the status), db2_fdw_xa_forget() removes one without touching DB2.
 *
 *-------------------------------------------------------------------------------
 */
#include <postgres.h>
#include <fmgr.h>
#include <funcapi.h>
#include <miscadmin.h>
#include <pgstat.h>
#include <access/transam.h>
#include <access/xact.h>
#include <catalog/pg_type.h>
#include <executor/spi.h>
#include <postmaster/bgworker.h>
#include <postmaster/interrupt.h>
#include <storage/fd.h>
#include <storage/ipc.h>
#include <tcop/tcopprot.h>
#include <storage/latch.h>
#include <utils/acl.h>
#include <utils/array.h>
#include <utils/builtins.h>
#include <utils/guc.h>
#include <utils/snapmgr.h>
#include <utils/timestamp.h>
#include <utils/tuplestore.h>
#include <utils/xid8.h>
#include <sys/stat.h>
#include <unistd.h>
#include "xa.h"

PG_FUNCTION_INFO_V1(db2_fdw_xa_prepare_logs);
PG_FUNCTION_INFO_V1(db2_fdw_xa_resolve_now);
PG_FUNCTION_INFO_V1(db2_fdw_xa_forget);
PG_FUNCTION_INFO_V1(db2_fdw_xa_xact_status);
PGDLLEXPORT void db2_fdw_xa_launcher_main (Datum arg);
PGDLLEXPORT void db2_fdw_xa_resolver_main (Datum arg);

/* db2_fdw_xa.resolve_interval: seconds between the launcher's passes */
static int resolveInterval = 60;

#define XA_MAX_BRANCHES 64
#define XA_MAX_VALUE    256

/* one parsed prepare log */
typedef struct {
  char   gtrid[MAXGTRIDSIZE + 1];
  uint64 xid;
  Oid    dboid;
  Oid    roleid;
  int    nbranches;
  struct {
    long formatID;
    char bqual[MAXBQUALSIZE + 1];
    char dbserver[XA_MAX_VALUE];
    char user[XA_MAX_VALUE];       /* "-" for none */
  } branch[XA_MAX_BRANCHES];
} XaLog;

/* xaResolverInit
 * Called from _PG_init: define the resolver's settings and, while the
 * library is preloaded, register the launcher.
 */
void xaResolverInit (void) {
  BackgroundWorker worker;

  DefineCustomIntVariable ("db2_fdw_xa.resolve_interval",
                           "Seconds between two passes of the in-doubt resolver launcher.",
                           "Only used with db2_fdw_xa in shared_preload_libraries.",
                           &resolveInterval, 60, 1, 86400, PGC_SIGHUP, GUC_UNIT_S, NULL, NULL, NULL);
  if (!process_shared_preload_libraries_in_progress)
    return;
  memset (&worker, 0, sizeof (worker));
  worker.bgw_flags        = BGWORKER_SHMEM_ACCESS;
  worker.bgw_start_time   = BgWorkerStart_RecoveryFinished;
  worker.bgw_restart_time = 10;
  snprintf (worker.bgw_library_name, BGW_MAXLEN, "db2_fdw_xa");
  snprintf (worker.bgw_function_name, BGW_MAXLEN, "db2_fdw_xa_launcher_main");
  snprintf (worker.bgw_name, BGW_MAXLEN, "db2_fdw_xa in-doubt launcher");
  snprintf (worker.bgw_type, BGW_MAXLEN, "db2_fdw_xa launcher");
  RegisterBackgroundWorker (&worker);
}

/* ---- prepare logs ---- */

/* isLogName
 * Prepare logs are named by their gtrid ("pg-..."); *.tmp files are logs
 * whose write was interrupted.
 */
static bool isLogName (const char* name) {
  return strncmp (name, "pg-", 3) == 0 && strchr (name, '.') == NULL && strlen (name) <= MAXGTRIDSIZE;
}

/* listLogs
 * Names of the prepare logs, as a List of palloc'd strings.
 */
static List* listLogs (void) {
  List*          names = NIL;
  DIR*           dir   = AllocateDir (XA_LOG_DIR);
  struct dirent* de;

  if (dir == NULL)
    return NIL;          /* no two-phase commit ever ran */
  while ((de = ReadDir (dir, XA_LOG_DIR)) != NULL)
    if (isLogName (de->d_name))
      names = lappend (names, pstrdup (de->d_name));
  FreeDir (dir);
  return names;
}

/* removeTmpFiles
 * Remove *.tmp files: writes interrupted by a crash, no branch was prepared
 * for them (the rename comes first). Only safe while no backend writes one,
 * i.e. at server start.
 */
static void removeTmpFiles (void) {
  DIR*           dir = AllocateDir (XA_LOG_DIR);
  struct dirent* de;
  char           path[MAXPGPATH];

  if (dir == NULL)
    return;
  while ((de = ReadDir (dir, XA_LOG_DIR)) != NULL) {
    size_t len = strlen (de->d_name);

    if (len > 4 && strcmp (de->d_name + len - 4, ".tmp") == 0) {
      snprintf (path, MAXPGPATH, "%s/%s", XA_LOG_DIR, de->d_name);
      if (unlink (path) == 0)
        ereport (LOG, (errmsg ("db2_fdw_xa removed incomplete prepare log \"%s\"", path)));
    }
  }
  FreeDir (dir);
}

/* readLog
 * Parse a prepare log (format: see writePrepareLog() in xaCoordinator.c).
 * Returns false, with a WARNING, if it cannot be read or is malformed.
 */
static bool readLog (const char* name, XaLog* log, time_t* mtime) {
  char        path[MAXPGPATH];
  char        line[1024];
  FILE*       f;
  bool        ok = true;
  int         lineno = 0;
  struct stat st;

  memset (log, 0, sizeof (XaLog));
  snprintf (path, MAXPGPATH, "%s/%s", XA_LOG_DIR, name);
  f = AllocateFile (path, "r");
  if (f == NULL) {
    if (errno != ENOENT)       /* removed meanwhile: finished */
      ereport (WARNING, (errcode_for_file_access (), errmsg ("db2_fdw_xa could not open prepare log \"%s\": %m", path)));
    return false;
  }
  if (mtime != NULL)
    *mtime = fstat (fileno (f), &st) == 0 ? st.st_mtime : 0;
  while (ok && fgets (line, sizeof (line), f) != NULL) {
    unsigned long long xid;
    unsigned int       oid;
    long               fmt;
    char               bqual[MAXBQUALSIZE + 1];
    char               dbserver[XA_MAX_VALUE];
    char               user[XA_MAX_VALUE];

    lineno++;
    if (lineno == 1)
      ok = strcmp (line, "db2_fdw_xa prepare log 1\n") == 0;
    else if (sscanf (line, "gtrid %64s", log->gtrid) == 1)
      ;
    else if (sscanf (line, "xid %llu", &xid) == 1)
      log->xid = (uint64) xid;
    else if (sscanf (line, "database %u", &oid) == 1)
      log->dboid = (Oid) oid;
    else if (sscanf (line, "role %u", &oid) == 1)
      log->roleid = (Oid) oid;
    else if (sscanf (line, "branch %ld %64s %255s %255s", &fmt, bqual, dbserver, user) == 4 && log->nbranches < XA_MAX_BRANCHES) {
      log->branch[log->nbranches].formatID = fmt;
      strlcpy (log->branch[log->nbranches].bqual, bqual, MAXBQUALSIZE + 1);
      strlcpy (log->branch[log->nbranches].dbserver, dbserver, XA_MAX_VALUE);
      strlcpy (log->branch[log->nbranches].user, user, XA_MAX_VALUE);
      log->nbranches++;
    } else
      ok = false;
  }
  FreeFile (f);
  if (ok)
    ok = strcmp (log->gtrid, name) == 0 && log->xid != 0 && OidIsValid (log->dboid) && log->nbranches > 0;
  if (!ok)
    ereport (WARNING, (errmsg ("db2_fdw_xa cannot parse prepare log \"%s\" (line %d)", path, lineno)
                      , errhint ("Resolve its branches by hand and remove it with db2_fdw_xa_forget().")));
  return ok;
}

/* logDatabases
 * Distinct databases named by the prepare logs, as an OID List.
 */
static List* logDatabases (void) {
  List*     dbs = NIL;
  ListCell* lc;
  XaLog*    log = palloc (sizeof (XaLog));

  foreach (lc, listLogs ())
    if (readLog ((char*) lfirst (lc), log, NULL))
      dbs = list_append_unique_oid (dbs, log->dboid);
  pfree (log);
  return dbs;
}

/* ---- starting resolvers ---- */

/* runResolver
 * Start the resolver for one database and wait until it exits. Returns
 * false if no worker slot was free.
 */
static bool runResolver (Oid dboid) {
  BackgroundWorker        worker;
  BackgroundWorkerHandle* handle;

  memset (&worker, 0, sizeof (worker));
  worker.bgw_flags        = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
  worker.bgw_start_time   = BgWorkerStart_RecoveryFinished;
  worker.bgw_restart_time = BGW_NEVER_RESTART;
  worker.bgw_main_arg     = ObjectIdGetDatum (dboid);
  worker.bgw_notify_pid   = MyProcPid;
  snprintf (worker.bgw_library_name, BGW_MAXLEN, "db2_fdw_xa");
  snprintf (worker.bgw_function_name, BGW_MAXLEN, "db2_fdw_xa_resolver_main");
  snprintf (worker.bgw_name, BGW_MAXLEN, "db2_fdw_xa in-doubt resolver for database %u", dboid);
  snprintf (worker.bgw_type, BGW_MAXLEN, "db2_fdw_xa resolver");
  if (!RegisterDynamicBackgroundWorker (&worker, &handle))
    return false;
  /* poll instead of WaitForBackgroundWorkerShutdown(): its wake-up was seen
   * to get lost in the launcher right after a crash restart */
  for (;;) {
    pid_t pid;

    CHECK_FOR_INTERRUPTS ();
    if (GetBackgroundWorkerPid (handle, &pid) == BGWH_STOPPED)
      break;
    (void) WaitLatch (MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1000L, PG_WAIT_EXTENSION);
    ResetLatch (MyLatch);
  }
  return true;
}

/* xaHasLogs
 * Is there a prepare log for the database?
 */
bool xaHasLogs (Oid dboid) {
  return list_member_oid (logDatabases (), dboid);
}

/* xaResolveDatabase
 * Run the resolver for one database and wait until it is done. Returns
 * false if no worker slot was free.
 */
bool xaResolveDatabase (Oid dboid) {
  return runResolver (dboid);
}

/* db2_fdw_xa_launcher_main
 * Static worker (shared_preload_libraries only): runs the resolvers at server
 * start and then periodically.
 */
void db2_fdw_xa_launcher_main (Datum arg) {
  bool first = true;

  /* die: a shutdown must also end the wait in runResolver() */
  pqsignal (SIGHUP, SignalHandlerForConfigReload);
  pqsignal (SIGTERM, die);
  BackgroundWorkerUnblockSignals ();

  for (;;) {
    ListCell* lc;

    CHECK_FOR_INTERRUPTS ();
    if (ConfigReloadPending) {
      ConfigReloadPending = false;
      ProcessConfigFile (PGC_SIGHUP);
    }
    if (first) {
      removeTmpFiles ();
      first = false;
    }
    foreach (lc, logDatabases ()) {
      CHECK_FOR_INTERRUPTS ();
      if (!runResolver (lfirst_oid (lc)))
        ereport (WARNING, (errmsg ("db2_fdw_xa could not start an in-doubt resolver: no free background worker slot")
                          , errhint ("Increase max_worker_processes.")));
    }
    (void) WaitLatch (MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, resolveInterval * 1000L, PG_WAIT_EXTENSION);
    ResetLatch (MyLatch);
  }
}

/* ---- the resolver ---- */

/* one xa_open'ed DB2 database in the resolver */
typedef struct {
  char dbserver[XA_MAX_VALUE];
  int  rmid;                         /* 0: xa_open failed */
} ResRm;

static ResRm resRms[XA_MAX_BRANCHES];
static int   nresRms = 0;

/* spiText
 * First column of the first row of an SPI query with up to two arguments, or NULL.
 */
static char* spiText (const char* sql, int nargs, Oid* types, Datum* values) {
  if (SPI_execute_with_args (sql, nargs, types, values, NULL, true, 1) != SPI_OK_SELECT || SPI_processed == 0)
    return NULL;
  return SPI_getvalue (SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
}

/* xactStatus
 * pg_xact_status() of a full transaction id: "committed", "aborted",
 * "in progress", or NULL if it is too old to tell.
 */
static char* xactStatus (uint64 xid) {
  Oid   types[1] = { TEXTOID };
  Datum values[1];
  char  buf[32];

  snprintf (buf, sizeof (buf), UINT64_FORMAT, xid);
  values[0] = CStringGetTextDatum (buf);
  return spiText ("SELECT pg_catalog.pg_xact_status($1::pg_catalog.xid8)", 1, types, values);
}

/* openRm
 * xa_open a DB2 database for the resolver, with the password from the user
 * mapping of a db2_fdw foreign server for it: the logged role's own mapping
 * first, then PUBLIC's, with the logged DB2 user. Returns the rmid, or 0.
 */
static int openRm (const char* dbserver, const char* user, Oid roleid) {
  Oid            types[2]  = { OIDOID, TEXTOID };
  Datum          values[2];
  const char*    password  = NULL;
  bool           found     = false;
  uint64         r;
  int            i;
  int            rc;
  StringInfoData info;

  for (i = 0; i < nresRms; i++)
    if (pg_strcasecmp (resRms[i].dbserver, dbserver) == 0)
      return resRms[i].rmid;
  if (nresRms == XA_MAX_BRANCHES)
    return 0;

  values[0] = ObjectIdGetDatum (roleid);
  values[1] = CStringGetTextDatum (dbserver);
  if (SPI_execute_with_args (
        "SELECT um.umoptions FROM pg_catalog.pg_user_mapping um"
        "  JOIN pg_catalog.pg_foreign_server s ON s.oid = um.umserver"
        "  JOIN pg_catalog.pg_foreign_data_wrapper w ON w.oid = s.srvfdw"
        " WHERE w.fdwname = 'db2_fdw' AND um.umuser IN ($1, 0)"
        "   AND EXISTS (SELECT 1 FROM pg_catalog.unnest(s.srvoptions) o"
        "                WHERE pg_catalog.lower(o) = pg_catalog.lower('dbserver=' || $2))"
        " ORDER BY um.umuser = 0", 2, types, values, NULL, true, 0) == SPI_OK_SELECT) {
    for (r = 0; r < SPI_processed && !found; r++) {
      bool   isnull;
      Datum  d = SPI_getbinval (SPI_tuptable->vals[r], SPI_tuptable->tupdesc, 1, &isnull);
      Datum* opts;
      int    nopts;
      const char* muser = NULL;
      const char* mpass = NULL;

      if (isnull)
        continue;
      deconstruct_array (DatumGetArrayTypeP (d), TEXTOID, -1, false, TYPALIGN_INT, &opts, NULL, &nopts);
      for (i = 0; i < nopts; i++) {
        char* o = TextDatumGetCString (opts[i]);

        if (strncmp (o, "user=", 5) == 0)
          muser = o + 5;
        else if (strncmp (o, "password=", 9) == 0)
          mpass = o + 9;
      }
      if (strcmp (user, "-") == 0 ? muser == NULL : (muser != NULL && pg_strcasecmp (muser, user) == 0)) {
        found    = true;
        password = mpass;
      }
    }
  }
  if (!found) {
    ereport (WARNING, (errmsg ("db2_fdw_xa resolver found no user mapping for DB2 database \"%s\" and user \"%s\"", dbserver, user)
                      , errhint ("A db2_fdw foreign server with this dbserver and a user mapping for the logged role or PUBLIC must exist in the logged database.")));
    return 0;
  }

  initStringInfo (&info);
  appendStringInfo (&info, "DB=%s", dbserver);
  if (strcmp (user, "-") != 0)
    appendStringInfo (&info, ",UID=%s,PWD=%s", user, password != NULL ? password : "");
  rc = db2xa_switch_static_std.xa_open_entry (info.data, nresRms + 1, TMNOFLAGS);
  memset (info.data, 0, info.len);
  pfree (info.data);
  strlcpy (resRms[nresRms].dbserver, dbserver, XA_MAX_VALUE);
  resRms[nresRms].rmid = rc == XA_OK ? nresRms + 1 : 0;
  if (rc != XA_OK)
    ereport (WARNING, (errmsg ("db2_fdw_xa resolver could not open DB2 database \"%s\" for XA: %s", dbserver, xaResult (rc))));
  return resRms[nresRms++].rmid;
}

/* resolveLog
 * Finish the branches of one prepare log as its local transaction ended,
 * and remove the log once all are finished. Runs inside a transaction with
 * SPI connected.
 */
static void resolveLog (const char* name) {
  XaLog* log = palloc (sizeof (XaLog));
  char*  status;
  bool   commit;
  bool   clean = true;
  int    i;
  char   path[MAXPGPATH];

  if (!readLog (name, log, NULL) || log->dboid != MyDatabaseId) {
    pfree (log);
    return;
  }
  /* cannot happen for a log written by this release (the id is WAL-logged
   * first), and deciding by an id PostgreSQL will hand out again is unsafe */
  if (log->xid >= U64FromFullTransactionId (ReadNextFullTransactionId ())) {
    ereport (WARNING, (errmsg ("db2_fdw_xa cannot tell the outcome of transaction " UINT64_FORMAT " of prepare log \"%s\": the id is in the future", log->xid, name)
                      , errhint ("Resolve its branches by hand and remove it with db2_fdw_xa_forget().")));
    pfree (log);
    return;
  }
  status = xactStatus (log->xid);
  if (status == NULL) {
    ereport (WARNING, (errmsg ("db2_fdw_xa cannot tell the outcome of transaction " UINT64_FORMAT " of prepare log \"%s\"", log->xid, name)
                      , errhint ("Resolve its branches by hand and remove it with db2_fdw_xa_forget().")));
    pfree (log);
    return;
  }
  if (strcmp (status, "in progress") == 0) {
    pfree (log);
    return;            /* its backend still finishes it */
  }
  commit = strcmp (status, "committed") == 0;

  for (i = 0; i < log->nbranches; i++) {
    int rmid = openRm (log->branch[i].dbserver, log->branch[i].user, log->roleid);
    XID xid;
    int rc;

    if (rmid == 0) {
      clean = false;
      continue;
    }
    memset (&xid, 0, sizeof (XID));
    xid.formatID     = log->branch[i].formatID;
    xid.gtrid_length = strlen (log->gtrid);
    xid.bqual_length = strlen (log->branch[i].bqual);
    memcpy (xid.data, log->gtrid, xid.gtrid_length);
    memcpy (xid.data + xid.gtrid_length, log->branch[i].bqual, xid.bqual_length);
    if (xid.formatID != DB2_FDW_XA_FORMAT_ID) {
      clean = false;      /* never touch another transaction manager's XIDs */
      continue;
    }
    rc = commit ? db2xa_switch_static_std.xa_commit_entry (&xid, rmid, TMNOFLAGS)
                : db2xa_switch_static_std.xa_rollback_entry (&xid, rmid, TMNOFLAGS);
    if (rc == XA_OK)
      ereport (LOG, (errmsg ("db2_fdw_xa resolver %s the in-doubt XA branch %s on DB2 database \"%s\"",
                             commit ? "committed" : "rolled back", log->branch[i].bqual, log->branch[i].dbserver)
                    , errdetail ("Prepare log \"%s\", local transaction " UINT64_FORMAT " %s.", name, log->xid, status)));
    else if (rc == XAER_NOTA || (!commit && rc >= XA_RBBASE && rc <= XA_RBEND))
      ;                   /* finished already (or never prepared) */
    else if (rc == XA_HEURCOM || rc == XA_HEURRB || rc == XA_HEURMIX || rc == XA_HEURHAZ) {
      bool wrong = commit ? rc != XA_HEURCOM : rc != XA_HEURRB;

      ereport (wrong ? WARNING : LOG,
               (errmsg ("db2_fdw_xa resolver found the XA branch %s on DB2 database \"%s\" resolved heuristically: %s",
                        log->branch[i].bqual, log->branch[i].dbserver, xaResult (rc))
               , errdetail ("The local transaction " UINT64_FORMAT " %s%s.", log->xid, status,
                            wrong ? "; DB2 and PostgreSQL may disagree on this transaction" : "")));
      (void) db2xa_switch_static_std.xa_forget_entry (&xid, rmid, TMNOFLAGS);
    } else {
      ereport (WARNING, (errmsg ("db2_fdw_xa resolver could not %s the XA branch %s on DB2 database \"%s\": %s",
                                 commit ? "commit" : "roll back", log->branch[i].bqual, log->branch[i].dbserver, xaResult (rc))
                        , errdetail ("Prepare log \"%s\" is kept for the next attempt.", name)));
      clean = false;
    }
  }
  snprintf (path, MAXPGPATH, "%s/%s", XA_LOG_DIR, name);
  if (clean) {
    if (unlink (path) != 0 && errno != ENOENT)
      ereport (WARNING, (errcode_for_file_access (), errmsg ("db2_fdw_xa could not remove file \"%s\": %m", path)));
    else
      ereport (LOG, (errmsg ("db2_fdw_xa resolved prepare log \"%s\" (local transaction " UINT64_FORMAT " %s)", name, log->xid, status)));
  }
  pfree (log);
}

/* db2_fdw_xa_resolver_main
 * Dynamic worker for one database: resolve every prepare log naming it.
 */
void db2_fdw_xa_resolver_main (Datum arg) {
  Oid       dboid = DatumGetObjectId (arg);
  ListCell* lc;
  int       i;

  BackgroundWorkerUnblockSignals ();
  BackgroundWorkerInitializeConnectionByOid (dboid, InvalidOid, 0);

  foreach (lc, listLogs ()) {
    StartTransactionCommand ();
    SPI_connect ();
    PushActiveSnapshot (GetTransactionSnapshot ());
    pgstat_report_activity (STATE_RUNNING, (char*) lfirst (lc));
    resolveLog ((char*) lfirst (lc));
    PopActiveSnapshot ();
    SPI_finish ();
    CommitTransactionCommand ();
  }
  pgstat_report_activity (STATE_IDLE, NULL);
  for (i = 0; i < nresRms; i++)
    if (resRms[i].rmid != 0)
      (void) db2xa_switch_static_std.xa_close_entry ("", resRms[i].rmid, TMNOFLAGS);
  proc_exit (0);
}

/* ---- SQL functions ---- */

/* db2_fdw_xa_prepare_logs
 * The prepare logs: gtrid, local transaction id, database and role OIDs,
 * branches ("<dbserver> <DB2 user> <bqual>"), and when the log was written.
 */
Datum db2_fdw_xa_prepare_logs (PG_FUNCTION_ARGS) {
  ReturnSetInfo*  rsinfo = (ReturnSetInfo*) fcinfo->resultinfo;
  TupleDesc       tupdesc;
  Tuplestorestate* store;
  MemoryContext   oldcxt;
  ListCell*       lc;
  XaLog*          log = palloc (sizeof (XaLog));

  if (rsinfo == NULL || !IsA (rsinfo, ReturnSetInfo) || (rsinfo->allowedModes & SFRM_Materialize) == 0)
    ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED), errmsg ("set-valued function called in context that cannot accept a set")));
  if (get_call_result_type (fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
    ereport (ERROR, (errcode (ERRCODE_FEATURE_NOT_SUPPORTED), errmsg ("function returning record called in context that cannot accept type record")));
  oldcxt  = MemoryContextSwitchTo (rsinfo->econtext->ecxt_per_query_memory);
  tupdesc = CreateTupleDescCopy (tupdesc);
  store   = tuplestore_begin_heap (true, false, work_mem);
  MemoryContextSwitchTo (oldcxt);

  foreach (lc, listLogs ()) {
    Datum   values[6];
    bool    nulls[6] = { false, false, false, false, false, false };
    Datum*  elems;
    time_t  mtime;
    int     i;

    if (!readLog ((char*) lfirst (lc), log, &mtime))
      continue;
    elems = palloc (log->nbranches * sizeof (Datum));
    for (i = 0; i < log->nbranches; i++)
      elems[i] = CStringGetTextDatum (psprintf ("%s %s %s", log->branch[i].dbserver, log->branch[i].user, log->branch[i].bqual));
    values[0] = CStringGetTextDatum (log->gtrid);
    values[1] = Int64GetDatum ((int64) log->xid);
    values[2] = ObjectIdGetDatum (log->dboid);
    values[3] = ObjectIdGetDatum (log->roleid);
    values[4] = PointerGetDatum (construct_array (elems, log->nbranches, TEXTOID, -1, false, TYPALIGN_INT));
    values[5] = TimestampTzGetDatum (time_t_to_timestamptz (mtime));
    tuplestore_putvalues (store, tupdesc, values, nulls);
  }
  rsinfo->returnMode = SFRM_Materialize;
  rsinfo->setResult  = store;
  rsinfo->setDesc    = tupdesc;
  return (Datum) 0;
}

/* db2_fdw_xa_resolve_now
 * Run the resolver for every database with prepare logs now and wait for
 * it. Returns the number of prepare logs left (in progress, or failed).
 */
Datum db2_fdw_xa_resolve_now (PG_FUNCTION_ARGS) {
  ListCell* lc;

  if (!superuser ())
    ereport (ERROR, (errcode (ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg ("must be superuser to run db2_fdw_xa_resolve_now()")));
  foreach (lc, logDatabases ())
    if (!runResolver (lfirst_oid (lc)))
      ereport (ERROR, (errcode (ERRCODE_CONFIGURATION_LIMIT_EXCEEDED)
                      , errmsg ("db2_fdw_xa could not start an in-doubt resolver: no free background worker slot")
                      , errhint ("Increase max_worker_processes.")));
  PG_RETURN_INT32 (list_length (listLogs ()));
}

/* db2_fdw_xa_forget
 * Remove a prepare log without finishing its branches: the administrator
 * resolved them by hand (or they are lost), and declares so. Returns false
 * if there is no such log.
 */
Datum db2_fdw_xa_forget (PG_FUNCTION_ARGS) {
  char* gtrid = text_to_cstring (PG_GETARG_TEXT_PP (0));
  char  path[MAXPGPATH];

  if (!superuser ())
    ereport (ERROR, (errcode (ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg ("must be superuser to run db2_fdw_xa_forget()")));
  if (!isLogName (gtrid) || strchr (gtrid, '/') != NULL)
    ereport (ERROR, (errcode (ERRCODE_INVALID_PARAMETER_VALUE), errmsg ("\"%s\" is not a db2_fdw_xa gtrid", gtrid)));
  snprintf (path, MAXPGPATH, "%s/%s", XA_LOG_DIR, gtrid);
  if (unlink (path) != 0) {
    if (errno == ENOENT)
      PG_RETURN_BOOL (false);
    ereport (ERROR, (errcode_for_file_access (), errmsg ("db2_fdw_xa could not remove file \"%s\": %m", path)));
  }
  ereport (WARNING, (errmsg ("db2_fdw_xa forgot prepare log \"%s\" without resolving its XA branches", gtrid)
                    , errdetail ("Branches still prepared in DB2 must be resolved there, e.g. with LIST INDOUBT TRANSACTIONS.")));
  PG_RETURN_BOOL (true);
}

/* db2_fdw_xa_xact_status
 * Outcome of the local transaction of a prepare log, for db2_fdw_xa_in_doubt():
 * pg_xact_status(), or "in the future" for an id not yet assigned (where
 * pg_xact_status() raises an ERROR), like the resolver decides.
 */
Datum db2_fdw_xa_xact_status (PG_FUNCTION_ARGS) {
  uint64 xid = (uint64) PG_GETARG_INT64 (0);
  LOCAL_FCINFO (status, 1);
  Datum  result;

  if (xid >= U64FromFullTransactionId (ReadNextFullTransactionId ()))
    PG_RETURN_TEXT_P (cstring_to_text ("in the future"));
  InitFunctionCallInfoData (*status, NULL, 1, InvalidOid, NULL, NULL);
  status->args[0].value  = FullTransactionIdGetDatum (FullTransactionIdFromU64 (xid));
  status->args[0].isnull = false;
  result = pg_xact_status (status);
  if (status->isnull)
    PG_RETURN_NULL ();
  PG_RETURN_DATUM (result);
}
