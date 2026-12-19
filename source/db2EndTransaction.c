#include <strings.h>
#include "db2_fdw.h"

/** external variables */
extern char         db2Message[ERRBUFSIZE];/* contains DB2 error messages, set by db2CheckErr()             */
extern DB2EnvEntry* rootenvEntry;          /* Cached handle for the (at most one) DB2 environment per backend. */

/** external prototypes */
extern SQLRETURN db2CheckErr          (SQLRETURN status, SQLHANDLE handle, SQLSMALLINT handleType, int line, char* file);
extern void      db2FreeStmtHdl       (HdlEntry* handlep, DB2ConnEntry* connp);

/** local prototypes */
void             db2EndTransaction    (void* arg, int is_commit, int noerror);
void             db2ForgetTransaction (void* arg);
int              db2HasOpenTransaction(void* arg);
void             db2MarkWrite         (DB2Session* session);
int              db2OpenTransactions  (void);
int              db2WrittenDatabases  (const char** first, const char** second, int* all_two_phase);
int              db2WrittenConnections(void** conns, int max);
int              db2OpenConnections   (void** conns, int max);
void             db2ConnectionInfo    (void* arg, int* wrote, int* two_phase, const char** dbserver);
static void      db2FinishTransaction (void* arg, int action, int noerror);

/* actions of db2FinishTransaction */
#define DB2_END_ROLLBACK 0   /* SQLEndTran(SQL_ROLLBACK)                          */
#define DB2_END_COMMIT   1   /* SQLEndTran(SQL_COMMIT)                            */
#define DB2_END_FORGET   2   /* no SQLEndTran: the db2_fdw_xa coordinator ended
                              * the transaction (xa_commit / xa_rollback); only
                              * reset db2_fdw's own state                        */

/* db2HasOpenTransaction
 * Returns nonzero if the connection (a DB2ConnEntry) has an open remote
 * transaction, i.e. db2EndTransaction would actually commit or roll back.
 * Lets PostgreSQL-side code, which cannot see DB2ConnEntry, skip work for
 * cached connections the current transaction never used.
 */
int db2HasOpenTransaction (void* arg) {
  return arg != NULL && ((DB2ConnEntry*) arg)->xact_level > 0;
}

/* db2MarkWrite
 * Record that the open remote transaction of the session's connection
 * modified data. Called by every write path before it executes; the commit
 * guard and the db2_fdw_xa coordinator count only connections that wrote.
 * The flag is cleared when the remote transaction ends. A write rolled back
 * to a savepoint still counts, which errs on the safe side.
 */
void db2MarkWrite (DB2Session* session) {
  if (session != NULL && session->connp != NULL)
    session->connp->wrote = 1;
}

/* db2OpenTransactions
 * Returns the number of cached connections with an open remote transaction.
 */
int db2OpenTransactions (void) {
  DB2ConnEntry* connp = NULL;
  int           count = 0;

  if (rootenvEntry != NULL)
    for (connp = rootenvEntry->connlist; connp != NULL; connp = connp->right)
      if (connp->xact_level > 0)
        ++count;
  return count;
}

/* db2WrittenDatabases
 * Returns the number of distinct DB2 databases the open remote transactions
 * wrote to. Connections count per database, not per connection: foreign
 * servers reaching the same database (the same dbserver, compared without
 * regard to case like DB2 catalog aliases, possibly with different users)
 * share one XA resource manager and branch. A database reached through two
 * different dbserver strings counts twice, which errs on the safe side.
 * "first" and "second" receive the dbserver of the first two databases
 * found (or NULL), "all_two_phase" whether every writing connection began its
 * transaction with two_phase_commit on.
 */
int db2WrittenDatabases (const char** first, const char** second, int* all_two_phase) {
  DB2ConnEntry* connp = NULL;
  DB2ConnEntry* prev  = NULL;
  int           count = 0;

  *first         = NULL;
  *second        = NULL;
  *all_two_phase = 1;
  if (rootenvEntry == NULL)
    return 0;
  for (connp = rootenvEntry->connlist; connp != NULL; connp = connp->right) {
    int seen = 0;

    if (connp->xact_level <= 0 || !connp->wrote)
      continue;
    if (!connp->two_phase_commit)
      *all_two_phase = 0;
    /* already counted through an earlier connection to the same database? */
    for (prev = rootenvEntry->connlist; prev != connp && !seen; prev = prev->right)
      seen = prev->xact_level > 0 && prev->wrote && strcasecmp (prev->srvname, connp->srvname) == 0;
    if (seen)
      continue;
    if (++count == 1)
      *first = connp->srvname;
    else if (count == 2)
      *second = connp->srvname;
  }
  return count;
}

/* db2WrittenConnections
 * Stores up to "max" connections whose open remote transaction modified data
 * in "conns" and returns how many there are in total.
 */
int db2WrittenConnections (void** conns, int max) {
  DB2ConnEntry* connp = NULL;
  int           count = 0;

  if (rootenvEntry != NULL)
    for (connp = rootenvEntry->connlist; connp != NULL; connp = connp->right)
      if (connp->xact_level > 0 && connp->wrote) {
        if (count < max)
          conns[count] = connp;
        ++count;
      }
  return count;
}

/* db2OpenConnections
 * Stores up to "max" connections with an open remote transaction in "conns"
 * and returns how many there are in total.
 */
int db2OpenConnections (void** conns, int max) {
  DB2ConnEntry* connp = NULL;
  int           count = 0;

  if (rootenvEntry != NULL)
    for (connp = rootenvEntry->connlist; connp != NULL; connp = connp->right)
      if (connp->xact_level > 0) {
        if (count < max)
          conns[count] = connp;
        ++count;
      }
  return count;
}

/* db2ConnectionInfo
 * For PostgreSQL-side code, which cannot see DB2ConnEntry: whether the open
 * remote transaction of a connection modified data, whether it began with
 * two_phase_commit on, and the connection's dbserver.
 */
void db2ConnectionInfo (void* arg, int* wrote, int* two_phase, const char** dbserver) {
  DB2ConnEntry* connp = (DB2ConnEntry*) arg;

  *wrote     = connp->wrote;
  *two_phase = connp->two_phase_commit;
  *dbserver  = connp->srvname;
}

/* db2EndTransaction
 * Commit or rollback the transaction.
 * The first argument must be a connEntry.
 * If "noerror" is true, don't throw errors.
 */
void db2EndTransaction (void* arg, int is_commit, int noerror) {
  db2FinishTransaction (arg, is_commit ? DB2_END_COMMIT : DB2_END_ROLLBACK, noerror);
}

/* db2ForgetTransaction
 * The db2_fdw_xa coordinator has already committed or rolled back the
 * transaction of this connection through XA (where SQLEndTran is not
 * allowed, SQL0925N). Release the statement handles and mark the connection
 * as having no open transaction. Never throws.
 */
void db2ForgetTransaction (void* arg) {
  db2FinishTransaction (arg, DB2_END_FORGET, 1);
}

/* db2FinishTransaction
 * Common part of db2EndTransaction and db2ForgetTransaction.
 */
static void db2FinishTransaction (void* arg, int action, int noerror) {
  DB2ConnEntry* connp = NULL;
  DB2EnvEntry*  envp  = NULL;
  int           found = 0;
  SQLRETURN     rc    = 0;

  db2Entry1("(arg:%x, action:%d, noerror:%d)",arg,action,noerror);
  /* do nothing if there is no transaction */
  if (((DB2ConnEntry*) arg)->xact_level == 0) {
    db2Debug2("there is no transaction");
    db2Debug2("((DB2ConnEntry*) arg)->xact_level: %d",((DB2ConnEntry*) arg)->xact_level);
  } else {
    /* find the cached handles for the argument */
    envp = rootenvEntry;
    if (envp != NULL) {
      for (connp = envp->connlist; connp != NULL; connp = connp->right ){
        if (connp == (DB2ConnEntry *) arg) {
          found = 1;
          break;
        }
      }
    }
    if (!found) {
      /* On the abort / post-commit paths (noerror) an ERROR would be raised
       * again from the abort callback and recurse until PANIC
       * (ERRORDATA_STACK_SIZE exceeded): warn and leave the connection alone. */
      if (noerror) {
        db2Warning_d ("db2EndTransaction internal error", "handle %p not found in cache", arg);
        db2Exit1();
        return;
      }
      /* print this trace hint, since the code will abend due to connp = NULL*/
      db2Error (FDW_ERROR, "db2EndTransaction internal error: handle not found in cache");
    }

    /* release all handles of this connection, if any*/
    while (connp->handlelist != NULL)
      db2FreeStmtHdl(connp->handlelist, connp);

    /* commit or rollback */
    if (action == DB2_END_FORGET) {
      db2Debug2("db2_fdw::db2EndTransaction: remote transaction already ended by db2_fdw_xa");
    } else if (action == DB2_END_COMMIT) {
      db2Debug2("db2_fdw::db2EndTransaction: commit remote transaction");
      rc = SQLEndTran(SQL_HANDLE_DBC, connp->hdbc, SQL_COMMIT);
      rc = db2CheckErr(rc, connp->hdbc, SQL_HANDLE_DBC, __LINE__, __FILE__);
      if (rc  != SQL_SUCCESS && !noerror) {
        db2Error_d (FDW_UNABLE_TO_CREATE_EXECUTION, "error committing transaction: SQLEndTran failed", db2Message);
      }
    } else {
      db2Debug2("db2_fdw::db2EndTransaction: roll back remote transaction");
      rc = SQLEndTran(SQL_HANDLE_DBC, connp->hdbc, SQL_ROLLBACK);
      rc = db2CheckErr(rc, connp->hdbc, SQL_HANDLE_DBC, __LINE__, __FILE__);
      if (rc != SQL_SUCCESS && !noerror) {
        db2Error_d (FDW_UNABLE_TO_CREATE_EXECUTION, "error rolling back transaction: SQLEndTran failed", db2Message);
      }
    }
    connp->xact_level = 0;
    connp->wrote      = 0;
    db2Debug2("connp->xact_level: %d",connp->xact_level);
  }
  db2Exit1();
}
