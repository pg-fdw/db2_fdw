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
    db2Debug2("connp->xact_level: %d",connp->xact_level);
  }
  db2Exit1();
}
