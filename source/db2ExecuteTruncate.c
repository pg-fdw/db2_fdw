#include <string.h>
#include "db2_fdw.h"
#include "ParamDesc.h"

/** global variables */

/** external variables */
extern char         db2Message[ERRBUFSIZE];/* contains DB2 error messages, set by db2CheckErr()             */
extern int          err_code;              /* error code, set by db2CheckErr()                              */

/** external prototypes */
extern SQLRETURN    db2CheckErr          (SQLRETURN status, SQLHANDLE handle, SQLSMALLINT handleType, int line, char* file);
extern HdlEntry*    db2AllocStmtHdl      (SQLSMALLINT type, DB2ConnEntry* connp, db2error error, const char* errmsg);

/** internal prototypes */
int                 db2ExecuteTruncate   (DB2Session* session, const char* query);
int                 db2SessionWrote      (DB2Session* session);

/* db2SessionWrote
 * Nonzero if the open remote transaction of the session's connection has
 * modified data, which a commit before TRUNCATE ... IMMEDIATE would make permanent.
 */
int db2SessionWrote (DB2Session* session) {
  return session->connp->xact_level > 0 && session->connp->wrote;
}

/* db2ExecuteTruncate */
int db2ExecuteTruncate   (DB2Session* session, const char* query) {
  SQLRETURN   rc           = 0;
  SQLINTEGER  rowcount_val = 0;
  int         rowcount     = 0;
  
  db2Entry1("(DB2Session: %x, query: %s)",session,query);
  /* TRUNCATE ... IMMEDIATE must be the first statement of a unit of work.
   * db2ExecForeignTruncate() has made sure the unit of work holds no changes,
   * so this commit ends only reads.
   */
  rc = SQLEndTran(SQL_HANDLE_DBC, session->connp->hdbc, SQL_COMMIT);
  rc = db2CheckErr(rc, session->connp->hdbc, SQL_HANDLE_DBC, __LINE__, __FILE__);
  if (rc  != SQL_SUCCESS) {
    db2Error_d (FDW_UNABLE_TO_CREATE_EXECUTION, "error committing transaction: SQLEndTran failed", db2Message);
  }
  session->stmtp = db2AllocStmtHdl(SQL_HANDLE_STMT, session->connp, FDW_UNABLE_TO_CREATE_EXECUTION, "error executing query: failed to allocate statement handle");
  rc = SQLExecDirect(session->stmtp->hsql, (SQLCHAR*) query, SQL_NTS);
  rc = db2CheckErr(rc, session->stmtp->hsql, session->stmtp->type, __LINE__, __FILE__);
  if (rc != SQL_SUCCESS && rc != SQL_NO_DATA) {
    /* use the correct SQLSTATE for serialization failures */
    db2Error_d(err_code == 8177 ? FDW_SERIALIZATION_FAILURE : FDW_UNABLE_TO_CREATE_EXECUTION, "error executing query: SQLExecute failed to execute remote query", db2Message);
  }

  db2Debug2("rowcount_val: %lld", rowcount_val);
  /* The truncation cannot be undone anyway: commit it, so the unit of work
   * holds no lock and no change that a later COMMIT or ROLLBACK, or the commit
   * guard, would have to account for.
   */
  rc = SQLEndTran(SQL_HANDLE_DBC, session->connp->hdbc, SQL_COMMIT);
  rc = db2CheckErr(rc, session->connp->hdbc, SQL_HANDLE_DBC, __LINE__, __FILE__);
  if (rc  != SQL_SUCCESS) {
    db2Error_d (FDW_UNABLE_TO_CREATE_EXECUTION, "error committing transaction: SQLEndTran failed", db2Message);
  }

  rowcount = (int) rowcount_val;
  db2Exit1(": %d",rowcount);
  return rowcount;
}
