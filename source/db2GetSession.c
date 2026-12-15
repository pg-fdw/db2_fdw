#include "db2_fdw.h"

/** global variables */

/** external variables */
extern DB2EnvEntry*  rootenvEntry;          /* contains DB2 error messages, set by db2CheckErr()             */

/** external prototypes */
extern DB2ConnEntry* db2AllocConnHdl      (DB2EnvEntry* envp,const char* srvname, char* user, char* password, char* jwt_token);
extern DB2EnvEntry*  db2AllocEnvHdl       (void);
extern DB2ConnEntry* findconnEntry        (DB2ConnEntry* start, const char* srvname, const char* user, const char* jwttok);
extern void          db2SetSavepoint      (DB2Session* session, int nest_level);
extern void          db2XaBegin           (void* conn, int two_phase_commit);

/** local prototypes */
DB2Session*          db2GetSession        (const char* srvname, char* user, char* password, char* jwt_token, int two_phase_commit, int curlevel);

/* db2GetSession
 * Look up an DB2 connection in the cache, create a new one if there is none.
 * The result is an allocated data structure containing the connection.
 * "two_phase_commit" is the server option of the foreign server being used.
 * "curlevel" is the current PostgreSQL transaction level.
 */
DB2Session* db2GetSession (const char* srvname, char* user, char* password, char* jwt_token, int two_phase_commit, int curlevel) {
  DB2Session*   session = NULL;
  DB2EnvEntry*  envp    = NULL;
  DB2ConnEntry* connp   = NULL;

  db2Entry1();
  /* it's easier to deal with empty strings */
  if (!srvname)   srvname   = "";
  if (!user)      user      = "";
  if (!password)  password  = "";
  if (!jwt_token) jwt_token = "";

  /* use the cached environment handle, or create it */
  db2Debug2("rootenvEntry: %x", rootenvEntry);
  envp = rootenvEntry;
  if (envp == NULL) {
    envp = db2AllocEnvHdl();
  }
  connp = findconnEntry(envp->connlist, srvname, user, jwt_token);
  if (connp == NULL){
    connp = db2AllocConnHdl(envp, srvname, user, password, jwt_token);
  }
  if (connp->xact_level <= 0) {
    db2Debug2("db2_fdw::db2GetSession: begin serializable remote transaction (two_phase_commit: %d)", two_phase_commit);
    /* let the db2_fdw_xa coordinator, if loaded, start its branch first;
     * if it raises an ERROR, the remote transaction is not begun */
    db2XaBegin (connp, two_phase_commit);
    connp->two_phase_commit = two_phase_commit;
    connp->xact_level       = 1;
  } else if (connp->two_phase_commit != two_phase_commit) {
    /* foreign servers with the same dbserver and user share this connection,
     * and with it one remote transaction: they must agree on two_phase_commit */
    db2Error_df (FDW_ERROR, "foreign servers sharing a DB2 connection disagree on two_phase_commit"
                , "connection to dbserver \"%s\" began this transaction with two_phase_commit %s, now used with %s; set the option to the same value on every foreign server with this dbserver and user"
                , srvname, connp->two_phase_commit ? "on" : "off", two_phase_commit ? "on" : "off");
  }

  /* allocate a data structure pointing to the cached entries */
  session        = db2alloc(sizeof (DB2Session),"DB2Session* session");
  session->envp  = envp;
  session->connp = connp;
  session->stmtp = NULL;

  /* set savepoints up to the current level */
  db2SetSavepoint (session, curlevel);

  db2Exit1();
  return session;
}
