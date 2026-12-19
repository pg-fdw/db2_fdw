#include <postgres.h>
#include <commands/explain.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/optimizer.h>
#include <access/heapam.h>
#include <access/xact.h>
#include "db2_fdw.h"
#include "DB2FdwState.h"

/** external prototypes */
extern DB2Session*  db2GetSession             (const char* connectstring, char* user, char* password, char* jwt_token, int two_phase_commit, int curlevel);
extern DB2FdwState* deserializePlanData       (List* list);
extern ParamDesc*   db2QueryParams            (const char* query, List* exprStates);

/** local prototypes */
        void  db2BeginForeignScan (ForeignScanState* node, int eflags);

/* db2BeginForeignScan
 * Recover ("deserialize") connection information, remote query, DB2 table description and parameter list from the plan's "fdw_private" field.
 * Reestablish a connection to DB2.
 */
void db2BeginForeignScan(ForeignScanState* node, int eflags) {
  ForeignScan* fsplan      = (ForeignScan*) node->ss.ps.plan;
  DB2FdwState* fdw_state   = NULL;

  db2Entry1();
  /* deserialize private plan data */
  fdw_state       = deserializePlanData(fsplan->fdw_private);
  node->fdw_state = (void *) fdw_state;

  /* the parameters of the remote query, in the order of its markers */
  fdw_state->paramList = db2QueryParams (fdw_state->query, ExecInitExprList (fsplan->fdw_exprs, (PlanState*) node));

  if (node->ss.ss_currentRelation)
    db2Debug3("begin foreign table scan on relid: %d", RelationGetRelid (node->ss.ss_currentRelation));
  else
    db2Debug3("begin foreign join");

  /* connect to DB2 database */
  fdw_state->session = db2GetSession (fdw_state->dbserver
                                     ,fdw_state->user
                                     ,fdw_state->password
                                     ,fdw_state->jwt_token
                                     ,fdw_state->two_phase_commit
                                     ,GetCurrentTransactionNestLevel()
    );

  /* initialize row count to zero */
  fdw_state->rowcount = 0;
  db2Exit1();
}
