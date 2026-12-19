#include <postgres.h>
#include <catalog/pg_type.h>
#include <executor/instrument.h>
#include <utils/syscache.h>
#include "db2_fdw.h"
#include "DB2FdwDirectModifyState.h"

/** external prototypes */
extern void            db2MarkWrite              (DB2Session* session);
extern int          db2IsStatementOpen        (DB2Session* session);
extern void         db2PrepareQuery           (DB2Session* session, const char *query, DB2ResultColumn* resultList, unsigned long prefetch, int fetchsize);
extern int          db2ExecuteQuery           (DB2Session* session, ParamDesc* paramList);
extern int          db2FetchNext              (DB2Session* session, DB2ResultColumn* resultList);
extern void         db2CloseStatement         (DB2Session* session);
extern char*        db2SetQueryParams         (ParamDesc* paramList, ExprContext* econtext);

/** local prototypes */
       TupleTableSlot* db2IterateDirectModify(ForeignScanState *node);

       /* postgresIterateDirectModify
 * Execute a direct foreign table modification
 */
TupleTableSlot* db2IterateDirectModify(ForeignScanState *node) {
  DB2FdwDirectModifyState* 	dmstate     = (DB2FdwDirectModifyState*) node->fdw_state;
  EState*                   estate      = node->ss.ps.state;
  TupleTableSlot*           slot        = node->ss.ss_ScanTupleSlot;
//  ResultRelInfo*            rtinfo      = node->resultRelInfo;
  MemoryContext             oldcontext;
  char*                     paramInfo;

  db2Entry1();
  /* the current values of the parameters (subquery results, $n of a generic plan) */
  paramInfo = db2SetQueryParams (dmstate->paramList, node->ss.ps.ps_ExprContext);
  db2Debug2("execute direct modify '%s'", paramInfo);
  // We should have a valid session.
  // It was created during db2GetFdwDirectModifyState during db2BeginDirectModify
  MemoryContextReset (dmstate->temp_cxt);
  oldcontext = MemoryContextSwitchTo (dmstate->temp_cxt);
  db2PrepareQuery(dmstate->session, dmstate->query, NULL, dmstate->prefetch, dmstate->fetch_size);
  /* the pushed-down UPDATE/DELETE modifies data: count this connection as written */
  db2MarkWrite (dmstate->session);
  dmstate->num_tuples = db2ExecuteQuery (dmstate->session, dmstate->paramList);
  db2Debug2(" %d rows affected by this query", dmstate->num_tuples);
  MemoryContextSwitchTo (oldcontext);

  slot = ExecClearTuple (slot);
  if (dmstate->num_tuples) {
#if PG_VERSION_NUM >= 190000
    NodeInstrumentation*  instr = node->ss.ps.instrument;
#else
    Instrumentation*  instr = node->ss.ps.instrument;
#endif

    /* Increment the command es_processed count if necessary. */
    if (dmstate->set_processed)
      estate->es_processed += dmstate->num_tuples;

    /* Increment the tuple count for EXPLAIN ANALYZE if necessary. */
    if (instr)
      instr->tuplecount += dmstate->num_tuples;

    /* initialize virtual tuple */
  } else {
    /* close the statement */
    db2CloseStatement (dmstate->session);
  }

  db2Exit1(": %x", slot);
  return slot;
}
