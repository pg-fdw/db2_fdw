#include <postgres.h>
#include <commands/explain.h>
#include <commands/vacuum.h>
#include <utils/syscache.h>
#include <optimizer/optimizer.h>
#include <access/heapam.h>
#include <access/xact.h>
#include <utils/timestamp.h>
#include "db2_fdw.h"
#include "DB2FdwState.h"

/** external prototypes */
extern int          db2IsStatementOpen        (DB2Session* session);
extern void         db2PrepareQuery           (DB2Session* session, const char *query, DB2ResultColumn* resultList, unsigned long prefetch, int fetchsize);
extern int          db2ExecuteQuery           (DB2Session* session, ParamDesc* paramList);
extern int          db2FetchNext              (DB2Session* session, DB2ResultColumn* resultList);
extern void         db2CloseStatement         (DB2Session* session);
extern void         convertTuple              (DB2Session* session, DB2ResultColumn* reslist, DB2TupleIndexMode index_mode, int natts, Datum* values, bool* nulls);
extern char*        db2SetQueryParams         (ParamDesc* paramList, ExprContext* econtext);

/** local prototypes */
       TupleTableSlot* db2IterateForeignScan(ForeignScanState* node);

/* db2IterateForeignScan
 * On first invocation (if there is no DB2 statement yet), get the actual parameter values and run the remote query against
 * the DB2 database, retrieving the first result row.
 * Subsequent invocations will fetch more result rows until there are no more.
 * The result is stored as a virtual tuple in the ScanState's TupleSlot and returned.
 */
TupleTableSlot* db2IterateForeignScan (ForeignScanState* node) {
  TupleTableSlot* slot      = node->ss.ss_ScanTupleSlot;
  ExprContext*    econtext  = node->ss.ps.ps_ExprContext;
  int             have_result;
  DB2FdwState*    fdw_state = (DB2FdwState*) node->fdw_state;

  db2Entry1();
  if (db2IsStatementOpen (fdw_state->session)) {
    db2Debug2("get next row in foreign table scan");
    /* fetch the next result row */
    have_result = db2FetchNext (fdw_state->session, fdw_state->resultList);
  } else {
    /* fill the parameter list with the actual values */
    char* paramInfo = db2SetQueryParams (fdw_state->paramList, econtext);
    /* execute the DB2 statement and fetch the first row */
    db2Debug2("execute query in foreign table scan '%s'", paramInfo);
    db2PrepareQuery (fdw_state->session, fdw_state->query, fdw_state->resultList, fdw_state->prefetch, fdw_state->fetch_size);
    have_result = db2ExecuteQuery (fdw_state->session, fdw_state->paramList);
    have_result = db2FetchNext (fdw_state->session, fdw_state->resultList);
  }
  /* initialize virtual tuple */
  ExecClearTuple (slot);
  if (have_result) {
    /* increase row count */
    ++fdw_state->rowcount;
    /* convert result to arrays of values and null indicators */
    db2Debug2("slot->tts_tupleDescriptor->natts: %d",slot->tts_tupleDescriptor->natts);
    /*
     * With an fdw_scan_tlist, PostgreSQL builds this slot in that list's order,
     * which is the DB2 SELECT/result order, not necessarily the base table's
     * physical pgattnum order.  db2GetForeignPlan() omits the fdw_scan_tlist
     * for scans needing a whole-row reference; then the slot has the table's
     * own layout.
     */
    convertTuple (fdw_state->session, fdw_state->resultList,
                  (((ForeignScan*) node->ss.ps.plan)->fdw_scan_tlist == NIL) ? DB2_TUPLE_INDEX_ATTRIBUTE : DB2_TUPLE_INDEX_RESULT,
                  slot->tts_tupleDescriptor->natts, slot->tts_values, slot->tts_isnull);
    /* store the virtual tuple */
    ExecStoreVirtualTuple (slot);
  } else {
    /* close the statement */
    db2CloseStatement (fdw_state->session);
  }
  db2Exit1();
  return slot;
}
