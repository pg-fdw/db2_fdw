#include <postgres.h>
#include <access/htup_details.h>
#include <access/xact.h>
#include <executor/executor.h>
#include <nodes/execnodes.h>
#include <nodes/nodeFuncs.h>
#include <utils/syscache.h>
#include <utils/timestamp.h>
#include "db2_fdw.h"
#include "ParamDesc.h"

/** external prototypes */
extern char*        deparseDate               (Datum datum);
extern char*        deparseTimestamp          (Datum datum, bool hasTimezone);

/** local prototypes */
ParamDesc*          db2QueryParams            (const char* query, List* exprStates);
char*               db2SetQueryParams         (ParamDesc* paramList, ExprContext* econtext);
static ParamDesc*   newQueryParam             (Oid type, ExprState* node, int txts);

/* marker of the transaction timestamp, see deparse of now() etc. */
#define NOW_MARKER "/*:now*/"

/** db2QueryParams
 *   Build the parameter list of a remote query (SELECT, or a pushed-down
 *   UPDATE/DELETE) in the order its "?" markers appear, which is the order
 *   db2ExecuteQuery() binds them in. A marker followed by NOW_MARKER takes
 *   the transaction timestamp; every other marker takes the next of
 *   "exprStates" (the initialized fdw_exprs, one per marker, as the deparser
 *   emits them). Markers inside string literals, quoted identifiers and
 *   comments are not markers.
 */
ParamDesc* db2QueryParams (const char* query, List* exprStates) {
  ParamDesc*  first   = NULL;
  ParamDesc** tail    = &first;
  ListCell*   next    = list_head (exprStates);
  int         markers = 0;
  const char* p;

  db2Entry1();
  for (p = query; *p != '\0'; p++) {
    if (*p == '\'' || *p == '"') {
      char quote = *p++;

      /* to the closing quote; a doubled quote is part of the literal or identifier */
      while (*p != '\0') {
        if (*p == quote) {
          if (p[1] != quote)
            break;
          p++;
        }
        p++;
      }
      if (*p == '\0')
        break;
    } else if (*p == '/' && p[1] == '*') {
      const char* end = strstr (p + 2, "*/");

      if (end == NULL)
        break;
      p = end + 1;
    } else if (*p == '?') {
      ParamDesc* param;

      ++markers;
      if (strncmp (p + 1, NOW_MARKER, strlen (NOW_MARKER)) == 0) {
        param = newQueryParam (TIMESTAMPTZOID, NULL, 1);
        p += strlen (NOW_MARKER);
      } else {
        ExprState* expr;

        if (next == NULL)
          elog (ERROR, "db2_fdw: remote query has more parameter markers than parameters (%d)", list_length (exprStates));
        expr  = (ExprState*) lfirst (next);
        next  = lnext (exprStates, next);
        param = newQueryParam (expr != NULL ? exprType ((Node*) expr->expr) : TEXTOID, expr, 0);
      }
      *tail = param;
      tail  = &param->next;
    }
  }
  if (next != NULL)
    elog (ERROR, "db2_fdw: remote query has %d parameter markers, but %d parameters", markers, list_length (exprStates));
  db2Exit1(": %d markers", markers);
  return first;
}

/** newQueryParam
 *   A parameter of a remote query, without a DB2 column: db2BindParameter()
 *   derives the DB2 type of a number from "type".
 */
static ParamDesc* newQueryParam (Oid type, ExprState* node, int txts) {
  ParamDesc* param = (ParamDesc*) db2alloc (sizeof (ParamDesc), "query parameter");

  param->type = type;
  if (type == TEXTOID
  ||  type == VARCHAROID
  ||  type == BPCHAROID
  ||  type == CHAROID
  ||  type == DATEOID
  ||  type == TIMESTAMPOID
  ||  type == TIMESTAMPTZOID
  ||  type == TIMEOID
  ||  type == TIMETZOID)
    param->bindType = BIND_STRING;
  else
    param->bindType = BIND_NUMBER;
  param->colType = 0;
  param->value   = NULL;
  param->node    = node;
  param->colnum  = -1;
  param->txts    = txts;
  param->next    = NULL;
  return param;
}

/** db2SetQueryParams
 *   Set the current values of the parameters into paramList.
 *   Return a string containing the parameters set for a DEBUG message.
 */
char* db2SetQueryParams (ParamDesc* paramList, ExprContext* econtext) {
  ParamDesc*     param;
  Datum          datum;
  HeapTuple      tuple;
  TimestampTz    tstamp;
  bool           is_null;
  bool           first_param = true;
  MemoryContext  oldcontext;
  StringInfoData info;     /* list of parameters for DEBUG message */

  db2Entry4();
  db2Debug5("paramList: %x",paramList);
  db2Debug5("econtext : %x",econtext);

  initStringInfo (&info);

  /* switch to short lived memory context */
  oldcontext = MemoryContextSwitchTo (econtext->ecxt_per_tuple_memory);

  /* iterate parameter list and fill values */
  for (param = paramList; param; param = param->next) {
    if (param->txts) {
      /* get transaction start timestamp */
      tstamp = GetCurrentTransactionStartTimestamp ();

      datum = TimestampGetDatum (tstamp);
      is_null = false;
    } else {
      if (param->node) {
        /* Evaluate the expression. */
        datum = ExecEvalExpr ((ExprState *) (param->node), econtext, &is_null);
      } else {
        is_null = true;
      }
    }

    if (is_null) {
      param->value = NULL;
    } else {
      if (param->type == DATEOID)
        param->value = deparseDate (datum);
      else if (param->type == TIMESTAMPOID || param->type == TIMESTAMPTZOID)
        param->value = deparseTimestamp (datum, false/*(param->type == TIMESTAMPTZOID)*/);
      else if (param->type == TIMEOID || param->type == TIMETZOID)
        param->value = deparseTimestamp (datum, false/*(param->type == TIMETZOID)*/);
      else {
        regproc typoutput;

        /* get the type's output function */
        tuple = SearchSysCache1 (TYPEOID, ObjectIdGetDatum (param->type));
        if (!HeapTupleIsValid (tuple)) {
          elog (ERROR, "cache lookup failed for type %u", param->type);
        }
        typoutput = ((Form_pg_type) GETSTRUCT (tuple))->typoutput;
        ReleaseSysCache (tuple);

        /* convert the parameter value into a string */
        param->value = DatumGetCString (OidFunctionCall1 (typoutput, datum));
      }
    }

    /* build a parameter list for the DEBUG message */
    if (first_param) {
      first_param = false;
      appendStringInfo (&info, ", parameters ?=\"%s\"", (param->value ? param->value : "(null)"));
    } else {
      appendStringInfo (&info, ", ?=\"%s\"", (param->value ? param->value : "(null)"));
    }
  }

  /* reset memory context */
  MemoryContextSwitchTo (oldcontext);

  db2Exit4(": %s", info.data);
  return info.data;
}
