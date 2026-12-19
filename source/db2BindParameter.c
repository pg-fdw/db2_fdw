#include <string.h>
#include <stdio.h>
#include "db2_fdw.h"
#include "ParamDesc.h"

/** global variables */

/** external variables */
extern char         db2Message[ERRBUFSIZE];/* contains DB2 error messages, set by db2CheckErr()             */

/** external prototypes */
extern SQLRETURN    db2CheckErr          (SQLRETURN status, SQLHANDLE handle, SQLSMALLINT handleType, int line, char* file);
extern char*        c2name               (short fcType);

/* PostgreSQL type OIDs of the numbers handled below (files on the DB2 CLI
 * side do not include the PostgreSQL catalog headers) */
#define PG_INT8OID      20
#define PG_INT2OID      21
#define PG_INT4OID      23
#define PG_OIDOID       26
#define PG_FLOAT4OID   700
#define PG_FLOAT8OID   701
#define PG_NUMERICOID 1700

/** internal prototypes */
void db2BindParameter (DB2Session* session, ParamDesc* param, SQLLEN* indicator, int param_count, int col_num);

void db2BindParameter (DB2Session* session, ParamDesc* param, SQLLEN* indicator, int param_count, int col_num) {
  SQLRETURN   rc           = 0;
  db2BindType bindType     = param->bindType;
  SQLSMALLINT colType      = param->colType;
  SQLULEN     colSize      = param->colSize;

  db2Entry1();
  /* A query parameter (WHERE, SET of a pushed-down UPDATE) has no DB2 column
   * to take the type from (colType 0): derive it from the PostgreSQL type;
   * other non-string types are sent as strings, which DB2 converts. */
  if (bindType == BIND_NUMBER && colType == 0) {
    switch (param->type) {
      case PG_INT2OID:    colType = SQL_SMALLINT; break;
      case PG_INT4OID:    colType = SQL_INTEGER;  break;
      case PG_INT8OID:
      case PG_OIDOID:     colType = SQL_BIGINT;   break;
      case PG_FLOAT4OID:
      case PG_FLOAT8OID:  colType = SQL_DOUBLE;   break;
      case PG_NUMERICOID: colType = SQL_DECFLOAT; colSize = 34; break;
      default:            bindType = BIND_STRING; break;
    }
  }
  db2Debug2("param_count     : %d",param_count);
  db2Debug2("col_num         : %d",col_num);
  db2Debug2("param->value    : %s",param->value);
  db2Debug2("param->colnum   : %d",param->colnum);
  db2Debug2("param->bindType : %d",param->bindType);
  if (param->colnum >= 0) {
    db2Debug2("colName         : %s",param->colName);
  }
  switch (bindType) {
      case BIND_NUMBER: {
        db2Debug3("param->bindType: BIND_NUMBER");
        *indicator = (SQLLEN) ((param->value == NULL) ? SQL_NULL_DATA : 0);
        db2Debug2("param_ind       : %d",*indicator);
        db2Debug2("colType         : %d - %s",colType,c2name(colType));
        switch (colType) {
          case SQL_BIGINT:{
            char*      end     = NULL;
            SQLBIGINT* sqlbint = NULL;
            if (param->value != NULL) {
              sqlbint  = db2alloc(sizeof(SQLBIGINT), "SQLBIGINT sqlbigint");
              *sqlbint = strtoll(param->value,&end,10);
              db2Debug2("sqlbint: %d",*sqlbint);
            }
            rc = SQLBindParameter( session->stmtp->hsql
                                 , col_num
                                 , SQL_PARAM_INPUT
                                 , SQL_C_SBIGINT
                                 , colType
                                 , 0
                                 , 0
                                 , sqlbint
                                 , 0
                                 , indicator
                                 );
          }
          break;
          case SQL_SMALLINT:{
            char*        end     = NULL;
            SQLSMALLINT* sqlsint = NULL;
            if (param->value != NULL) {
              sqlsint  = db2alloc(sizeof(SQLSMALLINT), "SQLSMALLINT sqlsint");
              *sqlsint = strtol(param->value,&end,10);
              db2Debug2("sqlsint: %d",*sqlsint);
            }
            rc = SQLBindParameter( session->stmtp->hsql
                                 , col_num
                                 , SQL_PARAM_INPUT
                                 , SQL_C_SSHORT
                                 , colType
                                 , 0
                                 , 0
                                 , sqlsint
                                 , 0
                                 , indicator
                                 );
          }
          break;
          case SQL_INTEGER: {
            char*       end    = NULL;
            SQLINTEGER* sqlint = NULL;
            if (param->value != NULL) {
              sqlint  = db2alloc(sizeof(SQLINTEGER),"SQLINTEGER sqlint");
              *sqlint = strtol(param->value,&end,10);
              db2Debug2("sqlint: %d",*sqlint);
            }
            rc = SQLBindParameter( session->stmtp->hsql
                                 , col_num
                                 , SQL_PARAM_INPUT
                                 , SQL_C_SLONG
                                 , colType
                                 , 0
                                 , 0
                                 , sqlint
                                 , 0
                                 , indicator
                                 );
          }
          break;
          case SQL_DECIMAL:
          case SQL_NUMERIC:
          case SQL_FLOAT:
          case SQL_REAL:
          case SQL_DOUBLE:
          case SQL_DECFLOAT: {
            /*
             * Bind numeric values as strings.
             * The previous SQL_C_NUMERIC + SQL_NUMERIC_STRUCT path relied on parse2num_struct(), which hard-coded precision/scale and could
             * trigger DB2 CLI0111E / SQLSTATE 22003 for values that don't match the target column's precision/scale.
             */
            *indicator = (SQLLEN) ((param->value == NULL) ? SQL_NULL_DATA : SQL_NTS);
            db2Debug2("param_ind       : %d",*indicator);

            rc = SQLBindParameter( session->stmtp->hsql
                                 , col_num
                                 , SQL_PARAM_INPUT
                                 , SQL_C_CHAR
                                 , colType
                                 , colSize
                                 , 0
                                 , (SQLPOINTER) param->value
                                 , 0
                                 , indicator
                                 );
          }
          break;
          default: {
            snprintf(db2Message, ERRBUFSIZE, "unsupported sql number type: %d - %s" , colType, c2name(colType)); 
            db2Error_d(FDW_UNABLE_TO_CREATE_EXECUTION, "error executing isrt query: unable to bind parameter", db2Message);
          }
          break;
        }
      }
      break;
      case BIND_STRING: {
        db2Debug3("param->bindType: BIND_STRING");
        *indicator = (SQLLEN) ((param->value == NULL) ? SQL_NULL_DATA : SQL_NTS);
        db2Debug2("param_ind       : %d",*indicator);
        rc = SQLBindParameter( session->stmtp->hsql
                             , col_num
                             , SQL_PARAM_INPUT
                             , SQL_C_CHAR
                             , SQL_VARCHAR
                             , param->colSize
                             , 0
                             , (SQLPOINTER) param->value
                             , 0
                             , indicator
                             );
      }
      break;
      case BIND_LONGRAW: {
        db2Debug3("param->bindType: BIND_LONGRAW");
        /* binary data may contain zero bytes, so pass the real length instead of SQL_NTS */
        *indicator = (SQLLEN) ((param->value == NULL) ? SQL_NULL_DATA : (SQLLEN) param->value_len);
        db2Debug2("param_ind       : %d",*indicator);
        rc = SQLBindParameter( session->stmtp->hsql
                             , col_num
                             , SQL_PARAM_INPUT
                             , SQL_C_BINARY
                             , (param->colType == SQL_BLOB) ? SQL_LONGVARBINARY : param->colType
                             , param->colSize
                             , 0
                             , (SQLPOINTER) param->value
                             , (SQLLEN) param->value_len
                             , indicator
                             );
      }
      break;
      case BIND_LONG: {
        db2Debug3("param->bindType: BIND_LONG");
        *indicator = (SQLLEN) ((param->value == NULL) ? SQL_NULL_DATA : SQL_NTS);
        db2Debug2("param_ind       : %d",*indicator);
        db2Debug2("param->value    : '%s'",param->value);
        rc = SQLBindParameter( session->stmtp->hsql
                             , col_num
                             , SQL_PARAM_INPUT
                             , SQL_C_CHAR
                             , SQL_LONGVARCHAR
                             , param->colSize
                             , 0
                             , (SQLPOINTER) param->value
                             , 0
                             , indicator
                             );
      }
      break;
  }
  /* bind the value to the parameter */
  rc = db2CheckErr(rc,  session->stmtp->hsql, session->stmtp->type, __LINE__, __FILE__);
  if (rc != SQL_SUCCESS) {
    db2Error_d(FDW_UNABLE_TO_CREATE_EXECUTION, "error executing query: SQLBindParameter failed to bind parameter", db2Message);
  }
  db2Exit1();
}