#include <string.h>
#include "db2_fdw.h"
#include "DB2ResultColumn.h"

/** global variables */

/** external variables */
extern char         db2Message[ERRBUFSIZE];/* contains DB2 error messages, set by db2CheckErr()             */

/** external prototypes */
extern SQLRETURN    db2CheckErr          (SQLRETURN status, SQLHANDLE handle, SQLSMALLINT handleType, int line, char* file);
/** internal prototypes */
void                db2GetLob            (DB2Session* session, DB2ResultColumn* column, char** value, long* value_len);

/* db2GetLob
 * Get the LOB contents and store them in *value and *value_len.
 */
void db2GetLob (DB2Session* session, DB2ResultColumn* column, char** value, long* value_len) {
  SQLRETURN      rc     = SQL_SUCCESS;
  SQLRETURN      rawRc  = SQL_SUCCESS;
  SQLLEN         ind = 0;
  SQLCHAR        buf[LOB_CHUNK_SIZE+1];
  SQLSMALLINT    fcType = (column->colType == SQL_CLOB) ? SQL_C_CHAR : SQL_C_BINARY;
  /* SQL_C_CHAR needs room for the 0 terminator the driver appends, SQL_C_BINARY
   * has none and fills the whole buffer: request LOB_CHUNK_SIZE data bytes either
   * way, or every full BLOB chunk would lose its last byte to the copy below. */
  SQLLEN         bufLen = (fcType == SQL_C_CHAR) ? LOB_CHUNK_SIZE + 1 : LOB_CHUNK_SIZE;
  int            extend = 0;
  db2Entry1();
  db2Debug2("column->colName: '%s'",column->colName);
  db2Debug2("column->resnum :  %d ",column->resnum);
  /* initialize result buffer and length */
  *value     = NULL;
  *value_len = 0;
  /* read the LOB in chunks */
  do {
    db2Debug2("value_len: %ld",*value_len);
    db2Debug2("reading %ld byte chunck of data",(long) bufLen);
    rawRc = SQLGetData(session->stmtp->hsql, column->resnum, fcType, buf, bufLen, &ind);
    /* db2CheckErr() maps SQL_SUCCESS_WITH_INFO to SQL_SUCCESS, so the loop
     * condition below must be evaluated against rawRc, not against its
     * return value, or a multi-chunk LOB gets silently truncated to the
     * first LOB_CHUNK_SIZE bytes after just one iteration. */
    rc = db2CheckErr(rawRc,session->stmtp->hsql, session->stmtp->type, __LINE__, __FILE__);
    if (rc == SQL_ERROR) {
      db2Error_d ( FDW_UNABLE_TO_CREATE_EXECUTION, "error fetching result: SQLGetData failed to read LOB chunk", db2Message);
    }
    if (rc != 100) {
      switch(ind) {
        case SQL_NULL_DATA:
          db2Debug3("data length is null (SQL_NULL_DATA)");
          extend = 0;
        break;
        case SQL_NO_TOTAL:
          db2Debug3("undefined data length (SQL_NO_TOTAL)");
          extend = LOB_CHUNK_SIZE;
        break;
        default:
          db2Debug3("bytes still remaining: %d", ind);
          extend = (ind < LOB_CHUNK_SIZE) ? ind : LOB_CHUNK_SIZE;
        break;
      }
      /* extend result buffer by ind */
      db2Debug2("value_len: %ld", *value_len);
      db2Debug2("extend   : %d", extend);
      if (*value_len == 0) {
        if (extend > 0 || ind == 0) {
          /* ind == 0: empty, but not NULL LOB -> an empty value, not a NULL pointer */
          *value = db2alloc (*value_len + extend + 1,"*value");
        } else {
          *value = NULL;
          db2Debug3("not allocating space since the LOB value is apparently NULL");
        }
      } else {
        // reserve a byte for the 0 termination again: realloc gives back a
        // buffer sized to exactly what we ask for, it does not carry over
        // the spare byte reserved by the first db2alloc call above
        *value = db2realloc (*value_len + extend + 1, *value, "*value");
      }
      // append the buffer read to the value excluding 0 termination byte
      db2Debug2("*value    : %x", *value);
      db2Debug2("*value_len: %x", *value_len);
      if (*value != NULL) {
        db2Debug3("memcpy(%x,%x,%d)",*value+*value_len,buf,extend);
        memcpy(*value + *value_len, buf, extend);
        /* update LOB length */
        *value_len += extend;
      } else {
        db2Debug3("skipping value copy, since value is NULL");
      }
    }
  } while (rawRc == SQL_SUCCESS_WITH_INFO);

  /* string end for CLOBs */
  db2Debug2("*value   : %x" , *value);
  db2Debug2("value_len: %ld", *value_len);
  if (*value != NULL) {
    (*value)[*value_len] = '\0';
    db2Debug2("strlen of lob: %ld", strlen(*value));
  } else {
    db2Debug2("strlen of lob: 0 since *value is NULL");
  }
  db2Exit1();
}
