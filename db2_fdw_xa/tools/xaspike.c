/* xaspike.c - XA prototype for db2_fdw_xa (see DISTRIBUTED_TRANSACTIONS.md,
 * "Phase 1 prototype results"). Drives DB2 XA from a single-threaded process
 * the way db2_fdw_xa does: the XA switch for transaction boundaries, CLI for
 * SQL. Rerun it to re-verify those results on a new DB2 client version.
 * Not part of the extension build.
 *
 * build:  gcc -Wall -rdynamic -o xaspike xaspike.c \
 *           -I$DB2_HOME/include -L$DB2_HOME/lib64 -ldb2
 * run:    LD_LIBRARY_PATH=$DB2_HOME/lib64 ./xaspike <switch> <mode> [arg]
 *   switch: std (db2xa_switch_std, dynamic) | static_std (db2xa_switch_static_std)
 *   mode:
 *     setup / cleanup  create / drop the scratch table XAPROBE in XAP_DB
 *                      (run setup with XAP_DB=<second db> too before "multi")
 *     basic      2PC, one-phase, rollback, read-only branch, SQL outside a branch
 *     endtran    SQLEndTran inside an active branch
 *     two        second xa_open for the same database under another alias
 *     multi      two databases (XAP_DB, XAP_DB2), one gtrid, both write, 2PC;
 *                XAP_DB3: connect to a database never xa_open'ed
 *     pre        connection opened before xa_open
 *     closethen  connect to a non-opened database after xa_open + xa_close
 *     reverse    non-XA connection opened first, used after xa_open
 *     crash1     prepare a branch, then exit without commit
 *     crash2     new process: xa_recover and commit in-doubt branches
 *     count      helper for verification: COUNT(*) FROM XAPROBE WHERE <arg>,
 *                in a process that never calls xa_open (always uses XAP_DB)
 *   [arg]: extra xa_open parameters (e.g. "SREG=T"), or the WHERE clause for count
 * env:    XAP_DB (default SAMPLE), XAP_DB2 (default sample), XAP_DB3,
 *         XAP_UID (default db2app), XAP_PWD (required, never hard-coded)
 */
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sqlcli1.h>

/* ---- X/Open XA definitions (the DB2 client ships no xa.h) ---- */
#define XIDDATASIZE 128
typedef struct { long formatID; long gtrid_length; long bqual_length; char data[XIDDATASIZE]; } XID;
struct xa_switch_t {
  char name[32]; long flags; long version;
  int (*xa_open_entry)(char*, int, long);
  int (*xa_close_entry)(char*, int, long);
  int (*xa_start_entry)(XID*, int, long);
  int (*xa_end_entry)(XID*, int, long);
  int (*xa_rollback_entry)(XID*, int, long);
  int (*xa_prepare_entry)(XID*, int, long);
  int (*xa_commit_entry)(XID*, int, long);
  int (*xa_recover_entry)(XID*, long, int, long);
  int (*xa_forget_entry)(XID*, int, long);
  int (*xa_complete_entry)(int*, int*, int, long);
};
extern struct xa_switch_t db2xa_switch_std, db2xa_switch_static_std;
#define TMNOFLAGS    0x00000000L
#define TMJOIN       0x00200000L
#define TMENDRSCAN   0x00800000L
#define TMSTARTRSCAN 0x01000000L
#define TMSUCCESS    0x04000000L
#define TMONEPHASE   0x40000000L

static const char* xarc(int rc) {
  switch (rc) {
    case 0: return "XA_OK"; case 3: return "XA_RDONLY"; case 4: return "XA_RETRY";
    case 5: return "XA_HEURMIX"; case 6: return "XA_HEURRB"; case 7: return "XA_HEURCOM"; case 8: return "XA_HEURHAZ";
    case -2: return "XAER_ASYNC"; case -3: return "XAER_RMERR"; case -4: return "XAER_NOTA"; case -5: return "XAER_INVAL";
    case -6: return "XAER_PROTO"; case -7: return "XAER_RMFAIL"; case -8: return "XAER_DUPID"; case -9: return "XAER_OUTSIDE";
  }
  if (rc >= 100 && rc <= 107) return "XA_RB*";
  return "?";
}

/* ---- dynamic registration exits: exported so libdb2 can find them ---- */
static int axRegCalls = 0, axUnregCalls = 0;
int ax_reg (int rmid, XID* xid, long flags) {
  axRegCalls++;
  printf("    >> ax_reg(rmid=%d, flags=0x%lx) called by DB2\n", rmid, flags);
  if (xid) xid->formatID = -1;   /* no global transaction: we never hand out XIDs this way */
  return 0;
}
int ax_unreg (int rmid, long flags) {
  axUnregCalls++;
  printf("    >> ax_unreg(rmid=%d, flags=0x%lx) called by DB2\n", rmid, flags);
  return 0;
}

static struct xa_switch_t* sw;
static const char *DB, *DB2ND, *UID, *PWD, *EXTRA;

static void mkxid (XID* x, const char* gtrid, const char* bqual) {
  memset(x, 0, sizeof *x);
  x->formatID = 0x44324658;  /* 'D2FX' */
  x->gtrid_length = (long) strlen(gtrid);
  x->bqual_length = (long) strlen(bqual);
  memcpy(x->data, gtrid, strlen(gtrid));
  memcpy(x->data + strlen(gtrid), bqual, strlen(bqual));
}

#define XA(call, label) do { int _rc = (call); printf("  %-38s -> %d %s\n", label, _rc, xarc(_rc)); last = _rc; } while (0)
static int last;

static void cliErr (SQLSMALLINT t, SQLHANDLE h, const char* what) {
  SQLCHAR st[6], msg[512]; SQLINTEGER nat; SQLSMALLINT len; int i = 1;
  while (SQLGetDiagRec(t, h, i++, st, &nat, msg, sizeof msg, &len) == SQL_SUCCESS)
    printf("    [%s] SQLSTATE %s native %d: %.300s\n", what, st, (int) nat, msg);
}

static SQLHENV henv;
static SQLHDBC connect_db (const char* db, int autocommit) {
  SQLHDBC hdbc; char cs[512]; SQLCHAR out[512]; SQLSMALLINT outl; SQLRETURN rc;
  SQLAllocHandle(SQL_HANDLE_DBC, henv, &hdbc);
  snprintf(cs, sizeof cs, "DSN=%s;UID=%s;PWD=%s;", db, UID, PWD);
  rc = SQLDriverConnect(hdbc, NULL, (SQLCHAR*) cs, SQL_NTS, out, sizeof out, &outl, SQL_DRIVER_NOPROMPT);
  printf("  SQLDriverConnect(DSN=%s)                -> %d\n", db, rc);
  if (rc != SQL_SUCCESS && rc != SQL_SUCCESS_WITH_INFO) { cliErr(SQL_HANDLE_DBC, hdbc, "connect"); exit(2); }
  SQLSetConnectAttr(hdbc, SQL_ATTR_AUTOCOMMIT, (SQLPOINTER)(long)(autocommit ? SQL_AUTOCOMMIT_ON : SQL_AUTOCOMMIT_OFF), SQL_IS_UINTEGER);
  {
    SQLINTEGER v = -1; rc = SQLGetConnectAttr(hdbc, SQL_ATTR_HANDLE_XA_ASSOCIATED, &v, SQL_IS_INTEGER, NULL);
    printf("  SQL_ATTR_HANDLE_XA_ASSOCIATED            -> rc %d value %d\n", rc, (int) v);
  }
  return hdbc;
}

static int exec (SQLHDBC hdbc, const char* sql) {
  SQLHSTMT st; SQLRETURN rc;
  SQLAllocHandle(SQL_HANDLE_STMT, hdbc, &st);
  rc = SQLExecDirect(st, (SQLCHAR*) sql, SQL_NTS);
  printf("  exec %-34.34s -> %d\n", sql, rc);
  if (rc != SQL_SUCCESS && rc != SQL_SUCCESS_WITH_INFO && rc != SQL_NO_DATA) cliErr(SQL_HANDLE_STMT, st, "exec");
  SQLFreeHandle(SQL_HANDLE_STMT, st);
  return rc;
}

static long count (SQLHDBC hdbc, const char* where) {
  SQLHSTMT st; char sql[256]; SQLINTEGER n = -1; SQLLEN ind; SQLRETURN rc;
  SQLAllocHandle(SQL_HANDLE_STMT, hdbc, &st);
  snprintf(sql, sizeof sql, "SELECT COUNT(*) FROM XAPROBE WHERE %s", where);
  rc = SQLExecDirect(st, (SQLCHAR*) sql, SQL_NTS);
  if (rc == SQL_SUCCESS || rc == SQL_SUCCESS_WITH_INFO) { SQLFetch(st); SQLGetData(st, 1, SQL_C_LONG, &n, 0, &ind); }
  else cliErr(SQL_HANDLE_STMT, st, "count");
  SQLFreeHandle(SQL_HANDLE_STMT, st);
  return (long) n;
}

/* verify from a separate process that never calls xa_open, committed data only */
static const char* self;
static long verify (const char* where) {
  char cmd[512]; FILE* f; long n = -1;
  snprintf(cmd, sizeof cmd, "%s std count \"%s\" 2>&1 | sed -n 's/^COUNT=//p'", self, where);
  fflush(stdout);
  if ((f = popen(cmd, "r")) != NULL) { if (fscanf(f, "%ld", &n) != 1) n = -1; pclose(f); }
  printf("  verify (separate non-XA process) %s => %ld row(s)\n", where, n);
  return n;
}

static int xaopen (const char* db, int rmid) {
  char info[512];
  snprintf(info, sizeof info, "DB=%s,UID=%s,PWD=%s%s%s", db, UID, PWD, EXTRA[0] ? "," : "", EXTRA);
  printf("  xa_open info: DB=%s,UID=%s,PWD=***%s%s rmid=%d\n", db, UID, EXTRA[0] ? "," : "", EXTRA, rmid);
  XA(sw->xa_open_entry(info, rmid, TMNOFLAGS), "xa_open");
  return last;
}

static int recover (int rmid, XID* out, int max) {
  XID buf[32]; int n, i;
  n = sw->xa_recover_entry(buf, 32, rmid, TMSTARTRSCAN | TMENDRSCAN);
  printf("  xa_recover                               -> %d%s\n", n, n < 0 ? xarc(n) : " in-doubt branch(es)");
  for (i = 0; i < n; i++) {
    printf("    fmt=0x%lx gtrid=%.*s bqual=%.*s\n", buf[i].formatID, (int) buf[i].gtrid_length, buf[i].data,
           (int) buf[i].bqual_length, buf[i].data + buf[i].gtrid_length);
    if (out && i < max) out[i] = buf[i];
  }
  return n;
}

int main (int argc, char** argv) {
  const char* mode; char g[64];
  if (argc < 3) { fprintf(stderr, "usage: %s std|static_std mode [extra]\n", argv[0]); return 1; }
  self  = argv[0];
  sw    = strcmp(argv[1], "static_std") == 0 ? &db2xa_switch_static_std : &db2xa_switch_std;
  mode  = argv[2];
  EXTRA = argc > 3 ? argv[3] : "";
  DB    = getenv("XAP_DB")  ? getenv("XAP_DB")  : "SAMPLE";
  DB2ND = getenv("XAP_DB2") ? getenv("XAP_DB2") : "sample";
  UID   = getenv("XAP_UID") ? getenv("XAP_UID") : "db2app";
  PWD   = getenv("XAP_PWD");
  if (!PWD) { fprintf(stderr, "XAP_PWD not set\n"); return 1; }
  printf("== switch %s (flags 0x%lx), mode %s\n", argv[1], sw->flags, mode);
  snprintf(g, sizeof g, "pg.%d", (int) getpid());

  if (strcmp(mode, "count") == 0) {   /* helper for verify(): no xa_open in this process */
    SQLHDBC h; long n;
    SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &henv);
    h = connect_db(DB, 0);
    n = count(h, EXTRA);
    SQLEndTran(SQL_HANDLE_DBC, h, SQL_ROLLBACK);
    printf("COUNT=%ld\n", n);
    return 0;
  }
  if (strcmp(mode, "setup") == 0 || strcmp(mode, "cleanup") == 0) {
    SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &henv);
    SQLHDBC h = connect_db(DB, 1);
    exec(h, "DROP TABLE XAPROBE");
    if (mode[0] == 's') exec(h, "CREATE TABLE XAPROBE (ID INTEGER NOT NULL, TAG VARCHAR(40))");
    SQLDisconnect(h); return 0;
  }

  if (strcmp(mode, "pre") == 0) {   /* connection opened BEFORE xa_open */
    XID x; SQLHDBC h; char ins[128]; SQLINTEGER v = -1;
    SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &henv);
    puts("-- connect first, xa_open afterwards");
    h = connect_db(DB, 0);
    exec(h, "SELECT 1 FROM SYSIBM.SYSDUMMY1");
    SQLEndTran(SQL_HANDLE_DBC, h, SQL_COMMIT);
    if (xaopen(DB, 1) != 0) return 3;
    SQLGetConnectAttr(h, SQL_ATTR_HANDLE_XA_ASSOCIATED, &v, SQL_IS_INTEGER, NULL);
    printf("  pre-existing conn XA_ASSOCIATED after xa_open -> %d\n", (int) v);
    mkxid(&x, g, "p1");
    XA(sw->xa_start_entry(&x, 1, TMNOFLAGS), "xa_start");
    snprintf(ins, sizeof ins, "INSERT INTO XAPROBE VALUES (30, '%s pre')", g); exec(h, ins);
    XA(sw->xa_end_entry(&x, 1, TMSUCCESS), "xa_end(TMSUCCESS)");
    XA(sw->xa_rollback_entry(&x, 1, TMNOFLAGS), "xa_rollback (row must vanish if conn is in the branch)");
    {
      SQLRETURN rc = SQLEndTran(SQL_HANDLE_DBC, h, SQL_ROLLBACK);
      printf("  SQLEndTran(ROLLBACK) afterwards         -> %d\n", rc);
    }
    verify("ID = 30");
    SQLDisconnect(h);
    XA(sw->xa_close_entry("", 1, TMNOFLAGS), "xa_close");
    return 0;
  }

  if (strcmp(mode, "closethen") == 0) {   /* is a non-opened database reachable after xa_close? */
    SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &henv);
    if (xaopen(DB, 1) != 0) return 3;
    XA(sw->xa_close_entry("", 1, TMNOFLAGS), "xa_close");
    { SQLHDBC h = connect_db(DB2ND, 0); exec(h, "SELECT 1 FROM SYSIBM.SYSDUMMY1"); SQLDisconnect(h); }
    return 0;
  }
  if (strcmp(mode, "reverse") == 0) {   /* plain connection to DB2ND first, then xa_open DB, then use it */
    SQLHDBC h;
    SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &henv);
    h = connect_db(DB2ND, 0);
    if (xaopen(DB, 1) != 0) return 3;
    exec(h, "SELECT 1 FROM SYSIBM.SYSDUMMY1");
    printf("  SQLEndTran(COMMIT) on pre-existing non-XA conn -> %d\n", SQLEndTran(SQL_HANDLE_DBC, h, SQL_COMMIT));
    SQLDisconnect(h);
    XA(sw->xa_close_entry("", 1, TMNOFLAGS), "xa_close");
    return 0;
  }

  /* XA first, then CLI (IBM: xa_open must precede the SQL connection) */
  if (xaopen(DB, 1) != 0) return 3;
  SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &henv);

  if (strcmp(mode, "multi") == 0) {   /* two different databases: DB (rm1) and XAP_DB2 (rm2) */
    XID a, b; SQLHDBC ha, hb; char ins[128]; int rm2ok;
    puts("-- two databases, one gtrid, two branches");
    rm2ok = xaopen(DB2ND, 2) == 0;
    ha = connect_db(DB, 0);
    hb = connect_db(DB2ND, 0);
    mkxid(&a, g, "m1"); mkxid(&b, g, "m2");
    XA(sw->xa_start_entry(&a, 1, TMNOFLAGS), "xa_start rm1");
    if (rm2ok) XA(sw->xa_start_entry(&b, 2, TMNOFLAGS), "xa_start rm2");
    snprintf(ins, sizeof ins, "INSERT INTO XAPROBE VALUES (40, '%s db1')", g); exec(ha, ins);
    snprintf(ins, sizeof ins, "INSERT INTO XAPROBE VALUES (41, '%s db2')", g); exec(hb, ins);
    XA(sw->xa_end_entry(&a, 1, TMSUCCESS), "xa_end rm1");
    if (rm2ok) XA(sw->xa_end_entry(&b, 2, TMSUCCESS), "xa_end rm2");
    XA(sw->xa_prepare_entry(&a, 1, TMNOFLAGS), "xa_prepare rm1");
    if (rm2ok) XA(sw->xa_prepare_entry(&b, 2, TMNOFLAGS), "xa_prepare rm2");
    XA(sw->xa_commit_entry(&a, 1, TMNOFLAGS), "xa_commit rm1");
    if (rm2ok) XA(sw->xa_commit_entry(&b, 2, TMNOFLAGS), "xa_commit rm2");
    verify("ID = 40");
    { const char* save = DB; DB = DB2ND; verify("ID = 41"); DB = save; }
    puts("-- connection to a third database that was never xa_open'ed");
    {
      const char* third = getenv("XAP_DB3");
      if (third) { SQLHDBC h3; const char* save = DB; DB = third; h3 = connect_db(third, 0); DB = save; SQLDisconnect(h3); }
      else puts("  (XAP_DB3 not set, skipped)");
    }
    SQLDisconnect(ha); SQLDisconnect(hb);
    if (rm2ok) XA(sw->xa_close_entry("", 2, TMNOFLAGS), "xa_close rm2");
  }

  if (strcmp(mode, "basic") == 0) {
    XID x; SQLHDBC h = connect_db(DB, 0);
    printf("  rows before: %ld\n", verify("1=1"));
    char ins[128];
    puts("-- two-phase: start / insert / end / prepare / recover / commit");
    mkxid(&x, g, "b1");
    XA(sw->xa_start_entry(&x, 1, TMNOFLAGS), "xa_start");
    snprintf(ins, sizeof ins, "INSERT INTO XAPROBE VALUES (1, '%s 2pc')", g); exec(h, ins);
    XA(sw->xa_end_entry(&x, 1, TMSUCCESS), "xa_end(TMSUCCESS)");
    XA(sw->xa_prepare_entry(&x, 1, TMNOFLAGS), "xa_prepare");
    recover(1, NULL, 0);
    XA(sw->xa_commit_entry(&x, 1, TMNOFLAGS), "xa_commit");
    verify("ID = 1");

    puts("-- one-phase: start / insert / end / commit(TMONEPHASE)");
    mkxid(&x, g, "b2");
    XA(sw->xa_start_entry(&x, 1, TMNOFLAGS), "xa_start");
    snprintf(ins, sizeof ins, "INSERT INTO XAPROBE VALUES (2, '%s 1pc')", g); exec(h, ins);
    XA(sw->xa_end_entry(&x, 1, TMSUCCESS), "xa_end(TMSUCCESS)");
    XA(sw->xa_commit_entry(&x, 1, TMONEPHASE), "xa_commit(TMONEPHASE)");
    verify("ID = 2");

    puts("-- rollback: start / insert / end / rollback");
    mkxid(&x, g, "b3");
    XA(sw->xa_start_entry(&x, 1, TMNOFLAGS), "xa_start");
    snprintf(ins, sizeof ins, "INSERT INTO XAPROBE VALUES (3, '%s rb')", g); exec(h, ins);
    XA(sw->xa_end_entry(&x, 1, TMSUCCESS), "xa_end(TMSUCCESS)");
    XA(sw->xa_rollback_entry(&x, 1, TMNOFLAGS), "xa_rollback");
    verify("ID = 3");

    puts("-- read-only branch: start / select / end / prepare");
    mkxid(&x, g, "b4");
    XA(sw->xa_start_entry(&x, 1, TMNOFLAGS), "xa_start");
    printf("  select count in branch => %ld\n", count(h, "1=1"));
    XA(sw->xa_end_entry(&x, 1, TMSUCCESS), "xa_end(TMSUCCESS)");
    XA(sw->xa_prepare_entry(&x, 1, TMNOFLAGS), "xa_prepare (read-only)");
    if (last == 0) XA(sw->xa_commit_entry(&x, 1, TMNOFLAGS), "xa_commit");

    puts("-- SQL outside any branch (local transaction on an XA connection)");
    exec(h, "UPDATE XAPROBE SET TAG = TAG WHERE ID = 1");
    {
      SQLRETURN rc = SQLEndTran(SQL_HANDLE_DBC, h, SQL_COMMIT);
      printf("  SQLEndTran(COMMIT) outside branch       -> %d\n", rc);
      if (rc != SQL_SUCCESS) cliErr(SQL_HANDLE_DBC, h, "endtran");
    }
    SQLDisconnect(h);
  }
  else if (strcmp(mode, "endtran") == 0) {
    XID x; SQLHDBC h = connect_db(DB, 0); SQLRETURN rc; char ins[128];
    puts("-- SQLEndTran inside an active branch");
    mkxid(&x, g, "e1");
    XA(sw->xa_start_entry(&x, 1, TMNOFLAGS), "xa_start");
    snprintf(ins, sizeof ins, "INSERT INTO XAPROBE VALUES (5, '%s endtran')", g); exec(h, ins);
    rc = SQLEndTran(SQL_HANDLE_DBC, h, SQL_COMMIT);
    printf("  SQLEndTran(COMMIT) inside branch        -> %d\n", rc);
    if (rc != SQL_SUCCESS) cliErr(SQL_HANDLE_DBC, h, "endtran");
    XA(sw->xa_end_entry(&x, 1, TMSUCCESS), "xa_end(TMSUCCESS)");
    XA(sw->xa_rollback_entry(&x, 1, TMNOFLAGS), "xa_rollback");
    verify("ID = 5");
    SQLDisconnect(h);
  }
  else if (strcmp(mode, "two") == 0) {
    XID a, b; SQLHDBC ha, hb; char ins[128];
    puts("-- two RMs, same database via two aliases, one gtrid, two bquals");
    if (xaopen(DB2ND, 2) != 0) puts("  (second xa_open failed)");
    ha = connect_db(DB, 0);
    hb = connect_db(DB2ND, 0);
    mkxid(&a, g, "c1"); mkxid(&b, g, "c2");
    XA(sw->xa_start_entry(&a, 1, TMNOFLAGS), "xa_start rm1");
    XA(sw->xa_start_entry(&b, 2, TMNOFLAGS), "xa_start rm2");
    snprintf(ins, sizeof ins, "INSERT INTO XAPROBE VALUES (10, '%s rm1')", g); exec(ha, ins);
    snprintf(ins, sizeof ins, "INSERT INTO XAPROBE VALUES (11, '%s rm2')", g); exec(hb, ins);
    XA(sw->xa_end_entry(&a, 1, TMSUCCESS), "xa_end rm1");
    XA(sw->xa_end_entry(&b, 2, TMSUCCESS), "xa_end rm2");
    XA(sw->xa_prepare_entry(&a, 1, TMNOFLAGS), "xa_prepare rm1");
    XA(sw->xa_prepare_entry(&b, 2, TMNOFLAGS), "xa_prepare rm2");
    recover(1, NULL, 0);
    XA(sw->xa_commit_entry(&a, 1, TMNOFLAGS), "xa_commit rm1");
    XA(sw->xa_commit_entry(&b, 2, TMNOFLAGS), "xa_commit rm2");
    verify("ID IN (10, 11)");
    SQLDisconnect(ha); SQLDisconnect(hb);
  }
  else if (strcmp(mode, "crash1") == 0) {
    XID x; SQLHDBC h = connect_db(DB, 0); char ins[128];
    puts("-- prepare, then die without commit");
    mkxid(&x, g, "k1");
    XA(sw->xa_start_entry(&x, 1, TMNOFLAGS), "xa_start");
    snprintf(ins, sizeof ins, "INSERT INTO XAPROBE VALUES (20, '%s crash')", g); exec(h, ins);
    XA(sw->xa_end_entry(&x, 1, TMSUCCESS), "xa_end(TMSUCCESS)");
    XA(sw->xa_prepare_entry(&x, 1, TMNOFLAGS), "xa_prepare");
    printf("  prepared gtrid=%s bqual=k1, now _exit(0) without commit\n", g);
    fflush(stdout); _exit(0);
  }
  else if (strcmp(mode, "crash2") == 0) {
    XID found[32]; int n, i;
    puts("-- new process: recover in-doubt branches and commit them");
    n = recover(1, found, 32);
    for (i = 0; i < n && i < 32; i++)
      XA(sw->xa_commit_entry(&found[i], 1, TMNOFLAGS), "xa_commit (recovered)");
    recover(1, NULL, 0);
    verify("ID = 20");
  }
  XA(sw->xa_close_entry("", 1, TMNOFLAGS), "xa_close");
  printf("  ax_reg calls: %d, ax_unreg calls: %d\n", axRegCalls, axUnregCalls);
  return 0;
}
