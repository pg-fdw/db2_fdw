#ifndef DB2_FDW_XA_H
#define DB2_FDW_XA_H
/*-------------------------------------------------------------------------------
 *
 * xa.h
 * Definitions shared by the coordinator (xaCoordinator.c) and the in-doubt
 * resolver (xaResolver.c) of db2_fdw_xa. Internal to db2_fdw_xa; the contract
 * with db2_fdw is ../include/DB2FdwXaAbi.h only.
 *
 *-------------------------------------------------------------------------------
 */

/* ---- X/Open XA definitions (the DB2 client ships no xa.h) ---- */
#define XIDDATASIZE  128
#define MAXGTRIDSIZE  64
#define MAXBQUALSIZE  64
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
/* static registration: the coordinator calls xa_start itself (the dynamic
 * db2xa_switch_std would expect a transaction manager's ax_reg instead) */
extern struct xa_switch_t db2xa_switch_static_std;
#define TMNOFLAGS    0x00000000L
#define TMFAIL       0x20000000L
#define TMSUCCESS    0x04000000L
#define TMONEPHASE   0x40000000L
#define XA_OK        0
#define XA_RDONLY    3
#define XA_HEURMIX   5
#define XA_HEURRB    6
#define XA_HEURCOM   7
#define XA_HEURHAZ   8
#define XA_RBBASE    100
#define XA_RBEND     107
#define XAER_NOTA    (-4)

/* formatID of every XID db2_fdw_xa creates: 'D2FX'. Recovery must only ever
 * touch XIDs with this formatID. */
#define DB2_FDW_XA_FORMAT_ID 0x44324658L

/* directory of the prepare logs, relative to the data directory */
#define XA_LOG_DIR "pg_db2_fdw_xact"

/* xaCoordinator.c */
extern const char* xaResult  (int rc);
extern bool        xaInjected(const char* what);
extern bool        xaEnabled;

/* xaResolver.c */
extern void        xaResolverInit (void);
extern bool        xaHasLogs (Oid dboid);
extern bool        xaResolveDatabase (Oid dboid);

#endif
