#ifndef DB2FDWXAABI_H
#define DB2FDWXAABI_H
/** DB2FdwXaAbi
 *  Handoff contract between db2_fdw and the optional companion extension
 *  db2_fdw_xa (two-phase commit coordinator), see DISTRIBUTED_TRANSACTIONS.md.
 *
 *  db2_fdw_xa publishes a pointer to one DB2FdwXaAbi struct through the
 *  PostgreSQL rendezvous variable DB2_FDW_XA_RENDEZVOUS from its _PG_init().
 *  db2_fdw looks it up at commit time. When the variable is unset, or the
 *  struct fails the checks below, db2_fdw behaves exactly as if db2_fdw_xa
 *  were not installed.
 *
 *  This header is the single source of truth for the layout: db2_fdw_xa
 *  compiles against this file directly (-I../include) and must never carry
 *  a copy of it.
 *
 *  Compatibility rules:
 *  - magic must equal DB2_FDW_XA_ABI_MAGIC, else it is not our struct.
 *  - abi_major must equal the consumer's DB2_FDW_XA_ABI_MAJOR exactly.
 *    Bump it on ANY incompatible change (removed, reordered, retyped or
 *    repurposed field, changed calling convention or return codes).
 *  - struct_size (as built by the provider) must cover every field the
 *    consumer uses (DB2_FDW_XA_ABI_MIN_SIZE). This check, not abi_minor,
 *    prevents reading past the end of an older provider's struct.
 *  - A minor bump may only APPEND fields after the last one. Consumers must
 *    still treat a NULL function pointer as "not implemented".
 *
 *  Naming: the contract is deliberately free of DB2 types. A branch is an
 *  opaque pointer owned by the caller, so the same shape could later serve
 *  a coordinator shared with other FDWs. Only the identifiers carry the
 *  db2_fdw prefix.
 *
 *  Only plain C types are used, so this header can be included from both
 *  the PostgreSQL side and the DB2 CLI side of either extension.
 */
#include <stddef.h>
#include <stdint.h>

/* name passed to find_rendezvous_variable() */
#define DB2_FDW_XA_RENDEZVOUS  "db2_fdw_xa_coordinator"

#define DB2_FDW_XA_ABI_MAGIC   0x44325841u   /* 'D2XA'                          */
#define DB2_FDW_XA_ABI_MAJOR   1             /* bump on ANY incompatible change */
#define DB2_FDW_XA_ABI_MINOR   3             /* bump on additive-only change    */

/* return values of pre_commit (ABI 1.0), abort_branch (ABI 1.1),
 * prepare_transaction (ABI 1.2) and client_prepare (ABI 1.3) */
#define DB2_FDW_XA_PASSTHROUGH 0  /* coordinator did nothing: db2_fdw ends the branch itself (SQLEndTran) */
#define DB2_FDW_XA_HANDLED     1  /* ABI 1.1: coordinator ended the branch (e.g. xa_end + xa_commit);
                                   * db2_fdw must not call SQLEndTran, only reset its own state */
/* A provider returns DB2_FDW_XA_HANDLED only for connections it enrolled
 * through before_connect/connected (ABI 1.1). Only consumers of ABI >= 1.1
 * call those, so an ABI 1.0 consumer, which raises an ERROR for any result
 * other than DB2_FDW_XA_PASSTHROUGH, never sees it. */

/* Example: does the provider's struct contain a usable "field"?
 *   DB2_FDW_XA_HAS(xa, before_connect) */
#define DB2_FDW_XA_HAS(xa, field) \
  ((xa)->struct_size >= offsetof(DB2FdwXaAbi, field) + sizeof(((DB2FdwXaAbi*) 0)->field) \
   && (xa)->field != NULL)

typedef struct DB2FdwXaAbi {
  /* --- permanent header, identical in every ABI version --- */
  uint32_t      magic;            /* == DB2_FDW_XA_ABI_MAGIC                     */
  uint32_t      struct_size;      /* sizeof(DB2FdwXaAbi) as built by the provider */
  uint16_t      abi_major;        /* == DB2_FDW_XA_ABI_MAJOR of the provider      */
  uint16_t      abi_minor;        /* == DB2_FDW_XA_ABI_MINOR of the provider      */

  /* --- ABI 1.0: fixed for the lifetime of major 1 --- */
  const char*   provider_version; /* provider's extension version, for diagnostics */

  /* Called by db2_fdw at XACT_EVENT_PRE_COMMIT / XACT_EVENT_PARALLEL_PRE_COMMIT
   * once per branch (DB2 connection) that has an open remote transaction,
   * before db2_fdw commits that branch.
   *   branch       opaque handle identifying the connection; stable for as long
   *                as the connection stays cached in the backend
   *   is_parallel  nonzero for XACT_EVENT_PARALLEL_PRE_COMMIT
   * Returns DB2_FDW_XA_PASSTHROUGH (db2_fdw commits with SQLEndTran) or, for a
   * connection enrolled through the ABI 1.1 hooks, DB2_FDW_XA_HANDLED (the
   * provider committed it). May ereport(ERROR) to abort the local transaction. */
  int         (*pre_commit)(void* branch, int is_parallel);

  /* --- ABI 1.1 --- */

  /* Called by db2_fdw before it opens a new DB2 connection (SQLDriverConnect).
   * DB2 only enrolls connections opened after the database was xa_open'ed,
   * and after the first xa_open in a process it refuses connections to any
   * database that was not (SQL1248N), so the provider must xa_open here.
   *   dbserver     db2_fdw's dbserver option (DSN / catalog alias)
   *   user         DB2 user, or NULL (JWT authentication)
   *   password     password, or NULL
   *   jwt_token    JWT token, or NULL
   * May ereport(ERROR) to refuse the connection. */
  void        (*before_connect)(const char* dbserver, const char* user, const char* password, const char* jwt_token);

  /* Called after the connection is open and cached: from now on "branch"
   * identifies it in every other call. dbserver/user as in before_connect. */
  void        (*connected)(void* branch, const char* dbserver, const char* user);

  /* Called before db2_fdw closes the connection and frees "branch". The
   * provider must drop every reference to it. Must not ereport(ERROR). */
  void        (*disconnected)(void* branch);

  /* Called by db2_fdw at XACT_EVENT_ABORT / XACT_EVENT_PARALLEL_ABORT once per
   * branch that has an open remote transaction, before db2_fdw rolls it back.
   * Returns DB2_FDW_XA_PASSTHROUGH (db2_fdw rolls back with SQLEndTran) or
   * DB2_FDW_XA_HANDLED (the provider rolled it back, e.g. xa_end + xa_rollback).
   * Runs during abort: must not ereport(ERROR), report problems as WARNING. */
  int         (*abort_branch)(void* branch, int is_parallel);

  /* Called by db2_fdw when it begins a remote transaction on a connection,
   * before the first SQL statement of the local transaction runs on it.
   *   two_phase_commit  the server option two_phase_commit (0/1) of the
   *                     foreign server being used. All servers that use the
   *                     same connection within one local transaction must
   *                     agree, db2_fdw raises an ERROR otherwise.
   * The provider starts its XA branch here (xa_start) if it enrolls the
   * connection. May ereport(ERROR); the remote transaction then counts as
   * not begun, so neither pre_commit nor abort_branch is called for it. */
  void        (*begin_transaction)(void* branch, int two_phase_commit);

  /* --- ABI 1.2 --- */

  /* Called by db2_fdw once per transaction, at the first pre-commit callback
   * and before any connection commits, when the transaction modified data in
   * two or more DB2 databases and every connection that modified data began
   * its remote transaction with two_phase_commit on.
   *   branches  the connections that modified data
   *   n         number of entries in branches
   * The provider runs phase one of two-phase commit (durable log, xa_prepare
   * of every database's branch) and returns DB2_FDW_XA_HANDLED; it then
   * finishes the branches itself after the local commit or abort, and
   * pre_commit returns DB2_FDW_XA_HANDLED for their connections. Any other
   * result means the provider did nothing: db2_fdw then refuses the commit.
   * May ereport(ERROR) to abort the local transaction (e.g. a failed
   * xa_prepare); the prepared branches are rolled back. */
  int         (*prepare_transaction)(void* const* branches, int n);

  /* --- ABI 1.3 --- */

  /* Called by db2_fdw once per transaction at XACT_EVENT_PRE_PREPARE, i.e.
   * when a client runs PREPARE TRANSACTION, when the transaction modified
   * data in at least one DB2 database and every connection that modified
   * data began its remote transaction with two_phase_commit on.
   *   branches  the connections that modified data
   *   n         number of entries in branches (at least 1)
   * The provider prepares the branch of every database written (durable log,
   * xa_prepare, also for a single database) and returns DB2_FDW_XA_HANDLED;
   * the branches then stay prepared after the local PREPARE TRANSACTION and
   * are finished when COMMIT PREPARED or ROLLBACK PREPARED decides the local
   * transaction, possibly in another session or after a restart. db2_fdw
   * afterwards calls pre_commit for every connection with an open remote
   * transaction; it returns DB2_FDW_XA_HANDLED for the prepared ones. Any
   * other result means the provider did nothing: db2_fdw then refuses to
   * prepare. May ereport(ERROR); the prepared branches are rolled back. */
  int         (*client_prepare)(void* const* branches, int n);

  /* later minor versions append new fields here, never earlier */
} DB2FdwXaAbi;

/* smallest provider struct this build of the consumer can use */
#define DB2_FDW_XA_ABI_MIN_SIZE \
  (offsetof(DB2FdwXaAbi, pre_commit) + sizeof(((DB2FdwXaAbi*) 0)->pre_commit))

#endif
