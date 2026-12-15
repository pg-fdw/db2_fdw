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
#define DB2_FDW_XA_ABI_MINOR   0             /* bump on additive-only change    */

/* return values of pre_commit */
#define DB2_FDW_XA_PASSTHROUGH 0  /* coordinator did nothing: db2_fdw commits the branch itself */
/* ABI 1.0 defines no other value. db2_fdw raises an ERROR for anything else,
 * so a provider can never make db2_fdw skip a commit by accident. */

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
   * May ereport(ERROR) to abort the local transaction. */
  int         (*pre_commit)(void* branch, int is_parallel);

  /* later minor versions append new fields here, never earlier */
} DB2FdwXaAbi;

/* smallest provider struct this build of the consumer can use */
#define DB2_FDW_XA_ABI_MIN_SIZE \
  (offsetof(DB2FdwXaAbi, pre_commit) + sizeof(((DB2FdwXaAbi*) 0)->pre_commit))

#endif
