#include <postgres.h>
#include <utils/rel.h>
#include <access/xact.h>
#include "db2_fdw.h"
#include "DB2FdwState.h"

/** external prototypes */
extern DB2FdwState* db2GetFdwState       (Oid foreigntableid, double* sample_percent, bool drescribe);
extern DB2Session*  db2GetSession        (const char* connectstring, char* user, char* password, char* jwt_token, int two_phase_commit, int curlevel);
extern int          db2ExecuteTruncate   (DB2Session* session, const char* query);
extern int          db2SessionWrote      (DB2Session* session);
extern void         db2CloseStatement    (DB2Session* session);

/** local prototypes */
       void         db2ExecForeignTruncate  (List *rels, DropBehavior behavior, bool restart_seqs);
static DB2FdwState* db2BuildTruncateFdwState(Relation rel, bool restart_seqs);

/* ExecForeignTruncate
 *
 * Called once per foreign server. All relations in "rels" must belong
 * to that server.
 *
 * DB2's TRUNCATE ... IMMEDIATE is fast, but it must be the first statement of
 * a unit of work and cannot be undone. db2_fdw therefore commits the DB2 unit
 * of work before and after it. That is only safe if nothing but reads would
 * be committed, so TRUNCATE is refused, before any table is truncated, when
 * - the server has two_phase_commit on (an XA branch cannot be committed
 *   on its own),
 * - it runs in a subtransaction (the commit discards the DB2 savepoints),
 * - the transaction already modified data through the same DB2 connection
 *   (the commit would make those changes permanent behind the user's back).
 * In a transaction block a warning says that ROLLBACK does not undo it.
 * Each error tells the user to use DELETE FROM, which is transactional.
 */
void db2ExecForeignTruncate(List *rels, DropBehavior behavior, bool restart_seqs) {
  List*        states    = NIL;
  ListCell*    lc;

  db2Entry1();
  /* Optionally, you could inspect "behavior" (DROP_CASCADE / DROP_RESTRICT) and try to be clever.
   * In practice, Db2 won't cascade TRUNCATE through RI anyway, so we just ignore it and let DB2 raise an error if there
   * are incompatible constraints.
   */
  foreach(lc, rels) {
    Relation     rel       = (Relation) lfirst(lc);
    DB2FdwState* fdw_state = db2BuildTruncateFdwState(rel, restart_seqs);

    if (fdw_state->two_phase_commit) {
      ereport(ERROR,
              (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
               errmsg("TRUNCATE is not supported for foreign table \"%s\" on a server with two_phase_commit on", RelationGetRelationName(rel)),
               errdetail("DB2 runs TRUNCATE ... IMMEDIATE only as the first statement of a unit of work, so db2_fdw would have to commit the XA transaction branch on its own."),
               errhint("Use DELETE FROM instead, which is part of the transaction.")));
    }
    if (GetCurrentTransactionNestLevel() > 1) {
      ereport(ERROR,
              (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
               errmsg("TRUNCATE of foreign table \"%s\" cannot run inside a subtransaction", RelationGetRelationName(rel)),
               errdetail("DB2 runs TRUNCATE ... IMMEDIATE only as the first statement of a unit of work; committing the unit of work first would discard the DB2 savepoints of the open subtransactions."),
               errhint("Run TRUNCATE outside of savepoints and PL/pgSQL exception blocks, or use DELETE FROM, which is part of the transaction.")));
    }
    if (fdw_state->session == NULL)
      fdw_state->session = db2GetSession(fdw_state->dbserver, fdw_state->user, fdw_state->password, fdw_state->jwt_token, fdw_state->two_phase_commit, GetCurrentTransactionNestLevel());
    if (db2SessionWrote(fdw_state->session)) {
      ereport(ERROR,
              (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
               errmsg("TRUNCATE of foreign table \"%s\" would commit changes of the open transaction", RelationGetRelationName(rel)),
               errdetail("This transaction already modified data in DB2 database \"%s\". DB2 runs TRUNCATE ... IMMEDIATE only as the first statement of a unit of work, so db2_fdw would have to commit those changes first.", fdw_state->dbserver),
               errhint("Commit the transaction before the TRUNCATE, or use DELETE FROM, which is part of the transaction.")));
    }
    states = lappend(states, fdw_state);
  }

  if (states != NIL && IsTransactionBlock()) {
    ereport(WARNING,
            (errcode(ERRCODE_WARNING),
             errmsg("TRUNCATE of a DB2 foreign table takes effect immediately and is not undone by ROLLBACK"),
             errhint("Use DELETE FROM instead if the rows must come back when the transaction rolls back.")));
  }

  foreach(lc, states) {
    DB2FdwState* fdw_state = (DB2FdwState*) lfirst(lc);

    db2ExecuteTruncate(fdw_state->session, fdw_state->query);
    db2CloseStatement (fdw_state->session);
    db2free(fdw_state->session,"fdw_state->session");
    fdw_state->session = NULL;
  }
  db2Exit1();
}

/* db2BuildTruncateFdwState */
static DB2FdwState* db2BuildTruncateFdwState(Relation rel, bool restart_seqs) {
  DB2FdwState*   fdwState;
  StringInfoData sql;
  char*          identity_clause;
  char*          storage_clause  = "DROP STORAGE";       /* or REUSE STORAGE */
  char*          trigger_clause  = "IGNORE DELETE TRIGGERS";
  db2Entry1();

  /** Map Postgres' RESTART/CONTINUE IDENTITY to Db2's TRUNCATE options. */
  if (restart_seqs)
      identity_clause = "RESTART IDENTITY";
  else
      identity_clause = "CONTINUE IDENTITY";

      /* Same logic as CMD_INSERT branch of db2PlanForeignModify: */
  fdwState = db2GetFdwState(RelationGetRelid(rel), NULL, true);
  initStringInfo(&sql);

  /* Build the TRUNCATE TABLE statement.
   *
   * Example:
   *   TRUNCATE TABLE "SCHEMA"."TAB"
   *     DROP STORAGE
   *     IGNORE DELETE TRIGGERS
   *     RESTART IDENTITY
   *     IMMEDIATE
   *
   * You may want to quote identifiers exactly as Db2 expects them.
   */
  appendStringInfo(&sql, "TRUNCATE TABLE %s %s %s %s IMMEDIATE", fdwState->db2Table->name, storage_clause, trigger_clause, identity_clause);
  fdwState->query = sql.data;
  db2Debug2("fdwState->query: '%s'",sql.data);
  db2Exit1(": %x",fdwState);
  return fdwState;
}