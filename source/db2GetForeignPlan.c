#include <postgres.h>
#include <access/htup_details.h>
#include <catalog/pg_namespace.h>
#include <catalog/pg_proc.h>
#include <catalog/pg_type.h>
#include <nodes/bitmapset.h>
#include <nodes/makefuncs.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/optimizer.h>
#include <optimizer/planmain.h>
#include <optimizer/restrictinfo.h>
#include <optimizer/tlist.h>
#include <utils/lsyscache.h>
#include <utils/syscache.h>
#include <access/table.h>
#include <utils/rel.h>
#include "db2_fdw.h"
#include "DB2FdwState.h"

/* This enum describes what's kept in the fdw_private list for a ForeignPath.
 * We store:
 *
 * 1) Boolean flag showing if the remote query has the final sort
 * 2) Boolean flag showing if the remote query has the LIMIT clause
 */
enum FdwPathPrivateIndex {
  FdwPathPrivateHasFinalSort, /* has-final-sort flag (as a Boolean node) */
  FdwPathPrivateHasLimit,     /* has-limit flag (as a Boolean node)      */
};

/** external prototypes */
extern bool   is_foreign_expr         (PlannerInfo* root, RelOptInfo* baserel, Expr* expr);
extern void   deparseSelectStmtForRel (StringInfo buf, PlannerInfo* root, RelOptInfo* rel, List* tlist, List* remote_conds, List* pathkeys, bool has_final_sort, bool has_limit, bool is_subquery, List** retrieved_attrs, List** params_list);
extern List*  build_tlist_to_deparse  (PlannerInfo* root, RelOptInfo* foreignrel);
extern List*  serializePlanData       (DB2FdwState* fdw_state);

/** local prototypes */
       ForeignScan* db2GetForeignPlan       (PlannerInfo* root, RelOptInfo* foreignrel, Oid foreigntableid, ForeignPath* best_path, List* tlist, List* scan_clauses , Plan* outer_plan);
static void         getUsedColumns          (Expr* expr, RelOptInfo* foreignrel, DB2ResultColumn* resCol);
static void         copyCol2Result          (DB2ResultColumn*  resCol, DB2Column* db2Column);
static void         setComputedResult       (DB2ResultColumn*  resCol, Expr* expr);
static void         setExpressionResult     (DB2ResultColumn*  resCol, Expr* expr);

/* postgresGetForeignPlan
 * Create ForeignScan plan node which implements selected best path
 */
ForeignScan* db2GetForeignPlan(PlannerInfo* root, RelOptInfo* foreignrel, Oid foreigntableid, ForeignPath* best_path, List* tlist, List* scan_clauses, Plan* outer_plan) {
  DB2FdwState*   fpinfo            = (DB2FdwState*) foreignrel->fdw_private;
  ForeignScan*   fscan             = NULL;
  List*          fdw_private       = NIL;
  List*          remote_exprs      = NIL;
  List*          local_exprs       = NIL;
  List*          params_list       = NIL;
  List*          fdw_recheck_quals = NIL;
  List*          retrieved_attrs   = NIL;
  List*          ptlist            = NIL;
  int            ptlist_len        = 0; 
  ListCell*      lc                = NULL;
  bool           has_final_sort    = false;
  bool           has_limit         = false;
  bool           use_scan_tlist    = true;
  Index          scan_relid;
  StringInfoData sql;

  db2Entry1();
  /* Get FDW private data created by db2GetForeignUpperPaths(), if any. */
  if (best_path->fdw_private) {
    #if PG_VERSION_NUM < 150000
    has_final_sort  = intVal(list_nth(best_path->fdw_private, FdwPathPrivateHasFinalSort));
    has_limit       = intVal(list_nth(best_path->fdw_private,	FdwPathPrivateHasLimit));
    #else
    has_final_sort  = boolVal(list_nth(best_path->fdw_private, FdwPathPrivateHasFinalSort));
    has_limit       = boolVal(list_nth(best_path->fdw_private, FdwPathPrivateHasLimit));
    #endif
  }

  db2Debug2("length of tlist: %d", list_length(tlist));

  /*
   * fdw_scan_tlist must contain all base Vars required to evaluate local
   * quals and to compute any non-pushed-down target expressions.
   *
   * Using a non-flattened PathTarget tlist here can leave out Vars that are
   * only referenced inside expressions (e.g. salary + bonus + comm), which can
   * lead to setrefs.c errors like "variable not found in subplan target list".
   */
  ptlist     = build_tlist_to_deparse(root, foreignrel);
  ptlist_len = list_length(ptlist);

  if (IS_SIMPLE_REL(foreignrel)) {
//    DB2ResultColumn** cols      = NULL;
    ListCell*         cell      = NULL;
//    int               iResCol   = 0;

    db2Debug3("base relation scan: set scan_relid to %d", foreignrel->relid);
    /* For base relations, set scan_relid as the relid of the relation. */
    scan_relid = foreignrel->relid;

    /*
     * GetForeignPlan's tlist is the actual output target list selected for
     * this path.  It can contain base Vars which no longer occur in
     * foreignrel->reltarget (notably with parameterized LATERAL VALUES
     * paths).  Since a non-empty fdw_scan_tlist makes setrefs.c rewrite the
     * plan target list against that scan list, every such Var must be
     * present there or planning fails with "variable not found in subplan
     * target list".
     */
    {
      List*     plan_vars = pull_var_clause((Node*) tlist, PVC_RECURSE_PLACEHOLDERS);
      List*     base_vars = NIL;
      ListCell* var_cell  = NULL;

      foreach (var_cell, plan_vars) {
        Var* var = lfirst_node(Var, var_cell);

        if (var->varno == scan_relid && var->varlevelsup == 0)
          base_vars = lappend(base_vars, var);
      }

      ptlist = add_to_flat_tlist(ptlist, base_vars);
      ptlist_len = list_length(ptlist);
    }

    /*
     * If we have any locally-evaluated quals, they might reference Vars that are
     * *not* part of the query's output targetlist. Those Vars must still be
     * available in the ForeignScan's tuple slot, otherwise setrefs.c can error
     * out with "variable not found in subplan target list".
     *
     * IMPORTANT:
     * We must include Vars referenced by quals that can be evaluated locally.
     * That includes:
     *  - fpinfo->local_conds (not shippable), and
     *  - fpinfo->remote_conds, because they are stored in fdw_recheck_quals and
     *    can be evaluated locally during EPQ recheck.
     *
     * The remote SELECT list must also include these Vars; deparseSelectSql()
     * is responsible for honoring the fdw_scan_tlist (ptlist) for base rels.
     */
    {
      List*     qual_vars = NIL;
      ListCell* c = NULL;

      foreach (c, fpinfo->local_conds) {
        RestrictInfo* rinfo = lfirst_node(RestrictInfo, c);
        qual_vars = list_concat(qual_vars, pull_var_clause((Node*) rinfo->clause, PVC_RECURSE_PLACEHOLDERS));
      }

      foreach (c, fpinfo->remote_conds) {
        RestrictInfo* rinfo = lfirst_node(RestrictInfo, c);
        qual_vars = list_concat(qual_vars, pull_var_clause((Node*) rinfo->clause, PVC_RECURSE_PLACEHOLDERS));
      }

      if (qual_vars != NIL) {
        ListCell* v = NULL;

        ptlist = add_to_flat_tlist(ptlist, qual_vars);
        ptlist_len = list_length(ptlist);

        foreach (v, qual_vars) {
          Var* var = lfirst_node(Var, v);

          /* Ignore system columns and whole-row refs. */
          if (var->varattno <= 0)
            continue;

          if (tlist_member((Expr*) var, tlist) == NULL) {
            char*       attname = get_attname(foreigntableid, var->varattno, false);
            TargetEntry* tle = makeTargetEntry((Expr*) copyObject(var), list_length(tlist) + 1, attname, true);

            /* makeTargetEntry(..., resjunk=true) already sets resjunk */
            tlist = lappend(tlist, tle);
          }
        }
      }
    }

    /*
     * A whole-row reference (e.g. the "wholerow" junk column PostgreSQL adds to the scan of every UPDATE
     * that is not pushed down) cannot be sent to DB2, which has no ROW() constructor.  If the scan list
     * consists of plain columns of this relation only, select every column of the table instead and
     * omit the fdw_scan_tlist: the scan tuple then has the table's own layout and PostgreSQL builds
     * the whole-row value from it locally, like postgres_fdw does for base relations.
     */
    {
      bool      has_wholerow = false;
      bool      only_vars    = true;
      ListCell* c            = NULL;

      foreach (c, ptlist) {
        Expr* e = (Expr*) lfirst(c);

        if (IsA(e, TargetEntry))
          e = ((TargetEntry*) e)->expr;
        if (IsA(e, Var) && ((Var*) e)->varno == scan_relid && ((Var*) e)->varlevelsup == 0) {
          if (((Var*) e)->varattno == 0)
            has_wholerow = true;
        } else {
          only_vars = false;
        }
      }
      if (has_wholerow && only_vars) {
        Relation  rel     = table_open(foreigntableid, NoLock);
        TupleDesc tupdesc = RelationGetDescr(rel);
        List*     vars    = NIL;
        int       attnum;

        db2Debug3("whole-row reference: select all columns and use the relation's tuple layout");
        for (attnum = 1; attnum <= tupdesc->natts; attnum++) {
          Form_pg_attribute att    = TupleDescAttr(tupdesc, attnum - 1);
          bool              in_db2 = false;
          int               k;

          if (att->attisdropped)
            continue;
          /* columns without a DB2 counterpart stay NULL in the scan tuple */
          for (k = 0; k < fpinfo->db2Table->ncols && !in_db2; k++)
            in_db2 = (fpinfo->db2Table->cols[k]->pgattnum == attnum);
          if (in_db2)
            vars = lappend(vars, makeVar(scan_relid, attnum, att->atttypid, att->atttypmod, att->attcollation, 0));
        }
        table_close(rel, NoLock);
        ptlist         = add_to_flat_tlist(NIL, vars);
        ptlist_len     = list_length(ptlist);
        use_scan_tlist = false;
      }
    }

    if (ptlist_len > 0) {
      DB2ResultColumn* resCol = NULL;
      DB2ResultColumn* tail   = NULL;
      int              resnum = 0;

      /*
       * Build fpinfo->resultList in the same order as ptlist (which is also the
       * order used to deparse the remote SELECT-list). Do NOT sort by pgattnum:
       * that can reorder resjunk columns and desynchronize resnum vs DB2 cursor
       * column positions, leading to mis-fetched values (e.g. WORKDEPT receiving
       * SALARY bytes).
       */
      fpinfo->resultList = NULL;
      db2Debug3("size of tlist: %d", ptlist_len);
      {
        Bitmapset* seen_var_pgattnums = NULL;

        foreach (cell, ptlist) {
          bool             dup        = false;
          Expr*            entry_expr = (Expr*) lfirst(cell);
          bool             is_plain_var;

          if (IsA(entry_expr, TargetEntry))
            entry_expr = ((TargetEntry*) entry_expr)->expr;
          is_plain_var = IsA(entry_expr, Var);

          resCol = (DB2ResultColumn*) db2alloc(sizeof(DB2ResultColumn), "resCol");
          getUsedColumns((Expr*) lfirst(cell), foreignrel, resCol);

          if (resCol->colName == NULL || resCol->pgattnum > fpinfo->db2Table->npgcols) {
            db2free(resCol, "resCol");
            continue;
          }

          /* De-duplicate plain Var references (including whole-row refs) by pgattnum: two
           * Var references to the same column really are the same remote result. An entry
           * wrapping the Var in an expression (e.g. translate()) is a distinct SELECT-list
           * item computed by DB2 that merely borrows the Var's column layout for fetching, so
           * it must get its own resultList entry -- and must never be used to shadow a later
           * plain Var reference to that same column -- otherwise fpinfo->resultList would have
           * fewer entries than the remote query's SELECT list and every subsequent column
           * would be fetched into the wrong position. Hence seen_var_pgattnums only ever
           * records (and is only ever checked for) plain Var entries.
           */
          if (is_plain_var) {
            if (bms_is_member(resCol->pgattnum, seen_var_pgattnums))
              dup = true;
            else
              seen_var_pgattnums = bms_add_member(seen_var_pgattnums, resCol->pgattnum);
          }
          if (dup) {
            db2free(resCol, "resCol");
            continue;
          }

          resCol->resnum = ++resnum;
          resCol->next = NULL;
          if (fpinfo->resultList == NULL) {
            fpinfo->resultList = resCol;
            tail = resCol;
          } else {
            tail->next = resCol;
            tail = resCol;
          }
        }
      }

      /* examine each condition for Var nodes */
      db2Debug3("size of conditions: %d", list_length(foreignrel->baserestrictinfo));
      foreach (cell, foreignrel->baserestrictinfo) {
        db2Debug3("examine condition");
        getUsedColumns((Expr*) lfirst(cell), foreignrel, NULL);
      }
    }
    /* In a base-relation scan, we must apply the given scan_clauses.
     *
     * Separate the scan_clauses into those that can be executed remotely and those that can't.
     * baserestrictinfo clauses that were previously determined to be safe or unsafe by classifyConditions
     * are found in fpinfo->remote_conds and fpinfo->local_conds.
     * Anything else in the scan_clauses list will be a join clause, which we have to check for remote-safety.
     *
     * Note: the join clauses we see here should be the exact same ones previously examined by postgresGetForeignPaths.
     * Possibly it'd be worth passing forward the classification work done then, rather than repeating it here.
     *
     * This code must match "extract_actual_clauses(scan_clauses, false)" except for the additional decision about remote versus local execution.
     */
    foreach(lc, scan_clauses) {
      RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);

      /* Ignore any pseudoconstants, they're dealt with elsewhere */
      if (rinfo->pseudoconstant)
        continue;
      if (list_member_ptr(fpinfo->remote_conds, rinfo))
        remote_exprs = lappend(remote_exprs, rinfo->clause);
      else if (list_member_ptr(fpinfo->local_conds, rinfo))
        local_exprs = lappend(local_exprs, rinfo->clause);
      else if (is_foreign_expr(root, foreignrel, rinfo->clause))
        remote_exprs = lappend(remote_exprs, rinfo->clause);
      else
        local_exprs = lappend(local_exprs, rinfo->clause);
    }

    /* For a base-relation scan, we have to support EPQ recheck, which should recheck all the remote quals. */
    fdw_recheck_quals = remote_exprs;
  } else {
    db2Debug3("join relation scan: set scan_relid to 0");
    /* Join relation or upper relation - set scan_relid to 0. */
    scan_relid = 0;

    /* For a join rel, baserestrictinfo is NIL and we are not considering parameterization right now, 
     * so there should be no scan_clauses for a joinrel or an upper rel either.
     */
    Assert(!scan_clauses);

    /* Instead we get the conditions to apply from the fdw_private structure. */
    remote_exprs  = extract_actual_clauses(fpinfo->remote_conds, false);
    local_exprs   = extract_actual_clauses(fpinfo->local_conds, false);

    /* We leave fdw_recheck_quals empty in this case, since we never need to apply EPQ recheck clauses.  In the case of a joinrel, EPQ
     * recheck is handled elsewhere --- see postgresGetForeignJoinPaths().
     * If we're planning an upperrel (ie, remote grouping or aggregation) then there's no EPQ to do because SELECT FOR UPDATE wouldn't be
     * allowed, and indeed we *can't* put the remote clauses into fdw_recheck_quals because the unaggregated Vars won't be available
     * locally.
     * 
     * Build the list of columns to be fetched from the foreign server.
     */
    if (ptlist_len > 0) {
      ListCell*   cell    = NULL;
      int         resnum  = 1;

      /* examine each condition for Tlist nodes; they come in the correct sequence as in the query and do not need to be sorted */
      db2Debug3("size of tlist: %d", ptlist_len);
      foreach (cell, ptlist) {
        DB2ResultColumn* resCol = (DB2ResultColumn*)db2alloc(sizeof(DB2ResultColumn),"DB2ResultColumn* resCol");
        db2Debug3("examine tlist");
        resCol->next       = fpinfo->resultList;
        fpinfo->resultList = resCol;
        resCol->resnum     = resnum;
        getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        /* an entry without any column, like a constant, has no column layout to borrow */
        if (resCol->colName == NULL)
          setComputedResult (resCol, (Expr*) lfirst (cell));
        else
          setExpressionResult (resCol, (Expr*) lfirst (cell));
        db2Debug3("result column %d: %s", resCol->resnum, resCol->colName);
        resnum++;
      }

      /*
       * The loop above prepends each entry, so fpinfo->resultList is built in
       * reverse order.  For joinrels/upperrels we rely on the SELECT-list order
       * to match result bindings (resnum / DB2 column positions).
       */
      {
        DB2ResultColumn* prev = NULL;
        DB2ResultColumn* cur  = fpinfo->resultList;

        while (cur) {
          DB2ResultColumn* next = cur->next;
          cur->next = prev;
          prev = cur;
          cur = next;
        }

        fpinfo->resultList = prev;
      }
    }

    /* Ensure that the outer plan produces a tuple whose descriptor matches our scan tuple slot.  Also, remove the local conditions
     * from outer plan's quals, lest they be evaluated twice, once by the local plan and once by the scan.
     */
    if (outer_plan) {
      db2Debug3("adjusting outer plan's targetlist and quals to match scan's needs");
      /* Right now, we only consider grouping and aggregation beyond joins. 
       * Queries involving aggregates or grouping do not require EPQ mechanism, hence should not have an outer plan here.
       */
      Assert(!IS_UPPER_REL(foreignrel));
      /* First, update the plan's qual list if possible.
       * In some cases the quals might be enforced below the topmost plan level, in which case we'll fail to remove them; it's not worth working
       * harder than this.
       */
      foreach(lc, local_exprs) {
        Node* qual  = lfirst(lc);

        outer_plan->qual = list_delete(outer_plan->qual, qual);
        /* For an inner join the local conditions of foreign scan plan can be part of the joinquals as well.
         * (They might also be in the mergequals or hashquals, but we can't touch those without breaking the plan.)
         */
        if (IsA(outer_plan, NestLoop) || IsA(outer_plan, MergeJoin) || IsA(outer_plan, HashJoin)) {
          Join* join_plan = (Join*) outer_plan;

          if (join_plan->jointype == JOIN_INNER)
            join_plan->joinqual = list_delete(join_plan->joinqual, qual);
        }
      }
      /* Now fix the subplan's tlist --- this might result in inserting a Result node atop the plan tree. */
      outer_plan = change_plan_targetlist(outer_plan, tlist, best_path->path.parallel_safe);
    }
  }

  /* Build the query string to be sent for execution, and identify expressions to be sent as parameters. */
  initStringInfo(&sql);
  deparseSelectStmtForRel(&sql, root, foreignrel, ptlist, remote_exprs, best_path->path.pathkeys, has_final_sort, has_limit, false, &retrieved_attrs, &params_list);
  db2Debug2("deparsed foreign query: %s", sql.data);
  /* Remember remote_exprs for possible use by postgresPlanDirectModify */
  fpinfo->final_remote_exprs = remote_exprs;

  /* Build the fdw_private list that will be available to the executor.
   * Items in the list must match order in enum FdwScanPrivateIndex.
   */
  fpinfo->query             = sql.data;
  fpinfo->retrieved_attr    = retrieved_attrs;
  fdw_private               = serializePlanData(fpinfo);
  
  /* Create the ForeignScan node for the given relation.
   *
   * Note that the remote parameter expressions are stored in the fdw_exprs
   * field of the finished plan node; we can't keep them in private state
   * because then they wouldn't be subject to later planner processing.
   */
  fscan = make_foreignscan(tlist, local_exprs, scan_relid, params_list, fdw_private, use_scan_tlist ? ptlist : NIL, fdw_recheck_quals, outer_plan);
  db2Exit1(": %x",fscan);
  return fscan;
}

/* getUsedColumns
 * Set "used=true" in db2Table for all columns used in the expression.
 */
static void getUsedColumns (Expr* expr, RelOptInfo* foreignrel, DB2ResultColumn* resCol) {
  ListCell* cell  = NULL;

  db2Entry3();
  if (expr != NULL) {
    db2Debug4("examine node of type: %d", expr->type);
    switch (expr->type) {
      case T_RestrictInfo:
        getUsedColumns (((RestrictInfo*) expr)->clause, foreignrel, resCol);
      break;
      case T_TargetEntry:
        getUsedColumns (((TargetEntry*) expr)->expr, foreignrel, resCol);
      break;
      case T_Const:
      case T_Param:
      case T_CaseTestExpr:
      case T_CoerceToDomainValue:
      case T_CurrentOfExpr:
      case T_NextValueExpr:
      break;
      case T_Var: {
        DB2FdwState*  fpinfo  = (DB2FdwState*) foreignrel->fdw_private;
        Var*          var     = NULL;
        int           index   = 0;
        int           relid   = 0;

        var = (Var*) expr;
        db2Debug4("var->varattno: %d", var->varattno); 

        /*
         * For joinrels, Vars can refer to join inputs via OUTER_VAR/INNER_VAR.
         * Attribute numbers can overlap between the two inputs, so matching only
         * on varattno can bind the wrong column (and later mis-convert values).
         *
         * Resolve OUTER_VAR/INNER_VAR to the underlying child's relid so we can
         * match on (pgrelid, pgattnum).
         */
        relid = var->varno;
        if (!IS_SIMPLE_REL(foreignrel) && fpinfo) {
          if (relid == OUTER_VAR && fpinfo->outerrel)
            relid = fpinfo->outerrel->relid;
          else if (relid == INNER_VAR && fpinfo->innerrel)
            relid = fpinfo->innerrel->relid;
        }

        /* ignore system columns */
        if (var->varattno < 0)
          break;
        /* if this is a wholerow reference, we need all columns */
        if (var->varattno == 0) {
          DB2ResultColumn* tmpCol = NULL;
          db2Debug4("found whole-row reference, need to add all columns");
          db2Debug4("fpinfo->resultList: %x", fpinfo->resultList);
          // add all columns but the last one here
          for (index = 0; index < (fpinfo->db2Table->ncols - 1); index++) {
            if (fpinfo->db2Table->cols[index]->pgname) {
              tmpCol = (DB2ResultColumn*)db2alloc(sizeof(DB2ResultColumn),"tmpCol");
              tmpCol->resnum     = index+1;
              copyCol2Result(tmpCol,fpinfo->db2Table->cols[index]);
              db2Debug4("db2Table[%d]->colName %s added to result list", index, fpinfo->db2Table->cols[index]->colName);
              tmpCol->next       = fpinfo->resultList;
              db2Debug4("tmpCol-next: %x", tmpCol->next);
              fpinfo->resultList = tmpCol;
              db2Debug4("fpinfo->resultList: %x", fpinfo->resultList);
            }
          }
          // now add the last colum using the resCol passed in, so that the column name in the result list is correct for whole row reference
          copyCol2Result(resCol,fpinfo->db2Table->cols[index]);
          resCol->resnum     = index+1;
          db2Debug4("db2Table[%d]->colName %s added to result list", index, fpinfo->db2Table->cols[index]->colName);
          break;
        } else {
          /* get db2Table column index corresponding to this column (-1 if none) */
          index = fpinfo->db2Table->ncols - 1;
          while (index >= 0 && (fpinfo->db2Table->cols[index]->pgattnum != var->varattno ||
                                (relid != 0 && fpinfo->db2Table->cols[index]->pgrelid != relid))) {
            --index;
          }
          if (index == -1) {
            ereport (WARNING, (errcode (ERRCODE_WARNING),errmsg ("column number %d of foreign table \"%s\" does not exist in foreign DB2 table, will be replaced by NULL", var->varattno, fpinfo->db2Table->pgname)));
          } else {
            copyCol2Result(resCol,fpinfo->db2Table->cols[index]);
          }
        }
      }
      break;
      case T_Aggref: {
        Aggref* aggref = (Aggref*) expr;
        /* Resolve aggregate function name (OID -> pg_proc.proname). */
        HeapTuple tuple   = SearchSysCache1(PROCOID, ObjectIdGetDatum(aggref->aggfnoid));
        char*     aggname = NULL;
        char*     nspname = NULL;
        if (HeapTupleIsValid(tuple)) {
          Form_pg_proc procform = (Form_pg_proc) GETSTRUCT(tuple);
          aggname = pstrdup(NameStr(procform->proname));
          /* Optional: capture schema for debugging/qualification decisions. */
          if (OidIsValid(procform->pronamespace)) {
            HeapTuple ntup = SearchSysCache1(NAMESPACEOID, ObjectIdGetDatum(procform->pronamespace));
            if (HeapTupleIsValid(ntup)) {
              Form_pg_namespace nspform = (Form_pg_namespace) GETSTRUCT(ntup);
              nspname = pstrdup(NameStr(nspform->nspname));
              ReleaseSysCache(ntup);
            }
          }
          ReleaseSysCache(tuple);
        }
        db2Debug4("aggref->aggfnoid=%u name=%s%s%s", aggref->aggfnoid, nspname ? nspname : "", nspname ? "." : "", aggname ? aggname : "<unknown>");
        if (aggname && strcmp(aggname, "count") == 0) {
          DB2FdwState*  fpinfo  = (DB2FdwState*) foreignrel->fdw_private;
          /* if it's a COUNT(*) then we need an additional result */
          DB2Column* col = db2alloc(sizeof(DB2Column),"DB2Column* col");
          db2Debug4("found COUNT aggregate");
          col->colName        = "count";
          col->colType        = -5; // SQL_BIGINT type in DB2, which can hold the result of COUNT(*)
          col->colSize        = 8;
          col->colScale       = 0;
          col->colNulls       = 1;
          col->colChars       = 23; // max number of characters needed to represent a 8-byte integer, including sign
          col->colBytes       = 8;
          col->colPrimKeyPart = 0;
          col->colCodepage    = 0; 
          col->pgname         = "count";
          col->pgattnum       = 0;
          col->pgtype         = INT8OID;
          col->pgtypmod       = -1;
          col->used           = 1;
          col->pkey           = 0;
          col->val_size       = 24;
          /* use same noencerr as first column; a join whose output needs no column (COUNT(*) over a join) has none */
          col->noencerr       = (fpinfo->db2Table->ncols > 0) ? fpinfo->db2Table->cols[0]->noencerr : NO_ENC_ERR_NULL;
          copyCol2Result(resCol,col);
        } else {
          db2Debug4("count aggref->args: %d",list_length(aggref->args));
          foreach (cell, aggref->aggdirectargs) {
            getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
          }
          foreach (cell, aggref->args) {
            getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
          }
          foreach (cell, aggref->aggorder) {
            getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
          }
          foreach (cell, aggref->aggdistinct) {
            getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
          }
          /* The above borrows its column definition (DB2 type, size, ...) from whichever Var
           * was found first in the aggregate's arguments/ORDER BY/DISTINCT list, via
           * copyCol2Result(). That's correct as long as the aggregate's own PostgreSQL return
           * type AND wire-level precision/scale match that Var's (true for MIN/MAX, and for
           * PERCENTILE_DISC, which always returns the type of its sort key -- these hand back
           * one of the actual input values, unaltered). It's wrong whenever the aggregate
           * promotes/changes the type -- e.g. AVG()/SUM() turning an integer column into
           * numeric, or PERCENTILE_CONT() always returning double precision regardless of its
           * sort key's type -- but it's *also* wrong for AVG()/SUM()/STDDEV()/VARIANCE() over a
           * numeric/decimal column: the PG return type OID is still "numeric", so a check that
           * only compares OIDs sees no mismatch, yet DB2 computes and returns these with wider
           * precision/scale than the borrowed source column (e.g. summing many numeric(9,2)
           * rows, or the fractional digits AVG() introduces). In every one of these mismatched
           * cases, DB2 sends back a DECFLOAT-formatted value that doesn't fit the borrowed
           * column's fixed layout, which can crash the fetch, corrupt the result (observed:
           * AVG() over a bigint column segfaulting the backend, and separately, misreading a
           * wide AVG()/SUM() as if it were the narrow source column's DECIMAL(9,2) layout
           * produced a wildly wrong value instead of an error).
           *
           * Re-tag the result column with the aggregate's real return type and route it through
           * the same safe, generously-sized SQLGetData(SQL_C_CHAR) fetch path already used for
           * genuine DECIMAL/NUMERIC/DECFLOAT columns (see db2PrepareQuery.c / convertTuple() in
           * db2_fdw_utils.c, which also normalizes a locale decimal comma to a period for these
           * types) instead of trusting the borrowed layout.
           */
          {
            bool widensPrecision = aggname && (strcmp(aggname, "sum") == 0 || strcmp(aggname, "avg") == 0 ||
                                                strncmp(aggname, "stddev", 6) == 0 || strncmp(aggname, "var", 3) == 0);

            if (resCol->colName != NULL && (resCol->pgtype != aggref->aggtype || widensPrecision)) {
              resCol->colType  = -360; // SQL_DECFLOAT
              resCol->colSize  = 34;   // DB2's maximum DECFLOAT precision
              resCol->colScale = 0;
              resCol->colChars = 42;   // precision + sign + '.' + exponent, with headroom
              resCol->colBytes = 16;
              resCol->pgtype   = aggref->aggtype;
              resCol->val_size = 64;
            }
          }

          /* Independently of the retagging above, never carry the borrowed Var's typmod forward
           * onto the aggregate's result. PostgreSQL itself never associates a typmod with an
           * Aggref (see exprTypmod()'s T_Aggref case in nodeFuncs.c, which unconditionally
           * returns -1): SUM()/AVG() over a numeric(9,2) column return unconstrained numeric,
           * not numeric(9,2). Left in place, the borrowed numeric(9,2) typmod gets enforced by
           * numeric_in() in convertTuple() (db2_fdw_utils.c) against the aggregated value, which
           * is free to exceed the single column's precision -- observed as "field overflow" once
           * SUM(salary+comm+bonus) across many rows passed 10^7, the limit of a lone employee's
           * numeric(9,2) salary column.
           */
          if (resCol->colName != NULL) {
            resCol->pgtypmod = -1;
          }
        }
      }
      break;
      case T_WindowFunc:
        foreach (cell, ((WindowFunc*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_SubscriptingRef: {
        SubscriptingRef* ref = (SubscriptingRef*) expr;
        foreach(cell, ref->refupperindexpr) {
          getUsedColumns((Expr*)lfirst(cell), foreignrel, resCol);
        }
        foreach(cell, ref->reflowerindexpr) {
          getUsedColumns((Expr*)lfirst(cell), foreignrel, resCol);
        }
        getUsedColumns(ref->refexpr, foreignrel, resCol);
        getUsedColumns(ref->refassgnexpr, foreignrel, resCol);
      }
      break;
      case T_FuncExpr:
        foreach (cell, ((FuncExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_OpExpr:
        foreach (cell, ((OpExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_DistinctExpr:
        foreach (cell, ((DistinctExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_NullIfExpr:
        foreach (cell, ((NullIfExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_ScalarArrayOpExpr:
        foreach (cell, ((ScalarArrayOpExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_BoolExpr:
        foreach (cell, ((BoolExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_SubPlan:
        foreach (cell, ((SubPlan*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_AlternativeSubPlan:
        /* examine only first alternative */
        getUsedColumns ((Expr*) linitial (((AlternativeSubPlan*) expr)->subplans), foreignrel, resCol);
      break;
      case T_NamedArgExpr:
        getUsedColumns (((NamedArgExpr*) expr)->arg, foreignrel, resCol);
      break;
      case T_FieldSelect:
        getUsedColumns (((FieldSelect*) expr)->arg, foreignrel, resCol);
      break;
      case T_RelabelType:
        getUsedColumns (((RelabelType*) expr)->arg, foreignrel, resCol);
      break;
      case T_CoerceViaIO:
        getUsedColumns (((CoerceViaIO*) expr)->arg, foreignrel, resCol);
      break;
      case T_ArrayCoerceExpr:
        getUsedColumns (((ArrayCoerceExpr*) expr)->arg, foreignrel, resCol);
      break;
      case T_ConvertRowtypeExpr:
        getUsedColumns (((ConvertRowtypeExpr*) expr)->arg, foreignrel, resCol);
      break;
      case T_CollateExpr:
        getUsedColumns (((CollateExpr*) expr)->arg, foreignrel, resCol);
      break;
      case T_CaseExpr:
        foreach (cell, ((CaseExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
        getUsedColumns (((CaseExpr*) expr)->arg, foreignrel, resCol);
        getUsedColumns (((CaseExpr*) expr)->defresult, foreignrel, resCol);
      break;
      case T_CaseWhen:
        getUsedColumns (((CaseWhen*) expr)->expr, foreignrel, resCol);
        getUsedColumns (((CaseWhen*) expr)->result, foreignrel, resCol);
      break;
      case T_ArrayExpr:
        foreach (cell, ((ArrayExpr*) expr)->elements) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_RowExpr:
        foreach (cell, ((RowExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_RowCompareExpr:
        foreach (cell, ((RowCompareExpr*) expr)->largs) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
        foreach (cell, ((RowCompareExpr*) expr)->rargs) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_CoalesceExpr:
        foreach (cell, ((CoalesceExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_MinMaxExpr:
        foreach (cell, ((MinMaxExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_XmlExpr:
        foreach (cell, ((XmlExpr*) expr)->named_args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
        foreach (cell, ((XmlExpr*) expr)->args) {
          getUsedColumns ((Expr*) lfirst (cell), foreignrel, resCol);
        }
      break;
      case T_NullTest:
        getUsedColumns (((NullTest*) expr)->arg, foreignrel, resCol);
      break;
      case T_BooleanTest:
        getUsedColumns (((BooleanTest*) expr)->arg, foreignrel, resCol);
      break;
      case T_CoerceToDomain:
        getUsedColumns (((CoerceToDomain*) expr)->arg, foreignrel, resCol);
      break;
      case T_PlaceHolderVar:
        getUsedColumns (((PlaceHolderVar*) expr)->phexpr, foreignrel, resCol);
      break;
      case T_SortGroupClause:
        //nop
      break;
      case T_SQLValueFunction:
        //nop
      break;                                /* contains no column references */
      default:
        /* We must be able to handle all node types that can appear because we cannot omit a column from the remote query that will be needed.
         * Throw an error if we encounter an unexpected node type.
         */
        ereport (ERROR, (errcode (ERRCODE_FDW_UNABLE_TO_CREATE_REPLY), errmsg ("Internal db2_fdw error: encountered unknown node type %d.", expr->type)));
       break;
    }
  }
  db2Exit3();
}

/* setComputedResult
 * Describe a result column whose expression references no column, such as a constant in the select list
 * of a pushed-down aggregate ("SELECT 1, COUNT(*) ..."). Without a column there is no DB2 layout to borrow,
 * and an undescribed result column is bound without a buffer, so fetching fails with SQLSTATE 22003.
 * Like every other result it is fetched as a string and converted with the PostgreSQL type's input function.
 */
static void setComputedResult (DB2ResultColumn* resCol, Expr* expr) {
  Oid    pgtype;
  size_t len = 256;

  db2Entry4();
  if (IsA(expr, TargetEntry))
    expr = ((TargetEntry*) expr)->expr;
  pgtype = exprType((Node*) expr);
  /* a string constant can be longer than the default buffer; DB2 returns it unchanged */
  if (IsA(expr, Const) && !((Const*) expr)->constisnull && ((Const*) expr)->constlen == -1) {
    size_t textlen = VARSIZE_ANY_EXHDR(DatumGetPointer(((Const*) expr)->constvalue));
    if (textlen + 1 > len)
      len = textlen + 1;
  }
  resCol->colName     = db2strdup("constant", "resCol->colName");
  resCol->pgname      = db2strdup("constant", "resCol->pgname");
  resCol->pgtype      = pgtype;
  resCol->pgtypmod    = exprTypmod((Node*) expr);
  resCol->pgattnum    = 0;
  resCol->colNulls    = 1;
  resCol->colScale    = 0;
  resCol->noencerr    = NO_ENC_ERR_NULL;
  switch (pgtype) {
    case INT2OID:
    case INT4OID:
    case INT8OID:
    case FLOAT4OID:
    case FLOAT8OID:
    case NUMERICOID:
      /* SQL_DOUBLE: the numeric string path, which also turns a decimal comma into a point */
      resCol->colType     = 8;
      resCol->colCodepage = 0;
      len                 = 64;
      break;
    default:
      /* SQL_VARCHAR */
      resCol->colType     = 12;
      resCol->colCodepage = 1208;
      break;
  }
  resCol->colSize  = len - 1;
  resCol->colChars = len - 1;
  resCol->colBytes = len - 1;
  resCol->val_size = len;
  db2Exit4();
}

/* setExpressionResult
 * getUsedColumns() describes a result column by the first column it finds in
 * the expression. That fits a plain column, and aggregates re-tag themselves
 * in getUsedColumns(). Any other expression computed in DB2, like
 * lpad(division, 25, '*') or deptnumb * 1000, can have a longer value or a
 * wider type than that column, so describe it by its own result type:
 * - numbers: the DECFLOAT string path aggregates use, which fits any DB2 number;
 * - strings: a VARCHAR buffer of DB2's maximum VARCHAR length, since the
 *   length of the result is unknown here;
 * - other types: keep the column's layout if the type is the same (e.g. a
 *   DATE plus days), otherwise fetch the value as a string.
 */
static void setExpressionResult (DB2ResultColumn* resCol, Expr* expr) {
  Oid  pgtype;

  db2Entry4();
  if (IsA(expr, TargetEntry))
    expr = ((TargetEntry*) expr)->expr;
  /* a column, also one only relabeled to another binary-compatible type, keeps its own layout */
  while (IsA(expr, RelabelType))
    expr = ((RelabelType*) expr)->arg;
  if (!IsA(expr, Var) && !IsA(expr, Aggref)) {
    pgtype = exprType((Node*) expr);
    db2Debug4("result column %d is an expression of type %u, column type was %u", resCol->resnum, pgtype, resCol->pgtype);
    switch (pgtype) {
      case INT2OID:
      case INT4OID:
      case INT8OID:
      case FLOAT4OID:
      case FLOAT8OID:
      case NUMERICOID:
        resCol->colType     = -360; // SQL_DECFLOAT
        resCol->colSize     = 34;   // DB2's maximum DECFLOAT precision
        resCol->colScale    = 0;
        resCol->colChars    = 42;
        resCol->colBytes    = 16;
        resCol->colCodepage = 0;
        resCol->val_size    = 64;
        break;
      case TEXTOID:
      case VARCHAROID:
      case BPCHAROID:
      case NAMEOID:
        resCol->colType     = 12;    // SQL_VARCHAR
        resCol->colSize     = 32672; // DB2's maximum VARCHAR length in bytes
        resCol->colScale    = 0;
        resCol->colChars    = 32672;
        resCol->colBytes    = 32672;
        if (resCol->colCodepage == 0)
          resCol->colCodepage = 1208;
        resCol->val_size    = 32672 + 1;
        break;
      default:
        if (pgtype != resCol->pgtype) {
          resCol->colType     = 12;  // SQL_VARCHAR
          resCol->colSize     = 255;
          resCol->colScale    = 0;
          resCol->colChars    = 255;
          resCol->colBytes    = 255;
          resCol->colCodepage = 1208;
          resCol->val_size    = 256;
        }
        break;
    }
    resCol->pgtype   = pgtype;
    resCol->pgtypmod = exprTypmod((Node*) expr);
  }
  db2Exit4();
}

/* copyCol2Result
 * Copy the column information from the db2Table column to the result column.
 */
static void copyCol2Result(DB2ResultColumn* resCol, DB2Column* column) {
  db2Entry4();
  if (resCol && resCol->colName == NULL) {
    resCol->colName        = db2strdup(column->colName,"resCol->colName");
    resCol->colType        = column->colType;
    resCol->colSize        = column->colSize;
    resCol->colScale       = column->colScale;
    resCol->colNulls       = column->colNulls;
    resCol->colChars       = column->colChars;
    resCol->colBytes       = column->colBytes;
    resCol->colPrimKeyPart = column->colPrimKeyPart;
    resCol->colCodepage    = column->colCodepage;
    resCol->pgbaserelid    = column->pgrelid;
    resCol->pgname         = db2strdup(column->pgname,"resCol->pgname");
    resCol->pgattnum       = column->pgattnum;
    resCol->pgtype         = column->pgtype;
    resCol->pgtypmod       = column->pgtypmod;
    resCol->pkey           = column->pkey;
    resCol->val_size       = column->val_size;
    resCol->noencerr       = column->noencerr;
  }
  db2Exit4();
}
