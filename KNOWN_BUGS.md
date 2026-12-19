# Known bugs

Confirmed defects that are not fixed yet. Each entry records how to reproduce
the bug, what goes wrong, where in the code the cause is, and what a fix needs
to cover, so it can be picked up later without investigating it again.

When a bug is fixed, delete its entry in the same change and add a regression
test (`test/sql/tcNNN.sql`) for it.

## Entry template

```
## KB-NNN: <one-line summary>

- Found: <date>, on <PG version> / DB2 <version>, master <commit>
- Status: confirmed | suspected
- Severity: wrong results | error | crash
- Affects: <which queries / code paths>

### Reproduce
### Observed vs. expected
### Cause
### Fix outline
### Test to add
```

---

## KB-001: Computed expressions next to a pushed-down aggregate take the column's type and size

- Found: 2026-12-15, on PG 19.0 / DB2 12.1.3, master `58fd3cd`
- Status: confirmed (text and numeric results); date/time results not yet tested
- Severity: **wrong results without an error** for text; errors for numbers
- Affects: a non-aggregate expression in the select list of a query that
  db2_fdw pushes down as an upper relation (aggregate, GROUP BY), on single
  tables and on pushed-down joins. Not affected:
  - plain scans and joins without an aggregate, where PostgreSQL computes the
    expression itself;
  - aggregates over expressions, such as `SUM(deptnumb * 1000)`, which already
    get their own return type (see Cause);
  - `||` and `concat()`, which are never pushed down.

### Reproduce

Against the DB2 `SAMPLE` database, with the `ORG` and `EMPLOYEE` tables
imported into schema `sample` (`IMPORT FOREIGN SCHEMA "DB2INST1" ... FROM
SERVER sample INTO sample`, as `test/sql/tcstart.sql` does). Relevant column
types: `org.division` VARCHAR(10), `org.deptnumb` SMALLINT,
`employee.salary` DECIMAL(9,2).

```sql
-- text: cut to the column's size, no error
SELECT lpad(division, 25, '*'), count(*) FROM sample.org GROUP BY division ORDER BY 1 LIMIT 2;
SELECT replace(division, 'e', 'eeeee'), count(*) FROM sample.org GROUP BY division ORDER BY 1 LIMIT 2;

-- numbers: rejected by the column type's input function
SELECT deptnumb * 1000, count(*) FROM sample.org GROUP BY deptnumb ORDER BY 1 DESC LIMIT 2;
SELECT salary * 1000, count(*) FROM sample.employee GROUP BY salary ORDER BY 1 DESC LIMIT 2;

-- the same over a pushed-down join
SELECT a.deptnumb * 1000, count(*)
FROM sample.org a JOIN sample.org b ON a.deptnumb = b.deptnumb
GROUP BY a.deptnumb ORDER BY 1 DESC LIMIT 2;
```

`EXPLAIN (VERBOSE, COSTS OFF)` shows the expression in the DB2 query, e.g.
`SELECT lpad("DIVISION", 25, '*'), COUNT(*), "DIVISION" FROM "DB2INST1"."ORG"
GROUP BY "DIVISION" ...`, so DB2 computes it correctly and the damage happens
when db2_fdw fetches and converts the value.

### Observed vs. expected

| Query | Observed | Expected |
|---|---|---|
| `lpad(division, 25, '*')` | `**********` (10 characters) | `****************Corporate` |
| `replace(division, 'e', 'eeeee')` | `Easteeeeer` | `Easteeeeeeeeern` |
| `deptnumb * 1000` | `ERROR: value "84000" is out of range for type smallint` | `84000` |
| `salary * 1000` | `ERROR: numeric field overflow` (precision 9, scale 2) | `52750000.00` |
| `a.deptnumb * 1000` over a join | `ERROR: value "84000" is out of range for type smallint` | `84000` |

Expressions whose result happens to fit the column still work, e.g.
`edlevel * 1000` (SMALLINT, values up to 20000) or `upper(division)` (same
length), which is why the existing suite does not catch this.

### Cause

`source/db2GetForeignPlan.c`, function `getUsedColumns()`:

- For a join or upper relation, `db2GetForeignPlan()` creates one
  `DB2ResultColumn` per entry of the scan target list and calls
  `getUsedColumns()` on it (around the `setComputedResult (resCol, ...)` call).
- `getUsedColumns()` walks the expression. At the first `Var` it calls
  `copyCol2Result()`, which copies that column's whole description into the
  result column: DB2 type, size, bytes, chars, PostgreSQL type (`pgtype`) and
  typmod (`pgtypmod`). Later `Var`s are ignored, because `copyCol2Result()`
  only fills an empty result column.
- For an `Aggref`, the `T_Aggref` case re-tags the result after copying: it
  sets `pgtype` to `aggref->aggtype`, switches widening aggregates
  (`sum`, `avg`, `stddev*`, `var*`) to the DECFLOAT fetch path
  (`colType = -360`, `val_size = 64`), and resets `pgtypmod` to -1. The long
  comment there describes the same problem for aggregates.
- No such step exists for other expressions (`OpExpr`, `FuncExpr`, ...). The
  result column keeps the column's VARCHAR(10) buffer, so DB2's longer string
  is truncated at bind time (`val_size`), and it keeps the column's `pgtype` /
  `pgtypmod`, so `convertTuple()` (`source/db2_fdw_utils.c`) calls `int2in` or
  `numeric_in` with typmod (9,2) on a value that does not fit.
- `setComputedResult()` (added with tc041 for constants) already builds a
  result column from an expression's own type, but it is only used when no
  `Var` was found at all.

### Fix outline

Two options:

1. **Re-tag from the expression type (small change).** In the join/upper
   branch of `db2GetForeignPlan()`, after `getUsedColumns()`, if the target
   entry's expression is neither a plain `Var` nor an `Aggref`, describe the
   result from `exprType()` / `exprTypmod()` instead of the borrowed column,
   like `setComputedResult()` does:
   - numeric types (int2/4/8, float4/8, numeric): use the wide numeric /
     DECFLOAT string path that aggregates use, and set `pgtypmod` from the
     expression (normally -1);
   - text types (text, varchar, bpchar): a VARCHAR buffer of DB2's maximum
     VARCHAR length (32672 bytes + 1), since the result length is unknown at
     plan time. This costs about 32 KB per such column per scan;
   - other types: decide after testing them (see below).
2. **Ask DB2 for the real result description.** After `SQLPrepare()` in
   `source/db2PrepareQuery.c`, call `SQLDescribeCol()` for each result column
   and size the buffer from what DB2 reports. This is exact and also protects
   against other mismatches, but it is a bigger change in code that every
   query goes through.

Option 1 is enough for the cases above. Check before fixing:

- **Date and time expressions** computed in DB2 (e.g. `hiredate + 30` or
  `date_trunc(...)`, if pushed down), whose DB2 text form may not be what the
  borrowed type's conversion expects. Untested.
- Whether the `Aggref` re-tagging and the new expression re-tagging can share
  one helper.
- The `db2GetForeignPlanOld.c` file in `source/` is not compiled (it is not in
  the Makefile) and does not need the fix.

### Test to add

A `tcNNN` with the five queries above plus a reference result computed
locally, e.g. `WITH t AS MATERIALIZED (SELECT * FROM sample.org) SELECT
lpad(division, 25, '*'), count(*) FROM t GROUP BY division ORDER BY 1`, to show
the pushed-down and local results match. Include one `EXPLAIN (VERBOSE, COSTS
OFF)` to prove the expression is computed in DB2.

---

## KB-002: TRUNCATE crashes for foreign tables with column options, and is not transactional

- Found: 2026-12-19, on PG 19.0 / DB2 12.1.3, master `76a573b`
- Status: crash confirmed; the transaction problem confirmed in the code,
  not yet observed (the crash comes first)
- Severity: **crash** (backend SIGSEGV, every session reconnects); after a
  crash fix, silent loss of atomicity
- Affects: `TRUNCATE` on any db2_fdw foreign table that carries the db2_fdw
  column options (`db2type`, ...), i.e. every table created by
  `IMPORT FOREIGN SCHEMA` and every hand-written table with full options.
  The regression suite has no TRUNCATE test.

### Reproduce

Use a scratch DB2 table, never a SAMPLE table, since TRUNCATE ... IMMEDIATE
cannot be undone:

```sh
db2 "connect to SAMPLE user db2app using <password>"
db2 "create table DB2INST1.GUARDTRUNC (ID INT NOT NULL PRIMARY KEY)"
db2 "insert into DB2INST1.GUARDTRUNC values (1),(2)"
db2 commit
```

```sql
IMPORT FOREIGN SCHEMA "DB2INST1" LIMIT TO ("GUARDTRUNC") FROM SERVER sample INTO s0;
TRUNCATE s0.guardtrunc;          -- server closed the connection unexpectedly
```

Afterwards: `db2 "drop table DB2INST1.GUARDTRUNC"`.

### Observed vs. expected

| Statement | Observed | Expected |
|---|---|---|
| `TRUNCATE s0.guardtrunc` (autocommit) | backend crash (SIGSEGV in `db2ExecuteTruncate`) | table emptied |
| `BEGIN; UPDATE s0.org ...; TRUNCATE s0.guardtrunc; ROLLBACK;` | crash | UPDATE and TRUNCATE both undone, or TRUNCATE refused |

### Cause

1. **Crash.** `db2ExecForeignTruncate()` (`source/db2ExecForeignTruncate.c`)
   builds its state with `db2GetFdwState(relid, NULL, true)`.
   `db2GetFdwState()` (`source/db2GetFdwState.c`) opens a DB2 session only
   when it has to describe the table from DB2 (`describeForeignTable()`
   returned NULL, i.e. the columns have no db2_fdw options). With column
   options, `fdw_state->session` stays NULL, and `db2ExecuteTruncate()`
   (`source/db2ExecuteTruncate.c`) dereferences `session->connp`.
2. **Not transactional (once the crash is fixed).** `db2ExecuteTruncate()`
   first calls `SQLEndTran(SQL_COMMIT)` on the connection, because DB2's
   `TRUNCATE ... IMMEDIATE` must be the first statement of a unit of work.
   That commits everything the current PostgreSQL transaction has already
   written through this connection, and the truncation itself cannot be
   rolled back. So `BEGIN; UPDATE t1; TRUNCATE t2; ROLLBACK;` would keep the
   UPDATE and the truncation.
3. **Conflicts with XA.** Inside an XA branch, `SQLEndTran` is not allowed
   (SQL0925N, see `DISTRIBUTED_TRANSACTIONS.md`, "Phase 1 prototype
   results"), so TRUNCATE on a server with `two_phase_commit` on will fail
   once the XA branch wrapper exists.

### Fix outline

- Crash: obtain the session in `db2ExecForeignTruncate()` with
  `db2GetSession(dbserver, user, password, jwt_token, two_phase_commit,
  GetCurrentTransactionNestLevel())`, as `db2BeginForeignModify` does, and
  free it as today.
- Transaction semantics: decide what TRUNCATE on a DB2 foreign table means.
  Options: (a) refuse TRUNCATE when the connection already has an open
  remote transaction that wrote (`wrote` flag on `DB2ConnEntry`), so the
  pre-commit never silently commits earlier work, and document that the
  truncation itself is immediate and not undone by ROLLBACK; (b) send
  `DELETE FROM <table>` instead (transactional, slower, fires delete
  triggers); (c) refuse TRUNCATE inside an explicit transaction block.
  For `two_phase_commit` on, (b) or a refusal is needed (no SQLEndTran in
  a branch).
- The commit guard already counts TRUNCATE as a write
  (`db2ExecuteTruncate()` sets `connp->wrote`).

### Test to add

TRUNCATE is destructive, so it needs a DB2 table that exists only for the
test: add an empty scratch table to the DB2 test setup (the suite cannot
create DB2 tables itself). Then a `tcNNN` that inserts rows through the
foreign table, truncates in autocommit (crash regression), and runs
`BEGIN; UPDATE ...; TRUNCATE ...; ROLLBACK;` to pin down the chosen
semantics.
