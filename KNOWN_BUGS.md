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
