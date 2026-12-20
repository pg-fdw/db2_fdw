# Distributed Transactions (Two-Phase Commit) — Design Plan

Status: **Phases 0–4 done and released** (ABI 1.3, `two_phase_commit` option, commit
guard, XA branch wrapper, two-phase commit across databases with a durable
prepare log, in-doubt resolver, `PREPARE TRANSACTION`; see "Rollout
phases"). `db2_fdw_xa` is released with db2_fdw 19.0.0 and carries
db2_fdw's version from then on (see "Repository layout"). This document plans the work needed for
db2_fdw to keep multiple DB2 connections consistent when one PostgreSQL
transaction spans several `db2_fdw` foreign servers (or several user mappings
against the same server).

Verified against: **PostgreSQL 19.0** (`/usr/pgsql-19`, the default dev
environment) and **IBM DB2 client v12.1.3.0** (Fix Pack 0, level
`SQL12013`, installed at `/opt/ibm/db2/V12.1`). Every "verified" /
"confirmed" claim below refers to this stack; earlier drafts were checked
against PG18 and the DB2 11.5 client.

The XA/2PC machinery described here is designed to ship as a **separate,
optional companion extension** (`db2_fdw_xa`), not as code baked into
db2_fdw itself — see "Packaging: optional companion extension" below for why
and how. Everywhere this document says "the coordinator does X," read that as
"`db2_fdw_xa`, if installed, does X"; db2_fdw's own source only gains one
small, unconditional lookup that no-ops when `db2_fdw_xa` isn't present.

## Problem

A single backend can have several cached `DB2ConnEntry` connections at once
(`include/DB2ConnEntry.h`, `include/DB2EnvEntry.h` — one `SQLHENV` per backend,
N connections keyed by server/user hung off `rootenvEntry->connlist`). Today
each connection commits **independently**:

- `source/db2Callbacks.c:44-49` — `transactionCallback()` fires once *per
  connection* (the callback is registered with `arg = connp` in
  `db2RegisterCallback()`), and on `XACT_EVENT_PRE_COMMIT` immediately calls
  `db2EndTransaction(arg, 1, 0)`.
- `source/db2EndTransaction.c:50-56` — that call does a bare
  `SQLEndTran(SQL_HANDLE_DBC, connp->hdbc, SQL_COMMIT)`.

If a transaction writes through two DB2 connections and the first `SQLEndTran`
succeeds while the second fails (network blip, DB2 instance down, lock
timeout), the transaction is left half-committed across the two DB2 databases
with no way to reconcile — and PostgreSQL's own local commit still proceeds,
so there's no way to even roll the whole thing back after the fact. This is
the classic N-database atomicity problem 2PC exists to solve.

Separately, `source/db2Callbacks.c:50-52` currently makes `PREPARE
TRANSACTION` an outright error whenever DB2 tables were touched — there is no
attempt at real two-phase behavior anywhere in the extension today.

## Why `SQLEndTran` alone can't provide this

`SQLEndTran(SQL_COMMIT)` is one-phase: it commits or fails atomically, with no
"prepare now, decide commit-or-rollback later, possibly from a different
process" step. Getting that separation from DB2 requires the X/Open **XA**
protocol, which DB2 exposes via an XA switch struct (`xa_switch_t`) — the
same interface CICS/Tuxedo/WebSphere JTA use to enlist DB2 in distributed
transactions.

Verified against the DB2 12.1.3 client actually installed in this environment
(`$DB2_HOME` = `~/sqllib`, whose `lib64`/`include` link to
`/opt/ibm/db2/V12.1`): there is **no separate XA-only shared
library** (no `libdb2xa64.so` or similar — the only "xa"-named file under
`lib64` is an unrelated Xalan XML library). The switch structures
(`db2xa_switch`, `db2xa_switch_std`, `db2xa_switch_static`,
`db2xa_switch_static_std`) are defined directly inside `libdb2.so`/`libdb2.so.1`
— the exact library db2_fdw already links via `-ldb2` (`Makefile:86`). A
runtime probe (small C program linked against `-ldb2`, reading the struct and
resolving each function pointer with `dladdr()`) confirmed all ten XA entry
points (`xa_open_entry`, `xa_close_entry`, `xa_start_entry`, `xa_end_entry`,
`xa_rollback_entry`, `xa_prepare_entry`, `xa_commit_entry`,
`xa_recover_entry`, `xa_forget_entry`, `xa_complete_entry`) resolve to real
code inside `libdb2.so.1` itself (backed by the library's own internal
`sqlxaConnect`/`sqlxaPrepareAll`/`sqlxaCommitAll`/`sqlxaRollbackAll`/
`sqlxaGetIndoubtList` implementations) — not stubs, not NULL, not forwarded
elsewhere. `db2xa_switch`/`db2xa_switch_std` report `flags=0x3` (dynamic
registration capable); `db2xa_switch_static`/`db2xa_switch_static_std` report
`flags=0x2`.

The two families **differ in layout**, which matters for how the wrapper
declares them (symbol sizes from `nm -S`, confirmed by dumping raw slots):

- The `_std` switches (`db2xa_switch_std`, `db2xa_switch_static_std`, 128
  bytes) have the standard X/Open `xa_switch_t` layout: `char name[32]`
  (`"DB2 for LINUX"`), `long flags`, `long version` (= 0), then all ten entry
  points, every one of them non-NULL, `xa_complete_entry` included.
- The non-`_std` switches (`db2xa_switch`, `db2xa_switch_static`, 120 bytes)
  have **no `version` field**: the ten entry points follow `flags` directly.
  A standard `xa_switch_t` declaration therefore reads them shifted by one
  slot. It sees a code pointer as `version`, every entry point one position
  off, and `xa_complete_entry` as NULL. The DB2 11.5 notes in earlier drafts
  that said "the static switches leave `xa_complete_entry` NULL" were most
  likely caused by this misreading.

Only the `_std` switches can safely be declared with the standard struct.
Of the two, the **static** one, `db2xa_switch_static_std`, is the one to use.
An earlier draft recommended the dynamic `db2xa_switch_std`; the Phase 1
prototype disproved that (see "Phase 1 prototype results" below). With
dynamic registration, `xa_start` returns `XAER_PROTO`, and DB2 instead calls
an `ax_reg()` the transaction manager must export and that must hand out the
XID. The static switch lets the coordinator start every branch explicitly.

PostgreSQL core has no generic "foreign transaction manager" to lean on here:
a "global/foreign transaction manager for FDWs" patch set has circulated on
`-hackers` for years without being merged, and core's own two-phase resource
manager table (`twophase_rmgr.c`) is a fixed, compile-time array — an
out-of-core extension cannot register into it, so `PREPARE
TRANSACTION`/`RegisterTwoPhaseRecord` can't be reused either. db2_fdw has to
own the entire coordinator role itself: durable prepare-logging, driving XA on
each DB2 branch, and crash recovery of in-doubt branches.

## Goals / non-goals

- **Goal:** when one PostgreSQL transaction writes through ≥2 `db2_fdw`
  connections, either all of them commit or all roll back — including across
  a PostgreSQL or DB2 crash between phases.
- **Goal:** zero behavior change and zero overhead for the common case (a
  transaction touching at most one DB2 connection) when `two_phase_commit`
  is `off` — today's fast path stays untouched.
- **Goal:** when `two_phase_commit=on`, a transaction that only ever touches
  one DB2 connection must never pay for a standalone `xa_prepare` round
  trip — only genuinely multi-connection transactions pay the full
  two-phase cost (see "Cost model" under Architecture § Global commit
  coordinator).
- **Goal:** PostgreSQL's own local commit stays the single source of truth;
  once it's WAL-durable, DB2 branches are only ever resolved to match it
  (commit), never rolled back after that point.
- **Non-goal (initially):** exposing db2_fdw as an XA resource to an
  *external* transaction manager. Scope is coordinating N DB2 connections from
  inside one PostgreSQL backend's own commit.
- **Non-goal (initially):** lifting the `PREPARE TRANSACTION` restriction for
  client-driven distributed transactions (see Phase 4, since done).
- **Goal:** an install of db2_fdw that never installs the companion
  `db2_fdw_xa` extension carries **zero** footprint from this feature — no
  new shared memory, no new locks, no new background worker, not even a new
  GUC beyond the per-server `two_phase_commit` option itself defaulting to a
  cheap early-out (see "Packaging" below).

## Packaging: optional companion extension

The coordinator, XA branch wrapper, durable prepare log, and crash-recovery
worker (items 1–4 below) ship as their own PGXS extension, `db2_fdw_xa`, not
as part of db2_fdw's own shared library. db2_fdw gains exactly one new,
always-present piece: at `XACT_EVENT_PRE_COMMIT`, its existing
`transactionCallback` (`source/db2Callbacks.c`) calls
`find_rendezvous_variable("db2_fdw_xa_coordinator")` — a standard core
PostgreSQL API (`fmgr.h`, confirmed present in this environment's PG19
headers) that lets one independently-loaded shared library publish a pointer
for another independently-loaded library to find by name, with no link-time
or load-order dependency between them.

- **`db2_fdw_xa` not installed** → the rendezvous variable is unset, the
  lookup returns `NULL`, db2_fdw falls straight through to today's exact
  code path (`db2EndTransaction`, independent per-connection
  `SQLEndTran`). One hash-table lookup is the entire cost paid by every
  installation that doesn't need this feature.
- **`db2_fdw_xa` installed** (`CREATE EXTENSION db2_fdw_xa;`, plus it in
  `shared_preload_libraries` for its recovery worker — see Phase 3) → its
  `_PG_init()` populates the rendezvous variable with a pointer to a
  version-tagged struct of function pointers (`register_branch`,
  `commit_all`, …). db2_fdw's callback dereferences that struct and
  delegates instead of committing directly.
- The dependency direction is deliberate: **db2_fdw optionally calls out to
  `db2_fdw_xa`**, never the reverse. The alternative (an external module
  reaching into db2_fdw's connection cache) would require db2_fdw to export
  `rootenvEntry`/`DB2ConnEntry` as public API and would leave callback
  *ordering* between db2_fdw's own per-connection handler and an external
  one ambiguous. Calling out from inside db2_fdw's own callback avoids both
  problems.
- **ABI handshake:** two independently built/versioned `.so`s are talking
  through a raw struct, so the struct carries a version field db2_fdw checks
  before using any of it — a version mismatch must fail loudly (`ERROR`,
  refuse to use the companion extension) rather than misinterpret a struct
  laid out differently by a mismatched build. Same pattern core already uses
  for `FdwRoutine` itself.
- This split also fully isolates the operationally heaviest piece —
  `db2_fdw_xa`'s crash-recovery `BackgroundWorker`, which needs
  `shared_preload_libraries` and therefore a server restart to enable — from
  everyone who doesn't need cross-connection atomicity. Nobody running plain
  db2_fdw today is asked to accept that cost.
- It also happens to be the right shape for the cross-FDW scenario discussed
  separately below: if `db2_fdw_xa`'s struct is kept generic (keyed by an XA
  switch pointer and an opaque resource name, rather than DB2-specific
  types), it's a plausible seed for a shared coordinator a patched
  oracle_fdw could register into too — worth deciding deliberately during
  Phase 0 rather than naming things DB2-specifically and having to redo it
  later.

### Repository layout

**Decision: `db2_fdw_xa` lives in this repository, in its own subdirectory
(`db2_fdw_xa/`), not in a separate repo.**

```
db2_fdw/
├── Makefile, db2_fdw.control, source/, sql/, test/   (db2_fdw, unchanged)
├── include/
│   └── DB2FdwXaAbi.h        (the rendezvous ABI header: single owner)
└── db2_fdw_xa/
    ├── Makefile             (own PGXS build, -I../include, -ldb2)
    ├── db2_fdw_xa.control
    ├── source/              (xaCoordinator.c, db2Xa*.c, xactLog.c, xactRecovery.c)
    ├── sql/                 (db2_fdw_xa--<version>.sql and upgrade scripts)
    └── test/
```

Why one repo:

- **One owner for the ABI header.** The versioning policy (see "Rendezvous
  struct versioning policy" under Open Questions) only works if both
  binaries compile against a byte-identical `DB2FdwXaAbi` header. In one
  repo, `db2_fdw_xa` includes `../include` directly. A second repo would
  need a submodule, a vendored copy (which can drift), or an installed
  `-devel` header package to achieve the same.
- **Interface changes span both sides.** The `wrote` flag, the rendezvous
  lookup in `transactionCallback`, and any ABI change touch db2_fdw and
  `db2_fdw_xa` together. Here that is one commit and one review.
- **Tests need both.** Every phase needs runs with the companion absent and
  installed. One checkout covers that with the existing `build` → `deploy`
  → `test` procedure, the PG 14–19 dev clusters, and the same DB2 client.
- **Same build environment.** Both are PGXS extensions linking `-ldb2` from
  the same `$DB2_HOME`.

What stays separate despite the shared repo:

- **Build:** PGXS builds one extension per Makefile, so `db2_fdw_xa` has its
  own. The top-level standard targets (`all`, `install`, `uninstall`,
  `clean`) also run them in `db2_fdw_xa/` with the same `PG_CONFIG`: the
  build needs nothing db2_fdw does not need, and installed files alone
  change nothing at run time (zero footprint holds until `CREATE EXTENSION
  db2_fdw_xa` and loading it). `fdw`, `install-fdw`, `uninstall-fdw`,
  `clean-fdw` (or `WITH_XA=no`) leave it out; `xa`, `install-xa`,
  `uninstall-xa`, `clean-xa` handle it alone (done; until 19.1.0 a plain
  `make` built db2_fdw only).
- **Packaging:** a separate RPM `postgresql<v>-db2_fdw_xa`, a subpackage of
  `db2_fdw.spec` that requires `postgresql<v>-db2_fdw` of the identical
  version and release, so operators install it only when they want
  cross-connection atomicity (done).
- **PGXN metadata: one root `META.json`, no file in `db2_fdw_xa/`.**
  `META.json` describes the whole release package, and PGXN reads only the
  copy at the archive root, so a `db2_fdw_xa/META.json` would be ignored.
  `release_status` covers the whole package, and a PGXN install runs only the
  top-level `make` and `make install`, which include `db2_fdw_xa/` since
  19.1.0. Released with 19.0.0 (done): `provides` has a second entry
  `db2_fdw_xa` (file `db2_fdw_xa/sql/db2_fdw_xa--<version>.sql`).
- **Versioning:** from the release on, `db2_fdw_xa` uses db2_fdw's version
  scheme and number (major = highest supported PostgreSQL version, minor =
  breaking or functional changes, fix level = fixes and minor adjustments),
  to make clear that both are tightly integrated and must be used with the
  identical version. The development versions 0.1.0–0.6.0 keep their
  scripts, and `db2_fdw_xa--0.6.0--19.0.0.sql` upgrades to the release
  (later releases add `db2_fdw_xa--<old>--<new>.sql`). The
  `db2_fdw_xa` Makefile reads the version from its control file (it becomes
  the ABI's `provider_version`) and refuses to build when it differs from
  `db2_fdw.control`. The ABI magic/major/size checks still decide at run
  time whether the loaded libraries can work together.

**When to revisit:** if the coordinator becomes FDW-neutral and another FDW
(e.g. a patched oracle_fdw, see "Cross-FDW coordination" below) starts
calling into it, it becomes shared infrastructure rather than part of
db2_fdw and should move to its own repository with the ABI header. Keeping
the handoff struct generic from Phase 0 makes that move mostly mechanical
(`git subtree split --prefix=db2_fdw_xa` preserves its history).

## Architecture

### New components

Items 1–4 below live in the separate `db2_fdw_xa` extension's own source tree
(the `db2_fdw_xa/` subdirectory, with its own `Makefile`/control file/PGXS
build; see "Repository layout" above), not in db2_fdw's. db2_fdw's
only change is the one `find_rendezvous_variable` lookup described under
"Packaging" above, added to the existing `transactionCallback` in
`source/db2Callbacks.c`.

1. **Global commit coordinator** (`db2_fdw_xa`'s own source, e.g.
   `xaCoordinator.c`) Runs from inside db2_fdw's existing
   `XACT_EVENT_PRE_COMMIT` handler once db2_fdw has found it via the
   rendezvous lookup. db2_fdw's connection cache (`rootenvEntry->connlist`)
   is the source of truth for which `DB2ConnEntry`s participated, so db2_fdw
   passes the connections that wrote through the call (ABI 1.2
   `prepare_transaction(branches, n)`) rather than the coordinator reaching
   in on its own. The coordinator registers its own `XactCallback` only to
   finish prepared branches after the local commit or abort: by then db2_fdw
   has already forgotten those connections' transactions.

   **Participation is decided by a new per-connection write flag, not by
   `xact_level`.** Checked against the current code: `xact_level`
   (`DB2ConnEntry.xact_level`) is set to `1` unconditionally by
   `db2GetSession()` (`source/db2GetSession.c:44-46`) the first time *any*
   session is obtained on a connection — including from `db2BeginForeignScan`
   for a plain read-only `SELECT`, identically to the write paths
   (`db2BeginForeignModifyCommon`, `db2BeginDirectModify`,
   `db2ExecForeignTruncate`). So `xact_level > 0` means "this connection has
   an open remote transaction," not "this connection wrote something" — using
   it to decide 2PC participation would count two plain read-only
   cross-server `SELECT`s as 2 participants and either `ERROR` (if
   `two_phase_commit=off`) or run full 2PC for a transaction with nothing to
   protect. (The existing `dml_in_transaction` flag isn't a fix either: it's
   a single process-global `bool`, not per-connection, and it isn't even set
   by every write path — `db2BeginDirectModify.c`/`db2IterateDirectModify.c`,
   the pushed-down-UPDATE/DELETE path, never touches it.)

   So db2_fdw needs one small addition of its own (independent of whether
   `db2_fdw_xa` is installed — it's cheap, a single field write): a new
   `int wrote;` (or similar) field on `DB2ConnEntry`, set at every actual
   write site — `db2ExecForeignInsert.c`, `db2ExecForeignUpdate.c`,
   `db2ExecForeignDelete.c`, `db2ExecForeignBatchInsert.c`,
   `db2IterateDirectModify.c`, and `db2ExecuteTruncate.c` — and cleared
   alongside `xact_level` in `db2EndTransaction()`. The coordinator counts
   and enrolls only connections with `wrote` set; connections that only
   read (`xact_level>0`, `wrote=0`) are left entirely to today's existing
   per-connection `SQLEndTran(SQL_COMMIT)` path (`db2EndTransaction`) — no
   XA involvement, no `xa_prepare`, no reliance on `XA_RDONLY`, regardless of
   how many other DB2 servers were read from in the same transaction. This is
   strictly better than the `XA_RDONLY`-based approach floated earlier: a
   read-only connection now pays zero XA cost instead of paying for an
   `xa_prepare` round trip that just happens to come back harmless.
   - A connection that wrote, whose server has `two_phase_commit=off` (the
     default), never goes through XA at all — unchanged today's path,
     one-phase `SQLEndTran(SQL_COMMIT)`.
   - 0 or 1 writing connections XA-enrolled (server has
     `two_phase_commit=on`) →
     **one-phase-optimized XA commit**: `xa_end`, then `xa_commit(xid, rmid,
     TMONEPHASE)` directly — no `xa_prepare` round trip, since XA mandates
     every compliant resource manager support one-phase commit for the
     single-participant case (this is what WebLogic/Narayana/MSDTC/Tuxedo all
     do automatically for the same reason). Slightly more than the `off`
     path (an `xa_start`/`xa_end` pair was still unavoidable — see "Cost
     model" below) but never pays for a standalone prepare.
   - ≥2 writing connections XA-enrolled → run the full two-phase protocol
     below (`xa_prepare` each, durable log, then `xa_commit` each with
     `TMNOFLAGS`).
   - ≥2 writing connections where at least one involved server has
     `two_phase_commit=off` → `ERROR` and abort the local transaction; never
     fall back to independently committing each connection (see "Behavior at
     `two_phase_commit=off` with ≥2 connections" under Open Questions). A
     transaction reading from any number of DB2 servers plus writing to at
     most one is unaffected either way — only ≥2 *writing* connections ever
     reach this branch or the 2PC branch above.

   **Cost model.** `two_phase_commit=on` can safely be left configured on a
   server permanently — the coordinator decides *at commit time* which of
   the three paths above applies, so single-resource transactions never pay
   for a full 2PC exchange. What can't be avoided: `xa_start` must run
   *before* the first statement executes on a connection, because that's
   what associates subsequent SQL with a branch that can later be committed
   — there's no way to run statements first and decide only at commit time
   whether the connection needed to be under XA, since DB2 has no operation
   to retroactively enlist already-executed work into a branch. So every
   connection touched on a `two_phase_commit=on` server pays a small,
   unavoidable `xa_start`/`xa_end` enrollment cost per transaction; only the
   genuinely multi-connection case pays the larger cost of a standalone
   `xa_prepare` round trip per branch.

   Note DB2 CLI's own `SQL_ATTR_SYNC_POINT`/`SQL_ATTR_CONNECTTYPE` attributes
   (`sqlcli1.h:788-898` in the 12.1.3 client, documented in `sqlenv.h:1971` ff.) are not a
   shortcut around this: `SQL_SYNC_TWOPHASE` is explicitly documented as
   "requires a Transaction Manager (TM) to coordinate two-phase commits,"
   and the CLI default, `SQL_SYNC_ONEPHASE`, explicitly does *not* give real
   cross-database atomicity ("enforces single updater, multiple read
   behavior" only). db2_fdw's coordinator has to be that TM; there is no
   CLI-level feature that does it for us.

2. **XA branch wrapper** (`db2_fdw_xa`'s own `DB2Xa.h`/`db2Xa*.c` — this is
   the one component that does need to link against `-ldb2` itself, same as
   db2_fdw does, since it calls the switch's entry points directly)
   No `dlopen`/`dlsym` needed — `db2xa_switch_static_std` (the
   static-registration variant of the `xa_switch_t` struct, see above) lives
   directly in `libdb2.so`, which db2_fdw already links via `-ldb2`. Declare it
   `extern struct xa_switch_t db2xa_switch_static_std;` against a local `xa_switch_t`
   definition and call its entry points directly. The DB2 12.1.3 client ships
   no X/Open `xa.h` under `$DB2_HOME/include`. Its `sqlxa.h` is not a
   substitute: it defines DB2's own indoubt-administration API
   (`SQLXA_XID`, `db2XaListIndTrans`, `db2XaRecoverStruct`, …), not
   `xa_switch_t`. So the wrapper carries its own spec-conformant
   `xa_switch_t`/`XID` definitions, and it must bind to the static `_std`
   switch only (see the layout note above). The entry points used are
   `xa_open_entry`, `xa_start_entry` (`TMNOFLAGS`), `xa_end_entry`
   (`TMSUCCESS`), `xa_prepare_entry`, `xa_commit_entry`,
   `xa_rollback_entry`, `xa_recover_entry`, `xa_close_entry`.

   **A branch is per database, not per connection** (prototype result).
   DB2 allows one resource manager (`xa_open`) per database per process, and
   every CLI connection to that database opened after the `xa_open` joins its
   branch. So the coordinator keys branches by database: each `xa_open`ed
   database gets an `rmid`, and each database touched in one PostgreSQL
   transaction gets an XID with a shared `gtrid` (unique per backend
   transaction, e.g. `<node>.<backend pid>.<local xid>`, ≤64 bytes per the XA
   spec) and a distinct `bqual`. Several db2_fdw connections to the same
   database share that database's branch. Since a backend is
   single-threaded, DB2's thread-association XA semantics collapse to a
   simple mapping — much simpler than the multi-threaded TP-monitor case
   DB2's XA support is normally built for.

3. **Durable prepare log** (implemented in `xaCoordinator.c`, on-disk
   directory `$PGDATA/pg_db2_fdw_xact/`, one file per transaction named by
   its `gtrid`)
   - At `PRE_COMMIT`, before any `xa_prepare`, force the local transaction
     to have a transaction id (`GetTopFullTransactionId()`) and a synchronous
     commit (`ForceSyncCommit()`), then write one file listing that full
     transaction id, the database and role, and every branch about to be
     prepared (`formatID`, `bqual`, `dbserver`, DB2 user); write it as
     `<gtrid>.tmp`, fsync, and `durable_rename()` it into place.
   - Call `xa_end` + `xa_prepare` on each branch. On any failure: raise an
     `ERROR`, so PostgreSQL aborts the local transaction normally; the abort
     rolls back every branch, prepared or not, and deletes the log file.
   - If every branch prepares, return normally from `PRE_COMMIT`. PostgreSQL
     now writes its own local commit WAL record (flushed, because of
     `ForceSyncCommit()`): **the local transaction's outcome is the
     transaction's outcome.**
   - At `XACT_EVENT_COMMIT` (the coordinator's own `XactCallback`),
     `xa_commit` every prepared branch, then delete the log file. Errors here
     are logged as `WARNING`, not raised (the local transaction is already
     committed), and keep the log file for recovery.

   **Correction to an earlier draft**, which said the log's existence alone
   means "must finish committing" and that recovery never rolls back. That
   is wrong for one window: a crash after the log is written (or after some
   branches are prepared) but before the local commit record is flushed
   leaves a log whose local transaction aborted. Committing its branches
   would commit in DB2 what PostgreSQL rolled back. Hence the log records
   the local transaction id, and its status decides: committed → commit
   every branch; aborted, or neither (in progress at a crash, i.e.
   aborted) → roll them back. Forcing the transaction id also guarantees a
   commit record exists even if the transaction changed nothing locally.

   **And the id must be WAL-logged before the log names it** (found by the
   Phase 3 crash test): assigning a transaction id writes no WAL, and a
   transaction that changed only DB2 data writes no record with it. After a
   crash, PostgreSQL resumes numbering below the logged id ("transaction ID
   … is in the future") and later hands the same id to an unrelated
   transaction, whose outcome would then decide the log (observed: the id
   read as `committed` a minute after the restart). So the coordinator
   writes a transactional logical-decoding message (prefix `db2_fdw_xa`,
   payload the `gtrid`, `LogLogicalMessage()`) and flushes it before writing
   the log; crash recovery then advances past the id, and the crashed
   transaction reads as aborted. Logical decoding consumers see these
   messages.

4. **Crash / in-doubt recovery** (implemented in `db2_fdw_xa`'s
   `xaResolver.c`). db2_fdw itself never needs `shared_preload_libraries` or
   a background worker; only installs that opt into `db2_fdw_xa` do.
   - The **resolver** is a background worker per database (a log names its
     database, whose user mappings hold the DB2 passwords). For each log of
     its database it reads the local transaction's status
     (`pg_xact_status()`): `in progress` → skip (its backend finishes it);
     `committed` → `xa_commit` every branch; `aborted` → `xa_rollback`;
     unknown (too old) or an id "in the future" → `WARNING`, skip. It takes
     the password from the user mapping of a db2_fdw server with that
     `dbserver` (case-insensitively) for the logged role or PUBLIC with the
     logged DB2 user, and `xa_open`s each database once. `XAER_NOTA`
     (already finished by the owning backend or DB2) counts as done; a
     heuristic outcome is logged (a `WARNING` if it contradicts the local
     outcome) and `xa_forget`ten; only XIDs with our `formatID` are ever
     touched. The log is removed once every branch is finished, otherwise
     kept for the next pass.
   - `db2_fdw_xa_resolve_now()` starts one resolver per database with logs
     and waits for them (polling, see below); it returns the number of logs
     left. It needs no `shared_preload_libraries`.
   - With `db2_fdw_xa` in `shared_preload_libraries`, a **launcher** worker
     does the same at server start (after removing `*.tmp` files of
     interrupted log writes) and every `db2_fdw_xa.resolve_interval`
     seconds (default 60). Preloading loads the coordinator into every
     session; `db2_fdw_xa.enabled` (default on, `PGC_BACKEND`) turns it off
     per database or role (`ALTER DATABASE … SET db2_fdw_xa.enabled = off`);
     such sessions refuse servers with `two_phase_commit` on.
   - Races with the owning backend are harmless by construction: while its
     transaction is in progress the log is skipped; afterwards both sides
     drive the branches to the same outcome, and whoever comes second gets
     `XAER_NOTA`, which the coordinator also counts as done (verified: the
     resolver committed while the backend paused before its own
     `xa_commit`).

### Sequence (transaction touching two db2_fdw servers)

```
Backend                    DB2ConnEntry A (srv1)   DB2ConnEntry B (srv2)
-------                    ---------------------   ---------------------
INSERT ... srv1            xact_level=1
INSERT ... srv2                                     xact_level=1
COMMIT
  PRE_COMMIT (coordinator):
    connections = [A,B]  -> >1, use 2PC path
    write+fsync prepare-log(gtrid, [A,B])
    xa_prepare(A) ------> OK
    xa_prepare(B) ------------------------------->  OK
  (PostgreSQL's local WAL commit happens here)
  COMMIT (coordinator's own XactCallback):
    xa_commit(A) -------> OK
    xa_commit(B) --------------------------------> OK
    delete prepare-log
```

## Phase 1 prototype results (DB2 12.1.3)

A standalone C program (`db2_fdw_xa/tools/xaspike.c`, not part of the
build; its header lists the scenarios), linked with `-ldb2` like db2_fdw,
drove XA through the switch and SQL through CLI against `SAMPLE` and `SAMPLE1` on the dev DB2
server (DB2 for Linux x86-64, client 12.1.3, user `db2app`). Each result
was checked from a separate process that never called `xa_open`, reading
committed data only.

| Scenario | Result |
|---|---|
| Dynamic switch `db2xa_switch_std` | `xa_start` → `XAER_PROTO`; DB2 calls the TM's `ax_reg()` on the first SQL statement instead and expects it to return the XID. Not usable without implementing dynamic registration. |
| Static switch `db2xa_switch_static_std`: `xa_open`, connect, `xa_start`, insert, `xa_end`, `xa_prepare`, `xa_commit` | all `XA_OK`; `xa_recover` lists the prepared branch with our `formatID`/`gtrid`/`bqual`; row committed |
| One-phase: `xa_end`, `xa_commit(TMONEPHASE)` | `XA_OK`, row committed, no prepare round trip |
| Rollback: `xa_end`, `xa_rollback` | `XA_OK`, row gone |
| Read-only branch: `xa_prepare` | `XA_RDONLY` (no commit needed) |
| Two databases (`SAMPLE`, `SAMPLE1`), one `gtrid`, two branches, both write, prepare both, commit both | all `XA_OK`, both rows committed |
| Crash: prepare, process exits without commit; new process `xa_open`, `xa_recover`, `xa_commit` | branch survives the process, is listed by `xa_recover`, commits; a reader meanwhile saw 0 rows without waiting on a lock |
| CLI connection opened **after** `xa_open` | `SQL_ATTR_HANDLE_XA_ASSOCIATED = 1`; its SQL runs inside the active branch |
| CLI connection opened **before** `xa_open` | stays `XA_ASSOCIATED = 0`; its SQL is a plain local transaction that `xa_rollback` does not touch |
| SQL on an XA connection **outside** any branch, then `SQLEndTran(COMMIT)` | allowed (local transaction) |
| `SQLEndTran(COMMIT)` **inside** an active branch | rejected: `SQL0925N SQL COMMIT invalid for application execution environment` |
| Second `xa_open` for the same database (`DB=sample` after `DB=SAMPLE`) | `XAER_INVAL`; both connections then belong to the first RM's branch |
| New connection to a database **not** `xa_open`ed, in a process that has called `xa_open` | fails: `SQL1248N Database "SAMPLE1" not defined with the transaction manager`, **even after `xa_close`** |
| `SQL_ATTR_CLIENT_CODEPAGE` set on a connection opened after `xa_open` (found in Phase 1 with a small CLI probe) | `SQLSetConnectAttr` succeeds, the following connect fails: `CLI0208E The codepage could not be set for this connection because the connection is part of an XA environment`. Without the attribute the connection uses the codepage DB2 derives from the process locale (or `DB2CODEPAGE`). |

The `xa_open` string used: `DB=<catalog alias>,UID=<user>,PWD=<password>`.

### Consequences for the design

1. **Static switch.** Use `db2xa_switch_static_std`; the coordinator calls
   `xa_start` itself. (Corrected above.)
2. **`xa_open` must precede db2_fdw's `SQLDriverConnect`.** A connection
   opened earlier can never join a branch. db2_fdw therefore needs a second
   hook into `db2_fdw_xa`, called in `db2AllocConnHdl()` before it connects
   (ABI 1.1: append a `before_connect` entry point). Connections that are
   already cached when the companion becomes active stay outside XA.
3. **XA mode is per backend, not per server.** After the first `xa_open` in a
   backend, every later connection to any other database fails unless that
   database is `xa_open`ed first. So once `db2_fdw_xa` enrolls anything in a
   backend, it must `xa_open` **every** database db2_fdw connects to from then
   on, including servers with `two_phase_commit=off`. Those simply never get
   an `xa_start`: their SQL runs as local transactions outside any branch, and
   db2_fdw's existing `SQLEndTran` path still commits them (allowed outside a
   branch). The simplest consistent rule: when `db2_fdw_xa` is loaded, it
   `xa_open`s before every new db2_fdw connection; `two_phase_commit` only
   decides whether a transaction on that server is started as a branch.
4. **Branch granularity is the database.** Two db2_fdw servers pointing at
   the same database share one RM and one branch. For the guard and the
   commit decision, the unit to count is "databases written", not
   `DB2ConnEntry`s. Mixing an `on` and an `off` server for the same database
   in one transaction would put the `off` server's work into the branch, so
   `two_phase_commit` must be consistent per database; Phase 1 rejects a
   mismatch with an ERROR.
5. **db2_fdw must not `SQLEndTran` an enrolled connection.** Inside a branch
   that fails with `SQL0925N`. The coordinator has to take over the commit for
   enrolled databases (`xa_end` + `xa_commit(TMONEPHASE)` for one database,
   prepare/commit for several), and tell db2_fdw to skip its own
   `SQLEndTran` but still reset the connection's state (`xact_level`, handles).
   That needs the "handled" result ABI 1.0 deliberately left out, i.e. a new
   result code or entry point in ABI 1.1 (also abort: `xa_end` +
   `xa_rollback` instead of `SQLEndTran(ROLLBACK)`).
6. **Recovery filters by our XIDs.** `xa_recover` returns every in-doubt
   branch of the database, and our `formatID` comes back unchanged, so
   Phase 3 must only touch XIDs with its own `formatID` (and node prefix in
   `gtrid`), never another TM's branches.
7. **Tests need two different databases.** `tc036`'s trick (`dbserver
   'SAMPLE'` vs `'sample'`) yields two `DB2ConnEntry`s but, under XA, one RM
   and one branch (`XAER_INVAL` for the second `xa_open`). Phase 1/2 tests
   use `SAMPLE` and `SAMPLE1`.

### Still open after the prototype

**Accepted by the maintainer on 2026-12-15:** if the first two limits below
hold, a backend with `db2_fdw_xa` active does not support them. Phase 1
documents that and fails with a clear ERROR naming the cause; it does not
try to work around them.

- **Two DB2 users on the same database** in one backend (two user mappings).
  The second `xa_open` for the same database is expected to fail with
  `XAER_INVAL` as above, which would make such a backend impossible once the
  companion is active. Not verified: no second DB2 user was available.
- **JWT authentication** (`jwt_token` user-mapping option): the `xa_open`
  string takes `UID`/`PWD`; whether it can carry a token is unknown. Given
  consequence 3, a backend with the companion active could then not connect
  to JWT-authenticated servers at all.
- **Re-verifying:** rerun `xaspike` (see its header) on any new DB2 client
  version, and on the thin `clidriver` package, before relying on these
  results there.
- **`dbserver` values that are not catalog aliases** (DSNs only in
  `db2dsdriver.cfg`, or full connection strings): `xa_open`'s `DB=` was only
  tested with catalog aliases.
- **Writers blocked by an in-doubt branch**: readers were not blocked
  (currently committed semantics); writers touching the same rows will be
  until the branch is resolved. Expected, but relevant for the Phase 3
  resolver's urgency.

## Rollout phases

1. **Phase 0 — groundwork, no behavior change.** Scaffold the `db2_fdw_xa`
   extension itself in the `db2_fdw_xa/` subdirectory (its own
   `Makefile`/control file, `CREATE EXTENSION db2_fdw_xa;`), plus the shared
   ABI header in db2_fdw's `include/`, and add the `find_rendezvous_variable`
   lookup plus the version-tagged handoff struct to db2_fdw's
   `transactionCallback`, but with
   `db2_fdw_xa`'s coordinator implementing nothing yet beyond the ≤1-
   connection passthrough to `db2EndTransaction()`. Add a regression test
   (`tcNNN`) with two user mappings against the same DB2 server to exercise
   two `DB2ConnEntry`s without needing a second physical DB2 instance,
   run once with `db2_fdw_xa` absent and once installed, confirming both
   paths still commit correctly and that db2_fdw behaves identically either
   way at this stage. This is also where the generic-vs-DB2-specific naming
   decision for the handoff struct (see "Packaging" above) gets made.

   **Phase 0 as implemented** (scaffolded, not yet released):
   - ABI header `include/DB2FdwXaAbi.h`, ABI 1.0: the permanent header
     (`magic`, `struct_size`, `abi_major`, `abi_minor`), then
     `provider_version` and `int pre_commit(void *branch, int is_parallel)`.
     `pre_commit` returns `DB2_FDW_XA_PASSTHROUGH`, the only result ABI 1.0
     defines. db2_fdw raises `ERROR` for any other value, so a provider can
     never make it skip a commit by accident. Taking over the commit
     (one-phase XA, 2PC) needs a new result code or entry point in a later
     ABI version (Phase 1/2).
   - **Naming decision: generic contract, DB2-prefixed identifiers.** The
     struct carries no DB2 types: a branch is an opaque `void *` owned by
     the caller (db2_fdw passes its `DB2ConnEntry *`). Only the names
     (`DB2FdwXaAbi`, `DB2_FDW_XA_*`) are DB2-specific. Renaming them is cheap
     if the coordinator is ever shared with other FDWs; the semantics would
     not have to change.
   - The hook is called once per connection, from db2_fdw's existing
     per-connection `transactionCallback`. It is called only for connections
     with an open remote transaction (`db2HasOpenTransaction()`, i.e.
     `xact_level > 0`), so cached connections a transaction never used do
     not reach the coordinator. The coordinator does not yet see all
     participants at once. Phase 1/2 need that (≥2-writers guard, prepare
     log), together with the `wrote` flag from Architecture item 1. Neither
     is part of Phase 0.
   - An incompatible struct (wrong magic, wrong major, too small, NULL
     `pre_commit`) produces one `WARNING` per backend and is then ignored.
   - `db2_fdw_xa` 0.1.0 (`requires = 'db2_fdw'`) publishes the struct from
     `_PG_init()`. Its coordinator counts calls and passes every branch
     through. `db2_fdw_xa_stats()` / `db2_fdw_xa_reset_stats()` expose
     per-backend counters so tests can prove the hook was consulted.
   - `CREATE EXTENSION` alone does not load the library into other
     backends. Until Phase 3 makes `shared_preload_libraries` mandatory, a
     backend only routes commits through the coordinator after it loaded
     `db2_fdw_xa` (`shared_preload_libraries`, `session_preload_libraries`,
     `LOAD`, or calling one of its functions).
   - Regression test `tc036` writes through two connections to the same DB2
     database: server `sample` (`dbserver 'SAMPLE'`) and its own server
     `sample_xa` (`dbserver 'sample'`). The connection cache compares
     `dbserver` case-sensitively, while DB2 resolves the alias
     case-insensitively. Each connection updates a different table (ORG,
     DEPARTMENT), so they cannot block each other. The test commits and rolls
     back once without and once with the companion loaded.
   - Writing `tc036` exposed connection-cache bugs that had made any
     transaction using ≥2 DB2 connections fail. They are fixed as part of
     Phase 0 because no multi-connection test can run without them:
     `db2AllocConnHdl()` moved `connlist` to the newest entry, so older
     connections fell off the list; COMMIT then raised `handle not found in
     cache`, and because `db2EndTransaction()` raised that even with
     `noerror` set, the abort callback recursed into `PANIC:
     ERRORDATA_STACK_SIZE exceeded`. Before it crashed, that COMMIT had
     already committed the second connection: the half-committed state this
     whole plan is about, observed for real. `db2FreeConnHdl()` likewise
     dropped the rest of the list when it freed the head, so
     `db2_close_connections()` left connections open (the `tc009`
     `CLI0125E Function sequence error` in earlier expected output).
2. **Phase 1 — XA plumbing (in `db2_fdw_xa`).** Add the XA branch wrapper and
   wire `xa_open`/`xa_start`/`xa_end` per connection alongside (not instead
   of) db2_fdw's own `SQLDriverConnect` — CLI still executes SQL, XA only
   governs transaction boundaries. Gate the whole feature behind a new
   per-server option (e.g. `two_phase_commit=on|off`, default `off`) so
   existing installs are unaffected until they opt in *and* install
   `db2_fdw_xa`. This phase must ship together with the
   ≥2-connections-and-`off`-means-`ERROR` guard from item 1 of the
   Architecture section — there is no intermediate released state where a
   multi-connection transaction silently commits each connection
   independently once this phase exists. Note this guard has to fire even
   when `db2_fdw_xa` isn't installed at all (≥2 connections + no companion
   extension present is just another form of "`two_phase_commit` can't
   actually be `on`").

   **Phase 1 progress:**
   - **ABI 1.1 (done, `db2_fdw_xa` 0.2.0).** Appended to `DB2FdwXaAbi`:
     `before_connect(dbserver, user, password, jwt_token)` (called before
     `SQLDriverConnect`; the provider will `xa_open` here and may raise an
     ERROR), `connected(branch, dbserver, user)`, `disconnected(branch)`
     (before the connection is freed), and `abort_branch(branch,
     is_parallel)`. New result `DB2_FDW_XA_HANDLED` for `pre_commit` and
     `abort_branch`: the provider ended the branch, so db2_fdw skips
     `SQLEndTran` and only resets its state (`db2ForgetTransaction()`).
     Compatibility: `DB2_FDW_XA_ABI_MIN_SIZE` stays at the 1.0 size, and each
     1.1 field is used only if `DB2_FDW_XA_HAS()` finds it inside the
     provider's `struct_size`. A provider returns `HANDLED` only for
     connections it enrolled through `before_connect`/`connected`, which only
     a ≥1.1 consumer calls, so a 1.0 consumer never sees it. Verified on PG19
     with the Phase 0 build in both mixes (1.1 db2_fdw + 1.0 companion: only
     `pre_commit` called; 1.0 db2_fdw + 1.1 companion: only `pre_commit`
     used), in addition to `tc036` on PG 19 and 18 down to 14.
   - **`two_phase_commit` server option (done).** Boolean foreign server
     option, default `off`, validated like `readonly` (only allowed on the
     server). It travels with the planner/executor state (including the
     serialized scan plan and join/modify copies) into `db2GetSession()`.
     When db2_fdw begins a remote transaction on a connection, it records the
     value on the `DB2ConnEntry` and calls the new ABI 1.1 hook
     `begin_transaction(branch, two_phase_commit)`, where the coordinator will
     `xa_start`. (Appended to ABI 1.1 rather than bumping to 1.2: 1.1 had not
     been pushed or released.) Foreign servers with the same `dbserver` and
     user share one cached connection; if one local transaction uses it
     through servers that disagree on the option, db2_fdw raises an ERROR.
     That is the db2_fdw half of the per-database consistency rule (prototype
     consequence 4); databases reached through *different* connections are
     for the coordinator to check, since only it maps connections to
     databases. Covered by `tc037`. Without the coordinator the option has
     no effect yet: the ≥2-writers guard that gives it meaning comes next.
     The option is deliberately not in the README yet, since it does nothing
     on its own until the guard and the XA path exist.
   - **`wrote` flag and commit guard (done).** `DB2ConnEntry.wrote` is set
     by every write path before it executes (`db2MarkWrite()` from INSERT,
     batch INSERT, UPDATE, DELETE and the direct-modify path) and cleared with `xact_level` when the
     remote transaction ends. A statement counts even if it changed no rows
     or was rolled back to a savepoint (errs on the safe side). The guard
     (`db2CheckCommitGuard()` in `source/db2Callbacks.c`) runs once per
     transaction, at the first pre-commit callback, before any connection
     commits, and counts distinct databases written
     (`db2WrittenDatabases()`: `dbserver` compared case-insensitively;
     different users count once; two different `dbserver` strings for the
     same database count twice). With ≥2 it raises `ERROR`
     (`0A000`, "cannot commit a transaction that modified data in N DB2
     databases"); the local transaction aborts and every connection rolls
     back. The hint names the reason: a server with `two_phase_commit` off,
     `db2_fdw_xa` not loaded, or (all on and loaded) two-phase commit not
     implemented yet. In Phase 1 every configuration is refused, since the
     multi-database commit is Phase 2; Phase 2 adds an ABI field through
     which the coordinator takes such transactions over. It fires without
     `db2_fdw_xa` too. `DB2_close_connections()` now refuses while any
     connection has an open remote transaction (`db2OpenTransactions()`),
     replacing the process-global `dml_in_transaction` flag (removed), which
     the direct-modify path never set. Covered by `tc042`; README
     "Modifying foreign data" documents the rule.
     Found on the way: a failed connect leaked its CLI connection handle, so
     the next `DB2_close_connections()` failed with CLI0125E (fixed in
     `db2AllocConnHdl()`); and TRUNCATE crashed for tables with column
     options and committed pending work first (KB-002, since fixed:
     `db2ExecForeignTruncate()` refuses TRUNCATE when the connection has
     `wrote` set, inside a subtransaction, and on a `two_phase_commit`
     server, and DB2 commits the truncation at once, so it never counts as
     a write; covered by `tc049`).
   - **XA branch wrapper (done, `db2_fdw_xa` 0.3.0).** The coordinator
     links the static switch `db2xa_switch_static_std` and keeps one resource
     manager (RM) per database (`dbserver` compared case-insensitively,
     `rmid` = its index) in `TopMemoryContext`. `before_connect` `xa_open`s
     each database once per backend (`DB=<dbserver>[,UID=..,PWD=..]`, the
     string zeroed afterwards), for every server, `two_phase_commit` on or
     off (prototype consequence 3). It refuses with an ERROR: `jwt_token`
     mappings, a second DB2 user on an already opened database (the
     accepted limits above), and `,` in `xa_open` values. `connected` /
     `disconnected` map connections to RMs. `begin_transaction` decides the
     RM's mode for the local transaction (keyed by the local transaction
     id): on → `xa_start` with XID `formatID` 0x44324658 ("D2FX"), `gtrid`
     `pg-<system id>-<pid>-<lxid>`, `bqual` `rm<rmid>`; connections of the
     same database must agree (ERROR otherwise), and a connection opened
     before the companion was loaded cannot become a branch (ERROR with a
     hint to `DB2_close_connections()` or `session_preload_libraries`).
     `pre_commit` of a branch: `xa_end(TMSUCCESS)` + `xa_commit(TMONEPHASE)`,
     `HANDLED` (also for further connections of the same RM); servers with
     the option off are `PASSTHROUGH` to `SQLEndTran`. `abort_branch`:
     `xa_end(TMFAIL)` + `xa_rollback` (failures are WARNINGs, the abort
     continues). Savepoints work inside a branch (db2_fdw's
     `SAVEPOINT`/`ROLLBACK TO` are plain SQL). `db2_fdw_xa_stats()` gained
     `xa_opens`, `xa_starts`, `xa_commits`, `xa_rollbacks`.
     db2_fdw side: under XA (a coordinator offering `before_connect` is
     loaded, `db2XaEnrolsConnections()`), `db2AllocConnHdl()` no longer sets
     `SQL_ATTR_CLIENT_CODEPAGE` (CLI0208E, see the prototype table); after
     connecting it compares the effective client codepage with the CCSID for
     `server_encoding` and refuses the connection on a mismatch, with a hint
     to set `DB2CODEPAGE` in the server's environment (verified with a
     `WIN1252` database under the `C` locale: codepage 819 vs 1252).
     Covered by `tc043` (commit, rollback, error, savepoint, read-only,
     `off` server alongside, guard, mode mismatch, early connection,
     reconnect); `tc037` and `tc042` now load the companion before their
     first connection or reconnect after loading it.
   - Phase 1 complete; Phase 2 below.
3. **Phase 2 — real 2PC for the ≥2-connection case (in `db2_fdw_xa`)**, using
   the prepare/commit log. Needs a soak-test procedure that kills DB2
   connectivity to one server between prepare and commit (hard to script
   against a live DB2/pg_regress; document a manual procedure, and consider
   a mock XA switch for a unit-style test).

   **Phase 2 result (done, ABI 1.2, `db2_fdw_xa` 0.4.0).** db2_fdw's commit
   guard hands a transaction that wrote to two or more databases, all
   through servers with `two_phase_commit` on, to the coordinator's new
   `prepare_transaction` hook instead of refusing it (a provider without the
   hook, or one returning `PASSTHROUGH`, still gets the ERROR). The
   coordinator implements "Durable prepare log" above: transaction id and
   synchronous commit forced, log written durably, `xa_end` + `xa_prepare`
   per database (`XA_RDONLY` needs no commit), then `xa_commit` (`TMNOFLAGS`)
   from its own `XactCallback` after the local commit, or `xa_rollback`
   after an abort. Transactions writing to one database keep the one-phase
   path. The `gtrid` now includes the backend start time
   (`pg-<system id>-<start time>-<pid>-<lxid>`), so it stays unique across
   server restarts, which prepared branches survive. `db2_fdw_xa_stats()`
   gained `xa_prepares`.
   Failure injection replaces the mock switch: the superuser setting
   `db2_fdw_xa.inject_failure` (`prepare`: the second database's prepare
   fails after the first one prepared; `commit`: after the local commit no
   branch is committed). Covered by `tc044` (commit with a local insert,
   rollback, error, injected prepare failure, one-phase case; it checks the
   log directory is empty afterwards). `tc042` lost its "coordinator loaded"
   case, which now commits.
   **Manual procedure for a branch left in doubt** (verified on PG19 with
   `inject_failure = 'commit'`, standing in for DB2 becoming unreachable
   after the local commit): each database logs a `WARNING` naming the
   prepare log; the log file stays, and so do the prepared branches. Readers
   are not blocked (they see the old values); writers to the same rows wait.
   `pg_xact_status('<xid from the log>')` shows `committed`. Committing each
   branch in a separate process with `xa_open` + `xa_recover` + `xa_commit`
   (`xaspike static_std crash2` with `XAP_DB=<database>`, run in the DB2
   instance environment of the PostgreSQL server, there `DB2INSTANCE=postgres`)
   made the values visible in both databases; then the log file was
   removed by hand. DB2's own `LIST INDOUBT TRANSACTIONS` is the equivalent
   tool on the DB2 server. Phase 3 automates this.
   Phase 3 covers both crash windows (see its result below).
4. **Phase 3 — crash recovery worker (in `db2_fdw_xa`).** Test via `pg_ctl
   stop -m immediate` (or `kill -9` of the backend) between prepare and
   commit, then verify on restart that DB2 shows the branch committed on
   both servers. This is also where `db2_fdw_xa` goes into
   `shared_preload_libraries` for the first time in the rollout — db2_fdw
   itself never needs to. Also ships the two admin-facing functions from
   "Admin intervention" below: a `db2_fdw_xa_resolve_now()` to force an
   immediate retry pass instead of waiting for the worker's normal schedule,
   and a `db2_fdw_xa_forget(gid)` heuristic override for the genuinely
   unresolvable case — both are part of this phase's scope, not an
   afterthought, since Phase 3 is what makes in-doubt branches an operational
   reality operators need tools for.

   **Phase 3 result (done, `db2_fdw_xa` 0.5.0).** Resolver, launcher and
   functions as described in Architecture item 4, plus
   `db2_fdw_xa_in_doubt()` (gtrid, local xid and its status, database,
   role, branches, when logged; superuser only, like the other two).
   `db2_fdw_xa.inject_failure` gained `abort_after_prepare` (abort after
   every branch prepared, the abort leaves them prepared) and
   `pause_after_prepare` / `pause_before_commit` (sleep 60 s there, to kill
   the backend). Covered by `tc045` (commit and rollback direction through
   `db2_fdw_xa_resolve_now()`, readers not blocked meanwhile, `forget`
   refusing anything but a gtrid, `enabled` fixed per session).
   **Crash tests (manual, PG 18 with `shared_preload_libraries =
   'db2_fdw_xa'`, `resolve_interval = 10`):**
   - Backend killed (`kill -9`, crash restart) after both databases
     prepared, before the local commit: right after the restart the
     launcher read the transaction as aborted and rolled back both
     branches; DB2 kept the old values. (The first attempt found the
     "id in the future" problem described in Architecture item 3; the
     branches of that attempt were rolled back by hand and the log removed
     with `db2_fdw_xa_forget()`.)
   - Backend killed after the local commit, before `xa_commit`: the
     launcher committed both branches; DB2 and the local insert agree.
   - Without a crash (`inject_failure = 'commit'`): the next periodic pass
     committed the branches within the interval.
   - The launcher first waited with `WaitForBackgroundWorkerShutdown()`;
     right after a crash restart its wake-up was lost once (the next pass
     came only after an unrelated SIGHUP), so it now polls the worker's
     state every second. Its SIGTERM handler is `die`, so a shutdown also
     ends that wait.
5. **Phase 4 (stretch, optional) — client-driven `PREPARE TRANSACTION`.** Once
   branches are durable via XA, reconsider today's hard error at
   `XACT_EVENT_PRE_PREPARE`: key the durable log by PostgreSQL's own GID
   instead of a private `gtrid`, so db2_fdw can participate in a transaction
   coordinated by something other than this backend's own COMMIT (e.g. a
   distributed system driving 2PC across multiple PostgreSQL nodes). Recovery
   then has to consult `pg_prepared_xacts` instead of relying on "local WAL
   commit implies commit" — materially harder, so only scope this once Phases
   0–3 are solid.

   **Phase 4 result (done, ABI 1.3, `db2_fdw_xa` 0.6.0).** It turned out
   simpler than planned: neither the GID nor `pg_prepared_xacts` is needed
   for recovery. A prepared PostgreSQL transaction keeps its transaction id,
   and `pg_xact_status()` reports it as "in progress" until `COMMIT
   PREPARED` or `ROLLBACK PREPARED` decides it ("committed" or "aborted",
   also when that happens in another session or after a restart). That is
   exactly what the Phase 3 resolver already decides by, so a prepare log
   that names the transaction id is enough.
   - db2_fdw no longer raises an error at `XACT_EVENT_PRE_PREPARE` for every
     cached connection. At the first pre-prepare callback it looks at the
     connections with an open remote transaction: those that only read are
     committed (nothing to keep); a modification through a server with
     `two_phase_commit` off, or without a coordinator offering the new ABI
     1.3 entry point `client_prepare(branches, n)`, raises `cannot prepare a
     transaction that modified data in DB2 database "…"`. Otherwise the
     coordinator prepares the written databases (also a single one) exactly
     as for a two-phase commit (WAL-logged id, prepare log, `xa_end` +
     `xa_prepare`) and leaves them prepared after the local `PREPARE
     TRANSACTION`.
   - If `PREPARE TRANSACTION` itself then fails (e.g. the GID is in use),
     the abort rolls the prepared branches back and removes the log. A crash
     between `xa_prepare` and PostgreSQL's prepare record leaves an aborted
     transaction id, so the resolver rolls the branches back; after the
     prepare record the transaction survives the crash as prepared, and the
     resolver leaves it alone.
   - Where `db2_fdw_xa` is loaded, a utility hook runs the resolver for the
     database right after `COMMIT PREPARED` / `ROLLBACK PREPARED`, which
     therefore returns only once the DB2 branches are finished (otherwise a
     WARNING). A session without the library loaded (not preloaded, none of
     its functions called) cannot do that: the branches stay prepared, and
     hold their DB2 locks, until the next periodic pass or
     `db2_fdw_xa_resolve_now()`. Preloading the library is therefore
     recommended when clients use `PREPARE TRANSACTION`.
   - `db2_fdw_xa_in_doubt()` reports such a transaction as `prepared`, with
     its GID in the new column `prepared_gid`. Its status now comes from
     `db2_fdw_xa_xact_status()`, which compares with the next transaction id
     to be assigned: the Phase 3 version compared with the snapshot's xmax
     (the oldest still running one), so every running transaction newer than
     the last completed one showed as "in the future".
   - New tc046 covers a transaction that does not use DB2, read-only DB2
     access (through servers with `two_phase_commit` on and off), two
     databases with `COMMIT PREPARED`, one database with `ROLLBACK
     PREPARED`, a failing `PREPARE TRANSACTION` (GID in use), the refusal
     with `two_phase_commit` off, and `COMMIT PREPARED` in a session without
     the library followed by `db2_fdw_xa_resolve_now()`. It needs
     `max_prepared_transactions` > 0. Crash tests on PG19, by hand: backend
     killed in `PREPARE TRANSACTION` after `xa_prepare` (paused through
     `db2_fdw_xa.inject_failure = 'pause_after_prepare'`): after the crash
     restart the log read as aborted and `resolve_now` rolled both databases
     back; crash restart with a prepared transaction: it was recovered as
     prepared, `resolve_now` left it alone, `COMMIT PREPARED` committed both
     databases.

## Cross-FDW coordination (e.g. db2_fdw + oracle_fdw) — out of scope for this repo alone

Everything above coordinates connections *within db2_fdw*. It does not help a
transaction that writes through db2_fdw **and** a separately-maintained FDW
such as `oracle_fdw` in the same transaction — that scenario needs PostgreSQL
itself to act as the XA coordinator, and that capability does not exist, and
cannot be added from this repo alone.

**Verified against this system's actual PG19 headers** (not just recollection
of mailing-list history):

- `foreign/fdwapi.h`'s `FdwRoutine` has **no** Prepare/Commit/Rollback/
  Transaction-related callback of any kind — grepping it for those terms
  returns nothing.
- `access/twophase_rmgr.h` still defines `TWOPHASE_RM_MAX_ID` as a **fixed,
  compile-time array of exactly 5 entries** (`END`, `LOCK`, `PGSTAT`,
  `MULTIXACT`, `PREDICATELOCK`), unchanged from PG18. There is no slot an out-of-core extension —
  db2_fdw, oracle_fdw, or anything else — can register into.

So core has no shared vocabulary today for two independent FDWs to enlist in
one transaction. What would be required to create one:

1. **A new, generic `FdwRoutine` callback set (core change).** Something like
   `GetPrepareId`, `PrepareForeignTransaction(server, usermapping, gid)`,
   `CommitForeignTransaction`, `RollbackForeignTransaction`,
   `ForgetForeignTransaction`, plus resolver-facing
   `ResolveForeignTransactions`/`IsForeignTransactionResolved`. This is the
   shape of the "global/foreign transaction manager" (`fdwxact`) patch series
   proposed on `-hackers` by Masahiko Sawada, Ashutosh Bapat and others
   roughly 2018–2021; it stalled and never merged.
2. **A durable, generic transaction-participant registry in core** — the
   FDW-agnostic analogue of `pg_prepared_xacts`, tracking which (foreign
   server, user mapping) pairs registered as writers in the current local
   transaction, WAL-logged so crash recovery can find in-doubt foreign
   branches (surfaced as something like a `pg_foreign_xacts` view).
3. **A GID scheme that survives translation across resource managers.** Core
   hands each participant one opaque id; each FDW then maps it into whatever
   its remote side needs — db2_fdw into an XA `XID` (gtrid/bqual) via the
   `db2xa_switch_static_std` struct confirmed working above, oracle_fdw into
   Oracle's own XA switch (OCI exposes one, `xaosw`, in `libclntsh.so` — same
   shape of problem, different library and GID rules), postgres_fdw into a
   remote's *native* `PREPARE TRANSACTION`/`COMMIT PREPARED` with the GID as
   plain text. Three different remote addressing schemes behind one
   core-issued id.
4. **Ordinary `COMMIT` becomes implicitly two-phase whenever ≥2 XA-capable
   FDWs participated** — not just an explicit client `PREPARE TRANSACTION`.
   Pre-commit calls `PrepareForeignTransaction` on every participant; only
   once all succeed does core write the local commit WAL record (the actual
   commit point); post-commit calls `CommitForeignTransaction` on each. Same
   "local WAL commit is the tiebreaker" shape as the db2_fdw-only design
   above, lifted to a place that can see participants from *any* FDW.
5. **A resolver background worker, plus a policy decision on blocking:** does
   the client's `COMMIT` wait for phase 2 against both DB2 and Oracle before
   returning, or return once local commit + all prepares are durable, with a
   worker finishing phase 2 asynchronously (better latency, but another
   session can briefly see the transaction as committed while the Oracle-side
   effect isn't visible yet)? This exact question is what stalled the
   original core patch.

**Why this can't be done unilaterally from db2_fdw:** oracle_fdw is Laurenz
Albe's independent project, not part of this repo. Even a flawless db2_fdw
implementation of items 1–5 only gets "all DB2 connections in this
transaction are atomic" — it says nothing about Oracle, and there is no
visibility from db2_fdw's `XactCallback` into oracle_fdw's connections or vice
versa. The realistic options:

- **Contribute `fdwxact` upstream.** The only path to a real, standard
  mechanism any FDW can implement once and interoperate through — a
  multi-year PostgreSQL core project with unresolved design contention
  (see point 5), not something scoped to this codebase.
- **A private, non-core convention:** a small shared coordinator (its own
  extension/library) that a patched db2_fdw *and* a patched oracle_fdw both
  explicitly call into at connection-open and commit time — reinventing
  pieces of 1–5 outside core, buildable without waiting on PostgreSQL, but
  requiring bilateral agreement with oracle_fdw's maintainer (or a fork) to
  add matching calls on the Oracle side. The `db2_fdw_xa` companion
  extension (see "Packaging: optional companion extension" above) is,
  mechanically, exactly this shape — an independently-loaded coordinator
  found via `find_rendezvous_variable` rather than a compile-time
  dependency. If it's ever worth pursuing this option for real, the groundwork
  (rendezvous-based handoff, a generic-rather-than-DB2-specific struct) is
  the same regardless of whether oracle_fdw ever adopts it; that's why Phase
  0 above calls out the generic-vs-DB2-specific naming decision explicitly.
- **Two independent islands** — db2_fdw's own coordinator (this document)
  plus a separate, hypothetical oracle_fdw-only one — gives atomicity
  *within* each FDW's own connections but explicitly **not** across the
  db2/oracle boundary. This is the status quo direction and does **not**
  solve the db2+oracle-in-one-transaction scenario.

**Recommendation:** treat cross-FDW (db2_fdw + oracle_fdw) coordination as out
of scope for this repository. If it becomes a real requirement, the honest
next step is opening a conversation with oracle_fdw's maintainer about a
shared private convention, rather than building something in isolation that
Oracle-side code structurally cannot see.

## Admin intervention: the commit/rollback asymmetry and stuck branches

An admin will eventually need to break out of a transaction that's stuck
mid-2PC — a hung `xa_prepare`/`xa_commit`, a DB2 outage, a genuine
split-brain. The instinct "prefer rollback, it's the safer option" is correct
for *most* software, but 2PC has a hard asymmetry that overrides it past a
certain point, and the available tools differ completely depending on which
side of that point the stuck branch is on.

**The asymmetry.** There is exactly one moment that decides which recoveries
are still available: whether PostgreSQL has already written its own local
commit WAL record.
- **Before that moment** (still in `PRE_COMMIT`, still preparing branches):
  aborting and rolling back every prepared branch is free and always safe —
  this is already the default behavior on any `xa_prepare` failure (see
  Architecture § Durable prepare log). Nothing new is needed here; this is
  exactly the "prefer rollback" instinct, and it's correct for this half of
  the timeline.
- **After that moment**: the *only* correct terminal state for every
  participating branch is commit. Rolling one back instead would mean the
  local database says "committed" while DB2 says "never happened" — the
  exact cross-database inconsistency this whole feature exists to prevent.
  This isn't a conservative policy choice; it's what "atomic across two
  databases" means. "Roll back as much as possible" simply has no correct
  answer on this side of the line — the system has already told every other
  session the transaction happened.

**Why commit ordering (local last) is fixed, not a tunable.** It's tempting
to ask whether committing remote branches *before* the local commit —
instead of after — would reduce the in-doubt/blocking window. It wouldn't,
and it would make failures strictly worse:
- The reason 2PC has an in-doubt window at all is structural: only one write
  in the whole system can ever be truly atomic, so every other participant
  must reach a durable "prepared" state before that one write happens, and
  match it afterward. Whichever side goes last is, by definition, the
  tie-breaker. Committing DB2 first doesn't remove the need for a
  tie-breaker, it just hands that role to DB2 instead of Postgres — a hang
  or crash between DB2's commit and the local WAL commit is exactly as
  blocking as one between prepare and commit is today, just mirrored.
- It's worse for us specifically because Postgres's WAL commit is the one
  operation in this whole design that comes with a fully solved,
  crash-recoverable durability story for free (it's why the durable prepare
  log + recovery worker in Architecture § Durable prepare log always have a
  deterministic outcome to finish). If DB2 committed first and the local WAL
  commit then failed or the backend crashed before landing, there would be
  nothing to recover from on restart — Postgres never decided to commit, so
  the transaction looks like it never happened locally while DB2 already
  applied it, with no log entry pointing at the problem. That's a strictly
  worse, invisible failure mode compared to today's design, where every
  failure after the log is written is eventually resolvable.
- Split-brain specifically isn't a sequencing question at all — it comes
  from DB2's own indoubt-transaction timeout/heuristics unilaterally
  resolving a long-prepared branch, or from a network partition (which is
  exactly why "Admin intervention" above points at DB2's own `RESOLVE
  INDOUBT TRANSACTIONS` as the real tool for that case). Neither depends on
  which side we call last.
- (Protocols that do address 2PC's inherent blocking property — three-phase
  commit, Paxos/Raft-based commit — trade it for materially more round
  trips and stronger assumptions than XA offers, and DB2's interface doesn't
  support anything beyond standard two-phase XA regardless, so they aren't
  an avenue open to us here.)

**Why a strict connection-close guard doesn't cost you an escape hatch.**
`rootenvEntry` and the whole connection cache are per-backend, private
memory — `DB2_close_connections()` can only ever affect the session that
calls it, never a *different*, stuck session. So it was never a viable tool
for admin intervention in someone else's hung backend in the first place;
the real tool for that is `pg_terminate_backend()` (or an OS-level kill),
which PostgreSQL already provides, entirely independent of how strict our
guard is. Making the guard strict (per the connection-lifecycle resolution
above) only removes a way for a session to corrupt *its own* bookkeeping —
it doesn't remove or weaken anyone's ability to kill a hung session from
outside. There's no real trade-off to weigh here.

**What the actual tools are, mapped to before/after the commit point:**
- **Stuck before local commit** (hung in `xa_prepare`, DB2 unreachable
  during prepare): `pg_terminate_backend()` kills the backend before it ever
  reaches local commit, so no branch was ever obligated to commit —
  effectively a rollback, and already correct today with no new code.
- **Stuck after local commit, in-doubt** (branch prepared, phase-2
  `xa_commit` failed or DB2 became unreachable before it could run): still
  only one correct outcome — commit — so the tools are about forcing
  resolution *sooner*, not choosing a different outcome.
  `db2_fdw_xa_resolve_now()` (Phase 3) triggers an immediate retry pass
  against the durable log instead of waiting for the recovery worker's
  normal schedule.
- **Genuinely unresolvable** (the DB2 database itself is gone — restored
  from an older backup, dropped, migrated away — so `xa_recover` will never
  find that branch again): the one case with no correct automatic answer.
  The honest tool is not a rollback button but an explicit, loudly-logged
  override, `db2_fdw_xa_forget(gid)` (Phase 3), that removes the durable log
  entry *without* claiming to have committed or rolled back anything on the
  DB2 side — it's the admin declaring "I've reconciled this by hand outside
  the protocol, stop tracking it," accepting the risk of inconsistency as a
  documented, deliberate trade-off rather than the system silently guessing
  rollback on their behalf. DB2 itself has an equivalent last-resort tool at
  its own layer (`RESOLVE INDOUBT TRANSACTIONS`) for the same scenario.

## Open questions to settle before coding

- ~~Does the XA switch ship with the DB2 client actually in use?~~ **Resolved**
  — verified present and functional in `libdb2.so` on the DB2 12.1.3 client
  used in this environment (see above). It was previously also verified on
  DB2 11.5, so it has survived a major-version change. Still worth a one-time
  check against whatever thin-client package CI ultimately uses (e.g. the
  IBM Data Server Driver / `clidriver`), since that packaging has in the past
  been thinner than a full client install. There is no reason to expect the
  XA switch to be missing there, but the same `nm -S` size check (128 bytes
  for `db2xa_switch_static_std`) should be repeated so the struct layout is
  confirmed too.
- ~~Behavior at `two_phase_commit=off` with ≥2 connections?~~ **Resolved:
  error, don't silently fall back.** When the coordinator (item 1 above)
  finds ≥2 connections that *wrote* in one transaction (not merely ≥2 with
  an open remote transaction — see "Read-only branches" below) and
  `two_phase_commit=off` on any of the servers involved, it raises
  `ERROR` (e.g. `errcode(ERRCODE_FDW_UNABLE_TO_CREATE_EXECUTION)`,
  "transaction spans multiple DB2 connections; enable two_phase_commit on
  every db2_fdw server involved to commit it safely") instead of falling back
  to today's independent-commit-per-connection behavior. Rationale: silently
  keeping the known inconsistency window as a "default" would make the unsafe
  path the one every existing install ends up on with zero visibility into
  the risk. Failing loudly forces the operator to explicitly opt every
  involved server into `two_phase_commit=on` (Phase 1) before such a
  transaction can commit at all — properly configured and administered beats
  a silent assumption. This also means Phase 1 must ship the GUC/option and
  this guard *together*: there should never be a released state where ≥2
  connections silently commit independently without the operator having
  chosen that. **Confirmed by the maintainer on 2026-12-15**, accepting the
  visible behavior change; until the connection cache fix (`889a0ac`) such
  transactions crashed at COMMIT anyway. Per the prototype results, the unit
  counted is databases written, not connections.
- ~~Connection lifecycle vs. in-flight branches?~~ **Resolved as two concrete
  fixes.** Checked against the code: `db2CloseConnections()`
  (`source/db2CloseConnections.c:51,105`) calls `SQLDisconnect` and then
  `free()`s the `DB2ConnEntry` itself — genuine deallocation, not a soft
  close — and the only thing preventing `DB2_close_connections()` (the
  SQL-callable wrapper) from doing this mid-transaction is the existing
  `dml_in_transaction` guard (`source/db2_fdw.c:370`), which is process-global
  (not per-connection) and isn't even set by the direct-modify write path
  (`db2BeginDirectModify.c`/`db2IterateDirectModify.c`) — so this gap exists
  independent of 2PC and is worth fixing regardless.
  1. **Guard fix:** `DB2_close_connections()` must refuse to close any
     connection with `xact_level > 0` (still open) or the new `wrote`/XA-
     enrolled state set (item 1 under Architecture), checked per connection
     — not the global, incomplete `dml_in_transaction` flag. This closes the
     use-after-free / silently-abandoned-branch risk from freeing a
     `DB2ConnEntry` the coordinator or its bookkeeping still references.
  2. **State-reset audit:** because db2_fdw already caches a `DB2ConnEntry`
     across many separate PostgreSQL transactions in one backend (by design
     — DB2 sessions are expensive to establish), and a connection pooler
     handing the same backend to different clients just makes this happen
     across more unrelated work, every new per-connection 2PC field
     (`wrote`, any "currently prepared"/"currently XA-enrolled" state) must
     be reset on *every* path that ends a transaction on that connection —
     normal commit, normal abort, and any error path inside the coordinator's
     own prepare/commit logic — so a later, unrelated transaction reusing the
     same cached connection never inherits stale state from a previous one.

  This does **not** resolve what happens when a connection is stuck/
  unreachable mid-2PC (a hung `xa_prepare`/`xa_commit`, a split-brain DB2
  outage) — that is a distinct question about admin intervention and the
  commit/rollback asymmetry inherent to 2PC, tracked separately below.
- ~~Background worker footprint?~~ **Resolved by the packaging split** —
  the `shared_preload_libraries` requirement and the worker itself live
  entirely in the optional `db2_fdw_xa` extension (Phase 3), so it's a cost
  only operators who install that extension take on; db2_fdw proper never
  needs it. Still open *within* `db2_fdw_xa`: a permanent
  `BgWorkerStart_PostmasterStart` worker vs. `RegisterDynamicBackgroundWorker`
  registered on demand (avoids requiring a server restart to enable, at the
  cost of not being guaranteed running immediately after a crash until
  something triggers it).
- ~~Rendezvous struct versioning policy?~~ **Resolved: a self-describing
  struct, checked by size, not just by version number.** The struct behind
  the rendezvous variable (owned by db2_fdw's own headers — see below —
  since db2_fdw has to exist independent of whether `db2_fdw_xa` is ever
  built) starts with a fixed, permanent header:

  ```c
  #define DB2_FDW_XA_ABI_MAGIC  0x44325841u   /* 'D2XA' */
  #define DB2_FDW_XA_ABI_MAJOR  1             /* bump on ANY incompatible change */
  #define DB2_FDW_XA_ABI_MINOR  0             /* bump on additive-only change */

  typedef struct DB2FdwXaAbi {
      uint32   magic;        /* == DB2_FDW_XA_ABI_MAGIC, else: not our struct */
      uint32   struct_size;  /* sizeof(*this) as built by the PROVIDER (db2_fdw_xa) */
      uint16   abi_major;    /* bumped only on a breaking change */
      uint16   abi_minor;    /* bumped on backward-compatible additions */
      /* --- major 1, minor 0 fields: fixed forever within major 1 --- */
      void (*register_branch)(void *conn_handle, ...);
      void (*commit_all)(...);
      /* later minors append new fields *here*, never earlier */
  } DB2FdwXaAbi;
  ```

  db2_fdw's lookup checks, in order: (1) `magic` matches — else not our
  struct, ignore; (2) `abi_major` matches exactly what this db2_fdw build was
  compiled against — else refuse regardless of size, since a major bump can
  mean a field was *repurposed*, not just added; (3) `struct_size >=
  DB2_FDW_XA_ABI_MIN_SIZE`, where `DB2_FDW_XA_ABI_MIN_SIZE` is computed at
  db2_fdw's own compile time as `offsetof(DB2FdwXaAbi, <last field this
  build actually calls>) + sizeof(that field)`. This third check, not the
  minor number, is what actually prevents an out-of-bounds read — the minor
  number is only for diagnostics. Net effect: a newer `db2_fdw_xa` (bigger
  struct, more trailing fields) is silently forward-compatible; an older or
  mismatched one (struct too small) is detected and cleanly disables XA
  support — same behavior as the companion not being installed at all —
  instead of reading past the end of a shorter struct. Any failed check
  falls back to "as if `db2_fdw_xa` weren't installed" (i.e. `ERROR` if
  `two_phase_commit=on` and ≥2 writing connections, unchanged behavior
  otherwise), never a silent misinterpretation.

  Maintenance policy for `db2_fdw_xa`: minor-only changes may *append* new
  fields (including new optional function pointers — callers must check
  `struct_size` covers the field, and still treat a `NULL` value as "not
  implemented" even when it's present) and must never reorder, retype, or
  change the meaning of an existing field. Anything else requires bumping
  `abi_major`. No explicit reserved-padding is needed — the `struct_size`
  mechanism already accommodates growth. This scheme only works if both
  binaries compile against a byte-identical copy of this one header, so it
  should have exactly one owner (db2_fdw's `include/`) with `db2_fdw_xa`'s
  build referencing it directly rather than vendoring a copy that could
  drift.
- ~~Read-only branches?~~ **Resolved by checking the code: `xact_level` is
  already set for read-only connections, so it cannot be used to decide 2PC
  participation.** `db2GetSession()` (`source/db2GetSession.c:44-46`) sets
  `xact_level = 1` unconditionally the first time a connection is obtained,
  and `db2BeginForeignScan.c` calls it for plain read-only `SELECT`s exactly
  like the write paths do — so `xact_level > 0` means "has an open remote
  transaction," not "wrote something." Using it directly, as earlier drafts
  of this document did, would have made two ordinary read-only cross-server
  `SELECT`s look like 2 writing participants and either `ERROR` or trigger
  full 2PC for a transaction with nothing to protect. The existing
  `dml_in_transaction` flag doesn't fix this either: it's process-global
  (not per-connection) and isn't set by the direct-modify path
  (`db2BeginDirectModify.c`/`db2IterateDirectModify.c`) at all. Fix adopted
  in the Architecture section above: a new per-connection `wrote` flag on
  `DB2ConnEntry`, set at every real write site, is what the coordinator
  counts — read-only connections never enter the XA path at all (not even
  via an `xa_prepare` that comes back `XA_RDONLY`), so they cost nothing
  extra regardless of how many DB2 servers a transaction reads from.
