# db2_fdw_xa

`db2_fdw_xa` is the optional companion extension of
[db2_fdw](../README.md). It lets one PostgreSQL transaction modify data in
several DB2 databases and commit them atomically, with XA two-phase commit.

Without it, db2_fdw refuses to commit a transaction that modified data in
two or more DB2 databases (`cannot commit a transaction that modified data
in 2 DB2 databases`), because committing the databases one after the other
could leave one committed and the other rolled back.  With `db2_fdw_xa`
loaded and the foreign servers involved set to `two_phase_commit 'on'`, such
a transaction is prepared in every DB2 database first and committed only
when all of them are prepared.  It also makes `PREPARE TRANSACTION` /
`COMMIT PREPARED` work for transactions that modified DB2 data.

db2_fdw works without it.  A source build (`make`, `make install`) builds
and installs it together with db2_fdw, but it stays inactive until it is
created and loaded in PostgreSQL (see [section 4](#4-setting-it-up-in-postgresql));
the RPM packages it separately.  The design, including its
limits, is described in [DISTRIBUTED_TRANSACTIONS.md](../DISTRIBUTED_TRANSACTIONS.md).

Contents:

1. [Versioning](#1-versioning)
2. [Requirements](#2-requirements)
3. [Building and installing from source](#3-building-and-installing-from-source)
4. [Setting it up in PostgreSQL](#4-setting-it-up-in-postgresql)
5. [Using it](#5-using-it)
6. [Transactions left in doubt](#6-transactions-left-in-doubt)
7. [Building RPM packages](#7-building-rpm-packages)
8. [Upgrading and removing](#8-upgrading-and-removing)
9. [Testing](#9-testing)

## 1. Versioning

`db2_fdw_xa` is released together with db2_fdw and always carries the same
version number (since 19.0.0).  The two are tightly integrated: **install and
use both with the identical version.**  The version follows db2_fdw's scheme:

- **major:** the highest PostgreSQL version supported,
- **minor:** increases with breaking or functional changes,
- **fix level:** increases with fixes and minor functional adjustments.

The build enforces this: `db2_fdw_xa/Makefile` stops with
`db2_fdw_xa.control has version X, db2_fdw.control Y: they must be equal`
when the two control files differ.  The RPM `postgresql<v>-db2_fdw_xa`
requires `postgresql<v>-db2_fdw` of exactly the same version and release.

Versions 0.1.0 to 0.6.0 were development versions; their SQL scripts are kept
so that existing installations can be upgraded (see
[Upgrading and removing](#8-upgrading-and-removing)).

## 2. Requirements

- db2_fdw of the same version, installed and working (`CREATE EXTENSION
  db2_fdw`).  `db2_fdw_xa` is built from the same source tree and needs the
  same build environment: PostgreSQL 14 or later with its development
  files (PGXS), a C compiler, and the DB2 client headers and libraries
  under `$DB2_HOME`.
- **Client codepage:** once `db2_fdw_xa` is loaded in a session, DB2 no
  longer lets db2_fdw set the client codepage per connection; it is taken
  from the environment of the PostgreSQL server (its locale, or the
  `DB2CODEPAGE` environment variable) and must match PostgreSQL's
  `server_encoding`, otherwise db2_fdw refuses to connect.  For a `UTF8`
  database set `DB2CODEPAGE=1208` in the server's environment (for example
  in the systemd unit, next to the other DB2 variables).
- **User mappings with `user`/`password`:** `jwt_token` user mappings are
  not supported while `db2_fdw_xa` is loaded.
- **One DB2 user per DB2 database and session:** a session can open each DB2
  database for XA with one DB2 user only.
- **Background workers:** resolving transactions left in doubt starts a
  background worker per PostgreSQL database (plus a launcher when the
  library is preloaded); keep `max_worker_processes` high enough.
- **`PREPARE TRANSACTION`** additionally needs `max_prepared_transactions`
  > 0 (server restart required).

## 3. Building and installing from source

`db2_fdw_xa` is built and installed together with db2_fdw (see the
[Installation section of the db2_fdw README](../README.md#6-installation)).
In the top-level directory of the source tree:

```sh
export DB2_HOME=/path/to/sqllib      # DB2 client installation
export PG_CONFIG=/usr/pgsql-19/bin/pg_config

make                 # builds db2_fdw and db2_fdw_xa
sudo PG_CONFIG=$PG_CONFIG make install
```

The top-level targets:

| Target | db2_fdw | db2_fdw_xa |
|---|---|---|
| `all` (default), `install`, `uninstall`, `clean` | yes | yes |
| `fdw`, `install-fdw`, `uninstall-fdw`, `clean-fdw` | yes | no |
| `xa`, `install-xa`, `uninstall-xa`, `clean-xa` | no | yes |

`WITH_XA=no` on the command line also leaves `db2_fdw_xa` out of the
standard targets.  All of them pass `PG_CONFIG` on to `db2_fdw_xa/`.  Calling
the subdirectory directly works as well:

```sh
make -C db2_fdw_xa clean all
sudo PG_CONFIG=$PG_CONFIG make -C db2_fdw_xa install
```

Pass `PG_CONFIG` explicitly to `sudo`: `sudo` does not keep exported
environment variables, and without it `make` uses whatever `pg_config` is
in root's `PATH` (or fails).

The installation copies `db2_fdw_xa.so` (and its LLVM bitcode, if
PostgreSQL was built with JIT support) into PostgreSQL's library directory,
and `db2_fdw_xa.control` and the SQL scripts into its extension directory.

A PGXN installation (`pgxn install db2_fdw`) runs the top-level `make` and
`make install`, so it installs `db2_fdw_xa` as well.

## 4. Setting it up in PostgreSQL

### Create the extension

In every database that uses it, as superuser:

```sql
CREATE EXTENSION db2_fdw;      -- if not done yet
CREATE EXTENSION db2_fdw_xa;
```

### Load the library

`CREATE EXTENSION` alone does not load the library into other sessions.  A
session uses `db2_fdw_xa` only once it has loaded the library, and that must
happen **before the session's first DB2 connection**: a connection opened
before cannot take part in two-phase commit (close it with
`SELECT DB2_close_connections();` and retry).  Choose one of:

- **`shared_preload_libraries` (recommended):**

  ```
  shared_preload_libraries = 'db2_fdw_xa'      # in postgresql.conf, restart required
  ```

  This is the only way to get automatic resolution of transactions left in
  doubt (see [section 6](#6-transactions-left-in-doubt)), at server start and
  every `db2_fdw_xa.resolve_interval` seconds.  It loads `db2_fdw_xa` into
  every session; turn it off where it is not used:

  ```sql
  ALTER DATABASE otherdb SET db2_fdw_xa.enabled = off;
  ```

- **`session_preload_libraries`** (for example per database:
  `ALTER DATABASE mydb SET session_preload_libraries = 'db2_fdw_xa'`), or
  `LOAD 'db2_fdw_xa'` at the start of a session.  Transactions left in doubt
  are then resolved only when you call `db2_fdw_xa_resolve_now()`.

### Settings

| Setting | Default | Meaning |
|---|---|---|
| `db2_fdw_xa.enabled` | `on` | When `off`, the session does not open DB2 databases for XA and refuses foreign servers with `two_phase_commit 'on'`. Fixed at session start; set it per database or role (`ALTER DATABASE`/`ALTER ROLE ... SET`). |
| `db2_fdw_xa.resolve_interval` | `60s` | Seconds between two passes of the in-doubt resolver (1 to 86400). Only used with `db2_fdw_xa` in `shared_preload_libraries`; reloadable. |

`db2_fdw_xa.inject_failure` exists for the regression tests only; leave it
empty.

## 5. Using it

Set the db2_fdw server option `two_phase_commit` on every foreign server
whose DB2 data should be committed with two-phase commit:

```sql
ALTER SERVER sample  OPTIONS (ADD two_phase_commit 'on');
ALTER SERVER sample2 OPTIONS (ADD two_phase_commit 'on');
```

A transaction that modifies data in several DB2 databases is then committed
with two-phase commit, provided **every** server it modified data through has
the option on and the session has `db2_fdw_xa` loaded; otherwise db2_fdw
refuses the commit and says which of the two is missing.  Transactions that
modify only one DB2 database are committed in one phase, as before.

```sql
BEGIN;
UPDATE sample_emp  SET salary = salary * 1.02 WHERE workdept = 'D11';
INSERT INTO sample2_log VALUES (current_timestamp, 'raise D11');
COMMIT;        -- both DB2 databases commit, or neither does
```

`PREPARE TRANSACTION` also works for a transaction that modified DB2 data,
when every server it modified data through has `two_phase_commit 'on'`.  The
DB2 data stays prepared until `COMMIT PREPARED` or `ROLLBACK PREPARED`.

On a server with `two_phase_commit 'on'`, `TRUNCATE` is refused (DB2's
`TRUNCATE ... IMMEDIATE` would commit outside the transaction); use
`DELETE FROM` instead.

`db2_fdw_xa_stats()` returns per-session counters of the coordinator's
calls (for example `two_phase_begins`, `xa_prepares`, `xa_commits`), and
`db2_fdw_xa_reset_stats()` resets them; they are useful to check that a
session really commits through `db2_fdw_xa`.

## 6. Transactions left in doubt

If the server crashes or a DB2 connection is lost between the two phases,
the DB2 data stays prepared.  `db2_fdw_xa` writes a log file for every
two-phase commit into `$PGDATA/pg_db2_fdw_xact` before preparing, and a
resolver later commits or rolls back the prepared DB2 data the way the
PostgreSQL transaction ended.  The resolver takes the DB2 password from the
user mapping of a db2_fdw server for that database, so keep the user
mappings in place until nothing is left in doubt.

These functions are restricted to superusers (`EXECUTE` is revoked from
`PUBLIC`):

| Function | Purpose |
|---|---|
| `db2_fdw_xa_in_doubt()` | Lists the transactions whose DB2 data may still be prepared, with the outcome of the PostgreSQL transaction (`committed`, `aborted`, `in progress`, `prepared` for a `PREPARE TRANSACTION` waiting for `COMMIT PREPARED`; `in the future` or NULL when it cannot be told). |
| `db2_fdw_xa_resolve_now()` | Resolves the logs now (one background worker per database) and returns the number left. Needs no `shared_preload_libraries`. |
| `db2_fdw_xa_forget(gtrid)` | Removes a log **without** resolving its DB2 data. A manual override: resolve the branches in DB2 yourself first. |
| `db2_fdw_xa_prepare_logs()` | The raw content of the log files. |

```sql
SELECT gtrid, status, database, branches FROM db2_fdw_xa_in_doubt();
SELECT db2_fdw_xa_resolve_now();
```

With `db2_fdw_xa` in `shared_preload_libraries` this happens automatically
at server start and every `db2_fdw_xa.resolve_interval` seconds.  A log whose
outcome cannot be decided is kept and reported with a `WARNING` in the server
log.

## 7. Building RPM packages

`db2_fdw_xa` is packaged as the subpackage `postgresql<v>-db2_fdw_xa` of
[`db2_fdw.spec`](../db2_fdw.spec): one `rpmbuild` produces both

- `postgresql<v>-db2_fdw-<version>-1.<dist>.x86_64.rpm`
- `postgresql<v>-db2_fdw_xa-<version>-1.<dist>.x86_64.rpm`

The spec needs the macros `pgversion` (PostgreSQL major version) and
`fdw_version` (the release, for example `19.1.0`), and expects the source
tree at `/host` (its `%install` runs `make` and `make install` there, which
cover both extensions).

### In the builder container (as in CI)

The `builder` service in [`docker-compose.yml`](../docker-compose.yml)
(Rocky Linux 9 with the PGDG packages and the DB2 client) mounts the source
tree at `/host` and runs
[`docker/builder/scripts/build_rpm.sh`](../docker/builder/scripts/build_rpm.sh),
which takes the version from the latest git tag and copies both RPMs into
`rpms/`:

```sh
mkdir -p rpms && chmod 777 rpms
PGVERSION=19 docker-compose build builder
PGVERSION=19 docker-compose up builder --exit-code-from builder
ls rpms/
```

Repeat with `PGVERSION=14` ... `18` for the other PostgreSQL versions.

### With rpmbuild on the build host

On an RPM-based host with the build requirements of the spec (`make`,
`gcc`, `clang`, `llvm-devel`, `postgresql<v>-devel`, `rpm-build`) and
`DB2_HOME` set:

```sh
sudo ln -s "$PWD" /host          # the spec builds in /host
PATH=/usr/pgsql-19/bin:$PATH rpmbuild -bb \
     --define "pgversion 19" --define "fdw_version 19.1.0" db2_fdw.spec
ls ~/rpmbuild/RPMS/x86_64/
```

The top-level `make rpms` target does the same and additionally signs the
packages and uploads them; it needs the maintainer's signing setup.

### Installing the RPMs

```sh
sudo dnf install ./postgresql19-db2_fdw-19.1.0-1.el9.x86_64.rpm \
                 ./postgresql19-db2_fdw_xa-19.1.0-1.el9.x86_64.rpm
```

Then continue with [section 4](#4-setting-it-up-in-postgresql).  The
packages do not declare a dependency on the DB2 client libraries; the DB2
client must be installed and its environment set for the PostgreSQL server,
as for db2_fdw.

## 8. Upgrading and removing

After installing a new version (of both db2_fdw and `db2_fdw_xa`), update the
extensions in every database that has them, and restart the server if
`db2_fdw_xa` is in `shared_preload_libraries`:

```sql
ALTER EXTENSION db2_fdw UPDATE;
ALTER EXTENSION db2_fdw_xa UPDATE;
```

This also upgrades the development versions 0.1.0 to 0.6.0 to the current
release.

To remove `db2_fdw_xa`, first make sure `db2_fdw_xa_in_doubt()` returns no
rows, then turn `two_phase_commit` off on the foreign servers, remove it from
`shared_preload_libraries` / `session_preload_libraries`, and run
`DROP EXTENSION db2_fdw_xa;` in every database.  Remove the files with
`sudo PG_CONFIG=$PG_CONFIG make uninstall-xa` (or by removing the RPM
`postgresql<v>-db2_fdw_xa`).

## 9. Testing

The db2_fdw regression suite covers `db2_fdw_xa` in testcases tc036, tc037
and tc043 to tc046 (see the "Running the regression tests" section of the
[db2_fdw README](../README.md)).  They need `db2_fdw_xa` installed, a
matching client codepage and a free background worker slot; tc046 also needs
`max_prepared_transactions` > 0.  When a prerequisite is missing, these
testcases are skipped with a `SKIPPED:` line, and the rest of the suite still
runs.
