# DB2 test data for the regression tests

db2_fdw's regression tests expect more in the DB2 `SAMPLE` database than
`db2sampl` creates. The files here add it to a standard `SAMPLE` database.

## What is added

- **Tablespace** `SM2ACCT` (`ddl/01_tablespace.sql`).
- **Tables, constraints, indexes and views** (`ddl/02_objects.sql`):
  - schema `DB2INST1`: 23 tables, for example `NUMERICTYPES`, `TIMETYPES`,
    `BINTYPES`, `CLOBUTF16`, `DATAXML`, `TBCFILEENTRY`, `COLDESCTEST`,
    `TEST_HIDDEN`, `EMPLOYEE_EMPTY` and the DB2 audit tables, plus 4 views;
  - schema `AWST`: 4 tables and 4 views;
  - schemas `FDWCASE`, `fdwcase`, `FdwCase` and `FDWUNIQ`, which test
    identifier case.
- **Database authorities** for the user the tests connect as
  (`ddl/03_grants.sql`, default `DB2APP`).
- **Data** (`data/*.sql`, INSERT statements, loaded in file name order):
  the rows of the new tables, and 2 extra rows in `DB2INST1.EMPLOYEE` and
  1 in `DB2INST1.EMP_RESUME`.
- **After the data** (`ddl/04_after_data.sql`): the identity column of
  `TBCFILEENTRY` continues after the loaded IDs.

## Prerequisites

- A `SAMPLE` database created with `db2sampl` by the instance owner
  `db2inst1`, so that its objects are in schema `DB2INST1`.
- The DB2 command line processor, set up with `. ~/sqllib/db2profile`.
- A user with SYSCTRL (tablespace), DBADM and SECADM (grants, the views on
  the audit table functions). The database creator, normally the instance
  owner, has all of them.
- The operating system user the tests connect as (default `db2app`).

## Usage

On the DB2 server, as the instance owner:

```sh
. ~/sqllib/db2profile
./rebuild_sample.sh
```

Options:

- `-d database`: database alias (default `SAMPLE`).
- `-u user`: connect as this user. The password is read from the
  environment variable `DB2_PASSWORD`, otherwise the DB2 command line
  prompts for it.
- `-a test_user`: the user the tests connect as (default `DB2APP`).
  `-a ""` skips the grants.
- `-S`: skip `RUNSTATS`.

With DB2 in a container (IBM's `icr.io/db2_community/db2` image), copy the
folder into the container and run the script there as the instance owner,
here with podman and a container named `db2`:

```sh
podman cp test/db2 db2:/tmp/db2_fdw_sample
podman exec db2 chmod -R a+rX /tmp/db2_fdw_sample
podman exec db2 su - db2inst1 -c /tmp/db2_fdw_sample/rebuild_sample.sh
```

The script refuses a database that is not a standard `SAMPLE` database or
that has been enriched already. It stops at the first error. At the end it
checks the row count of every table it loaded.

## Not covered

- The second database `SAMPLE1` that some tests use.
- Changes to the rows of the standard tables. The files assume their
  content is the one `db2sampl` creates.
- Federation objects (wrapper `DRDA`, server `REMOTE_LZRA`). No test uses
  them.
- Differences between `db2sampl` versions. For example, the `db2sampl` of
  DB2 12.1.6 also creates the tables `MLBLOGS_ANSWERS`,
  `MLBLOGS_QUESTIONS` and `PATIENTS`. The tests import all tables of
  `DB2INST1`, so such tables show up in their output.

## How the files were made

The DDL is `db2look` output from the development `SAMPLE` database, with the
connection statements removed. The views on the audit table functions were
taken from `SYSCAT.VIEWS`, because `db2look` omits them. The INSERT files
were generated from the same database. Each value was read in a lossless
form: hex for strings and binary data, and the IEEE bytes for `REAL` and
`DOUBLE`. A test run against renamed schemas reproduced every row and the
DDL.
