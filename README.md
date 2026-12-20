Foreign Data Wrapper for DB2
===============================

db2_fdw is a PostgreSQL extension that provides a Foreign Data Wrapper for
easy and efficient access to DB2 databases, including pushdown of WHERE
conditions and required columns as well as comprehensive EXPLAIN support.

This README contains the following sections:

1. [Cookbook](#1-cookbook)
2. [Objects created by the extension](#2-objects-created-by-the-extension)
3. [Options](#3-options)
4. [Usage](#4-usage)
5. [Installation Requirements](#5-installation-requirements)
6. [Installation](#6-installation)
7. [Internals](#7-internals)
8. [Problems](#8-problems)
9. [Support](#9-support)

db2_fdw was written by Wolfgang Brandl, with notable contributions from
Laurenz Alba from Austria.

1 Cookbook
==========

This is a simple example how to use db2_fdw.
More detailed information will be provided in the sections
[Options](#3-options) and [Usage](#4-usage).  You should also read the

[PostgreSQL documentation on foreign data](https://www.postgresql.org/docs/current/static/ddl-foreign-data.html)

and the commands referenced there.
A free distribution of DB2 can be found at:

[IBM Db2 Express-C: Available at no charge](https://www.ibm.com/developerworks/downloads/im/db2express/)

For the Installation of DB2 look at:

[An overview of installing DB2 database servers](https://www.ibm.com/support/knowledgecenter/en/SSEPGG_11.1.0/com.ibm.db2.luw.qb.server.doc/doc/t0008921.html)

For the sake of this example, let's assume you can connect as operating system
user `postgres` (or whoever starts the PostgreSQL server) with the following
command:

    db2 connect to SAMPLE

That means that the DB2 client and the environment is set up correctly.
We also assume that the SAMPLE database provided in the DB2 package
installation was built with:

    db2sample

Please look at:

[DB2 Verify Installation using command line processor](https://www.ibm.com/support/knowledgecenter/en/SSEPGG_11.1.0/com.ibm.db2.luw.qb.server.doc/doc/t0006839.html)

I also assume that db2_fdw has been compiled and installed (see the
[Installation](#6-installation) section).

We want to access the tables defined in the SAMPLE database:

    db2 describe table DB2INST1.EMPLOYEE
 
                                    Data type                     Column
    Column name                     schema    Data type name      Length     Scale Nulls
    ------------------------------- --------- ------------------- ---------- ----- ------
    EMPNO                           SYSIBM    CHARACTER                    6     0 No
    FIRSTNME                        SYSIBM    VARCHAR                     12     0 No
    MIDINIT                         SYSIBM    CHARACTER                    1     0 Yes
    LASTNAME                        SYSIBM    VARCHAR                     15     0 No
    WORKDEPT                        SYSIBM    CHARACTER                    3     0 Yes
    PHONENO                         SYSIBM    CHARACTER                    4     0 Yes
    HIREDATE                        SYSIBM    DATE                         4     0 Yes
    JOB                             SYSIBM    CHARACTER                    8     0 Yes
    EDLEVEL                         SYSIBM    SMALLINT                     2     0 No
    SEX                             SYSIBM    CHARACTER                    1     0 Yes
    BIRTHDATE                       SYSIBM    DATE                         4     0 Yes
    SALARY                          SYSIBM    DECIMAL                      9     2 Yes
    BONUS                           SYSIBM    DECIMAL                      9     2 Yes
    COMM                            SYSIBM    DECIMAL                      9     2 Yes


Then configure db2_fdw as PostgreSQL superuser like this:

    pgdb=# CREATE EXTENSION db2_fdw;
    pgdb=# CREATE SERVER sample FOREIGN DATA WRAPPER db2_fdw OPTIONS (dbserver 'SAMPLE');
    pgdb=# GRANT USAGE ON FOREIGN SERVER sample TO pguser;


(You can use other naming methods or local connections, see the description of
the option **dbserver** below.)

Then you can connect to PostgreSQL as `pguser` and define:

    pgdb=> CREATE USER MAPPING FOR PUBLIC SERVER sample OPTIONS (user '', password '');



    pgdb=> IMPORT FOREIGN SCHEMA "DB2INST1" FROM SERVER sample INTO public;


(If you define foreign tables yourself, remember that the table and schema
options -- the latter is optional -- must be written exactly as in DB2, so
normally in uppercase. IMPORT FOREIGN SCHEMA takes the names from the DB2
catalog; see [Support for IMPORT FOREIGN SCHEMA](#support-for-import-foreign-schema).)

Now you can use the table like a regular PostgreSQL table.

2 Objects created by the extension
==================================

    FUNCTION db2_fdw_handler() RETURNS fdw_handler
    FUNCTION db2_fdw_validator(text[], oid) RETURNS void

These functions are the handler and the validator function necessary to create
a foreign data wrapper.

    FOREIGN DATA WRAPPER db2_fdw HANDLER db2_fdw_handler VALIDATOR db2_fdw_validator

The extension automatically creates a foreign data wrapper named `db2_fdw`.
Normally that's all you need, and you can proceed to define foreign servers.

    FUNCTION db2_close_connections() RETURNS void

This function can be used to close all open DB2 connections in this session.
See the [Usage](#4-usage) section for further description.

    FUNCTION db2_diag(name DEFAULT NULL) RETURNS text

This function is useful for diagnostic purposes only.
It will return the versions of db2_fdw, PostgreSQL server and DB2 client.
If called with no argument or NULL, it will additionally return the values of
some environment variables used for establishing DB2 connections.
If called with the name of a foreign server, it will additionally return
the DB2 server version.

3 Options
=========

Foreign server options
----------------------

- **dbserver** (required)

  The DB2 database connection string for the remote database.
  This can be in any of the forms that DB2 supports as long as your
  DB2 client is configured accordingly.

- **batch_size** (optional, default 100)

  In future enhancements batch_size will be used to operate cunks of rows of that size in batch mode.
  Usage in LOAD and INSERT BATCH scenarios is envisaged.

- **no_encoding_error** (optional, "ON", "OFF", "YES", "NO", "TRUE", "FALSE")
  
  If this option is set to ON, YES, TRUE errors are generated on encoding problems.
  By default these errors are suppressed.

User mapping options
--------------------

- **user** (optional - mutual exclusive to jwt_password, one use is required)

  The DB2 user name for the session.
  Set this to an empty string for *external authentication* if you don't
  want to store DB2 credentials in the PostgreSQL database (one simple way
  is to use an *external password store*).

- **password** (optional - mutual exclusive to jwt_password, one use is required)

  The password for the DB2 user.

- **jwt_token** (optional - mutual exclusive to user&password, one use is required)

  The password for the DB2 user.

Foreign table options
---------------------

- **table** (required)

  The DB2 table name.  This name must be written exactly as it occurs in
  DB2's system catalog, so normally consist of uppercase letters only.

  To define a foreign table based on an arbitrary DB2 query, set this
  option to the query enclosed in parentheses, e.g.

      OPTIONS (table '(SELECT col FROM tab WHERE val = ''string'')')

  Do not set the **schema** option in this case.
  INSERT, UPDATE and DELETE will work on foreign tables defined on simple
  queries; if you want to avoid that (or confusing DB2 error messages
  for more complicated queries), use the table option **readonly**.

- **schema** (optional)

  The table's schema (or owner).  Useful to access tables that do not belong
  to the connecting DB2 user.  This name must be written exactly as it
  occurs in DB2's system catalog, so normally consist of uppercase letters
  only.

- **max_long** (optional, now deprecated - no longer used)

  The maximal length of any LONG or LONG RAW columns in the DB2 table.
  Possible values are integers between 1 and 1073741823 (the maximal size of a
  `bytea` in PostgreSQL).  This amount of memory will be allocated at least
  twice, so large values will consume a lot of memory.

- **readonly** (optional, defaults to "false")

  INSERT, UPDATE and DELETE is only allowed on tables where this option is
  not set to yes/on/true.  Since these statements can only be executed from
  PostgreSQL 9.3 on, setting this option has no effect on earlier versions.
  It might still be a good idea to set it in PostgreSQL 9.2 and earlier
  on tables that you do not wish to be changed, to be prepared for an upgrade
  to PostgreSQL 9.3 or later.

- **sample_percent** (optional, defaults to "100.0")

  This option only influences ANALYZE processing and can be useful to
  ANALYZE very large tables in a reasonable time.

  The value must be between 0.000001 and 100 and defines the percentage of
  DB2 table blocks that will be randomly selected to calculate PostgreSQL
  table statistics.  This is accomplished using the `SAMPLE BLOCK (x)`
  clause in DB2.

  ANALYZE will fail with ORA-00933 for tables defined with DB2 queries and
  may fail with ORA-01446 for tables defined with complex DB2 views.

- **prefetch** (aka SQL_ATTR_PREFETCH_NROWS optional, defaults to "100")

  Sets the number of rows that will be fetched with a single round-trip between
  PostgreSQL and DB2 during a foreign table scan.  This is implemented using
  DB2 row prefetching.  The value must be between 0 and 1024, where a value
  of zero disables prefetching.

  Higher values can speed up performance, but will use more memory on the
  PostgreSQL server.

- **fetch_size** (optional, fix 1)

  In future enhancements fetch_size will be used to enable fetching of that number of rows at once.
  Currently any number is ignored and 1 is used as a fix value, until the logic to cope with a larger result that one is implemnted.

- **batch_size** (optional, default 100)

  In future enhancements batch_size will be used to operate cunks of rows of that size in batch mode.
  Usage in LOAD and INSERT BATCH scenarios is envisaged.
  A value defined on a table will override the value provided on the server, just for that table.

- **no_encoding_error** (optional, "ON", "OFF", "YES", "NO", "TRUE", "FALSE")
  
  If this option is set to ON, YES, TRUE errors are generated on encoding problems.
  By default these errors are suppressed.
  Providing this on a table level sets all columns to this value, diffenent from the system wide setting given
  explicitly or implicitly on the server.

IMPORT FOREIGN SCHEMA ... OPTIONS options 
---------------------------------------

- **case** (optional, `keep`, `lower` or `smart`)

  Controls how the names of the imported foreign tables and their columns are
  folded in PostgreSQL. The DB2 names in the **schema** and **table** options
  of the created foreign tables are never changed.
  - `keep`: use the DB2 names as they are, usually in upper case.
  - `lower`: translate all table and column names to lower case.
  - `smart`: only translate names that are all upper case in DB2 to lower
    case, keep all others (this is the default).

  The value must be written in lower case.

- **readonly** (optional, `on`, `yes`, `true`, `off`, `no` or `false`)

  If set to `on`, `yes` or `true`, all imported tables are created with the
  foreign table option **readonly** set to `true`. The default is `false`.
  The value is case-insensitive.

- **importtype** (optional, `T` or `V`)

  If set to `T`, only tables are imported.
  If set to `V`, only views are imported.
  Leave the option out to import both tables and views.
  The value is case-insensitive.

Examples:

    -- Only import tables of schema DB2INST1
    IMPORT FOREIGN SCHEMA "DB2INST1" FROM SERVER sample INTO sample2 OPTIONS (importtype 'T');
    
    -- Only import views of schema DB2INST1
    IMPORT FOREIGN SCHEMA "DB2INST1" FROM SERVER sample INTO sample2 OPTIONS (importtype 'V');

    -- Import both tables and views of schema DB2INST1
    IMPORT FOREIGN SCHEMA "DB2INST1" FROM SERVER sample INTO sample2;

    -- Keep the DB2 names and create read-only foreign tables
    IMPORT FOREIGN SCHEMA "DB2INST1" FROM SERVER sample INTO sample2 OPTIONS (case 'keep', readonly 'true');

See [Support for IMPORT FOREIGN SCHEMA](#support-for-import-foreign-schema)
for how schema and table names are matched.



Column options (from PostgreSQL 9.2 on)
---------------------------------------

- **key** (optional, defaults to "false")

  If set to yes/on/true, the corresponding column on the foreign DB2 table
  is considered a primary key column.
  For UPDATE and DELETE to work, you must set this option on all columns
  that belong to the table's primary key.

- **db2type** (required)

  On import the SQL value of the datatype is stored, identifying the DB2 datatype to db2_fdw.
  It is required to re-construct the table description internally for db2_fdw.

- **db2size** (required)

  On import the length of the column as defined in the DB2 catalog is stored.
  It is required to re-construct the table description internally for db2_fdw.

- **db2bytes** (required)

  On import the number of bytes derived from the datatype, encoding as provided by DB2 is stored.
  It is required to re-construct the table description internally for db2_fdw.

- **db2chars** (required)

  On import the number of characters derived from the datatype, encoding as provided by DB2 is stored.
  It is required to re-construct the table description internally for db2_fdw.

- **db2scale** (required)

  On import the scale of a decimal value as provided by DB2 is stored.
  It is required to re-construct the table description internally for db2_fdw.

- **db2null** (required)

  The nullable characteristic (0 = NULLABLE, 1 = NOT NULL) as provided by DB2 is stored.
  It is required to re-construct the table description internally for db2_fdw.

- **db2ccsid** (required)

  On import the ccsid of the encoding as provided by DB2 is stored.
  It is required to re-construct the table description internally for db2_fdw.

- **no_encoding_error** (optional, "ON", "OFF", "YES", "NO", "TRUE", "FALSE")
  
  If this option is set to ON, YES, TRUE errors are generated on encoding problems.
  By default these errors are suppressed.
  Providing this on a column level sets this columns to this value, diffenent from the system wide setting given
  explicitly or implicitly on the server, or the table wide settings given on the table level.

4 Usage
=======

DB2 permissions
------------------

The DB2 user will obviously need CONNECT privilege and the right
to select from the table or view in question.


Connections
-----------

db2_fdw caches DB2 connections because it is expensive to create an
DB2 session for each individual query.  All connections are automatically
closed when the PostgreSQL session ends.

The function `DB2_close_connections()` can be used to close all cached
DB2 connections.  This can be useful for long-running sessions that don't
access foreign tables all the time and want to avoid blocking the resources
needed by an open DB2 connection.
You cannot call this function inside a transaction that has used a DB2
foreign table; commit or roll back the transaction first.

Columns
-------

When you define a foreign table, the columns of the DB2 table are mapped
to the PostgreSQL columns in the order of their definition.

db2_fdw will only include those columns in the DB2 query that are
actually needed by the PostgreSQL query.

The PostgreSQL table can have more or less columns than the DB2 table.
If it has more columns, and these columns are used, you will receive a warning
and NULL values will be returned.

If you want to UPDATE or DELETE, make sure that the `key` option is set on all
columns that belong to the table's primary key.  Failure to do so will result
in errors.

If the remote table does not have a key defined you may alter the foreign table
manually for defining a column key:

    ALTER FOREIGN TABLE <schema>.<tablename>
      ALTER COLUMN <columnname> OPTIONS (ADD key 'true');


Data types
----------

You must define the PostgreSQL columns with data types that db2_fdw can
translate (see the conversion table below).  This restriction is only enforced
if the column actually gets used, so you can define "dummy" columns for
untranslatable data types as long as you don't access them (this trick only
works with SELECT, not when modifying foreign data).  If an DB2 value
exceeds the size of the PostgreSQL column (e.g., the length of a varchar
column or the maximal integer value), you will receive a runtime error.

These conversions are automatically handled by db2_fdw:

    DB2 type                 | Possible PostgreSQL types
    -------------------------+--------------------------------------------------
    CHAR                     | char
    VARCHAR                  | character varying
    CLOB                     | text
    VARGRAPHIC               | text
    GRAPHIC                  | text
    BLOB                     | bytea
    SMALLINT                 | smallint
    INTEGER                  | integer
    BIGINT                   | bigint
    DOUBLE                   | numeric,float
    FLOAT                    | double precision
    DECFLOAT                 | numeric
    DATE                     | date
    TIMESTAMP                | timestamp
    TIME                     | time

This part is still under development. Restrictions will arise in further testing.

TABLESAMPLE clause
------------------

PostgreSQL's TABLESAMPLE clause is not directly supported on foreign tables due to
a parser-level restriction in PostgreSQL core. When you attempt to use TABLESAMPLE
on a foreign table, you will receive this error:

    ERROR: TABLESAMPLE clause can only be applied to tables and materialized views

**Workarounds:**

**Create a DB2 view with TABLESAMPLE:**

   ```sql
   -- On the DB2 server:
   CREATE VIEW EMPLOYEE_SAMPLE AS
   SELECT * FROM DB2INST1.EMPLOYEE TABLESAMPLE SYSTEM (10);

   -- Then map it as a foreign table in PostgreSQL:
   CREATE FOREIGN TABLE employee_sample (
     ...
   ) SERVER sample OPTIONS (schema 'DB2INST1', table 'EMPLOYEE_SAMPLE');
   ```


WHERE conditions and ORDER BY clauses
-------------------------------------


Joins between foreign tables
----------------------------



Modifying foreign data
----------------------

INSERT, UPDATE and DELETE on foreign tables are executed in DB2
within a remote transaction that db2_fdw commits or rolls back together with
the local PostgreSQL transaction.  Each DB2 database is reached through its
own connection, and each connection commits on its own.

A transaction may read from any number of DB2 databases, but unless it is
committed with two-phase commit (see below) it may modify data in only one of
them.  When a transaction has modified data in two or
more DB2 databases, db2_fdw refuses to commit it with the error
`cannot commit a transaction that modified data in 2 DB2 databases`, and the
whole transaction is rolled back, in DB2 and in PostgreSQL.  Committing the
databases one after the other could otherwise leave one committed and the
other rolled back if the second commit failed.  Foreign servers whose
`dbserver` names the same database (also when spelled in different case, or
used with different users) count as one database.  A statement counts as
modifying data even if it changed no rows, and even if it was rolled back to
a savepoint.

The optional `db2_fdw_xa` extension (in `db2_fdw_xa/`, see "Installing
db2_fdw_xa" in the Installation section)
commits such transactions with two-phase commit when every foreign server
involved has the option `two_phase_commit 'on'`; see
`DISTRIBUTED_TRANSACTIONS.md`.  A transaction left in doubt by a crash or a
lost DB2 connection between the two phases keeps a log file in
`$PGDATA/pg_db2_fdw_xact`; `db2_fdw_xa_in_doubt()` lists them and
`db2_fdw_xa_resolve_now()` finishes them as the PostgreSQL transaction ended.
With `db2_fdw_xa` in `shared_preload_libraries` this also happens
automatically at server start and every `db2_fdw_xa.resolve_interval`
seconds; preloading loads it into every session, so set
`db2_fdw_xa.enabled = off` for the databases or roles that do not use it.
With `db2_fdw_xa` loaded, a transaction may also use `PREPARE TRANSACTION`
when every foreign server it modifies data through has `two_phase_commit
'on'` (without it, db2_fdw refuses to prepare a transaction that modified DB2
data; DB2 data only read is fine). Its DB2 data then stays prepared until
`COMMIT PREPARED` or `ROLLBACK PREPARED`, which finish it right away in a
session that has `db2_fdw_xa` loaded, and otherwise at the next resolver pass
or `db2_fdw_xa_resolve_now()`.
Once loaded in a session, `db2_fdw_xa` opens every DB2 database for XA, so it must be loaded
before the session's first DB2 connection, it does not support `jwt_token`
user mappings, and DB2 then no longer lets db2_fdw set the client codepage
per connection: it is derived from the server's environment (locale, or the
`DB2CODEPAGE` environment variable) and has to match PostgreSQL's
`server_encoding`, otherwise db2_fdw refuses to connect.

TRUNCATE on a foreign table runs DB2's `TRUNCATE TABLE ... IMMEDIATE`, which
is much faster than `DELETE FROM` but is not part of the transaction: DB2
runs it only as the first statement of a unit of work, and it cannot be
undone.  db2_fdw therefore commits the DB2 unit of work before and after it,
and refuses TRUNCATE whenever that commit would end more than reads:

- when the transaction has already modified data in the same DB2 database
  (those changes would be committed with it): commit first, or use
  `DELETE FROM`;
- inside a subtransaction (a savepoint or a PL/pgSQL block with an
  `EXCEPTION` clause), whose DB2 savepoint the commit would discard;
- on a foreign server with `two_phase_commit 'on'`, whose DB2 work belongs
  to an XA transaction branch that must not be committed on its own.

In a transaction block TRUNCATE is allowed with a warning: the rows are gone
in DB2 even if the transaction is rolled back; changes made after it are
part of the transaction as usual.  Use `DELETE FROM` when the rows must come
back on rollback.  A TRUNCATE of several foreign tables truncates them one
after the other, so an error on a later table does not restore the earlier
ones.  `RESTART IDENTITY` maps to DB2's `RESTART IDENTITY`; DB2 delete
triggers do not fire.

EXPLAIN
-------
For the explain the db2expln CLI command is called. Therefore the bin path of DB2_HOME has to be include into the PATH environment variable.



Support for IMPORT FOREIGN SCHEMA
---------------------------------

IMPORT FOREIGN SCHEMA creates foreign tables for the tables and views of a
DB2 schema in one step.
In addition to the documentation of IMPORT FOREIGN SCHEMA, consider the
following:

- The objects to import are read from the DB2 catalog view SYSCAT.TABLES:
  tables (type `T`) and views (type `V`). Other object types (aliases,
  nicknames, materialized query tables, ...) are not imported.
  Use the option **importtype** to import only tables or only views.

- The columns are described from SYSCAT.COLUMNS, not by querying the table,
  so tables can be imported even if the user has no SELECT privilege on
  them (reading them later still needs it). Hidden columns are left out.
  Every imported column gets the column options **db2type**, **db2size**,
  **db2bytes**, **db2chars**, **db2scale**, **db2null** and **db2ccsid**,
  columns of the primary key additionally get **key** `true`, and columns
  that are NOT NULL in DB2 are NOT NULL in PostgreSQL too.
  Distinct types are imported as their DB2 source type.

- The options **case**, **readonly** and **importtype** are described in
  [IMPORT FOREIGN SCHEMA ... OPTIONS options](#import-foreign-schema--options-options).

- DB2 names are case sensitive. Ordinary DB2 names are stored in upper case,
  but names created in double quotes keep their case, so `BETA`, `"beta"` and
  `"Beta"` can be three different schemas, and a schema can hold the tables
  `MYTAB`, `"MyTab"` and `"mytab"` side by side.
  The remote schema name is therefore matched like this:
  1. If a DB2 schema has exactly the given name, it is used.
  2. Otherwise, a DB2 schema whose name differs only in case is used, but
     only if there is exactly one. So `IMPORT FOREIGN SCHEMA db2inst1` (which
     PostgreSQL folds to lower case) imports `DB2INST1`, as long as there is
     no other schema of that name in different case.
  3. If several DB2 schemas differ only in case from the given name, the
     import fails as ambiguous; write the name in double quotes with its
     exact case (for example `"DB2INST1"`).
  4. If no DB2 schema matches, nothing is imported.

  The **schema** option of the created foreign tables is set to the name as
  it is in DB2, not as written in the IMPORT command.

- Table names in the LIMIT TO or EXCEPT clause are matched against the DB2
  table names the same way: an exact match first, otherwise a match that
  differs only in case, if there is exactly one. For example, with the
  tables `MYTAB` and `"MyTab"`, `LIMIT TO (mytab)` is ambiguous, while
  `LIMIT TO ("MYTAB")` and `LIMIT TO ("MyTab")` are not. A name that matches
  no DB2 table is ignored.

- The option **case** can map different DB2 tables to the same PostgreSQL
  name, for example `MYTAB` and `"mytab"` both to `mytab` with `smart`.
  The import then fails and names the tables. Use `case 'keep'`, or LIMIT TO
  or EXCEPT to import only one of them.

- At query time, db2_fdw derives the DB2 column name from the PostgreSQL
  column name by translating it to upper case. So DB2 columns whose names are
  not all upper case (created in double quotes, such as `"myCol"`) are
  imported, but cannot be read or written through the foreign table.

- [IMPORT.md](IMPORT.md) walks through these rules with worked examples
  (schemas and tables that differ only in case, and each **case** value).

5 Installation Requirements
===========================

db2_fdw should compile and run on any platform supported by PostgreSQL and
DB2 client, although I could only test it on Linux and Windows.

PostgreSQL 10.1 or better is required.
Support for INSERT, UPDATE and DELETE is available from PostgreSQL 9.3 on.

DB2 client version 11.1 or better is required.
db2_fdw can be built and used with DB2 Instant Client as well as with
DB2 Client and Server installations installed with Universal Installer.
Binaries compiled with DB2 Client 10 can be used with later client versions
without recompilation or relink.

The supported DB2 server versions depend on the used client version (see the
DB2 Client/Server Interoperability Matrix in support document 207303.1).
For maximum coverage use DB2 Client 11.1, as this will allow you to
connect to every server version from 8.1.7 to 12.1.0 except 9.0.1.
PostgreSQL and DB2 need to have the same architecture, for example you
cannot have 32-bit software for the one and 64-bit software for the other.

It is advisable to use the latest Patch Set on both DB2 client and server,
particularly with desupported DB2 versions.
For a list of DB2 bugs that are known to affect db2_fdw's usability,
see the [Problems](#8-problems) section.
Consult the db2_fdw Wiki (https://github.com/laurenz/db2_fdw/wiki)
for tips about DB2 installation and configuration and share your own
knowledge there.

DB2 Configuration
-----------------
So that the DB2 Data Wraper can connect ot DB2 the necessary DB2 catalogs have to be created.
DB2 needs at least a database catalog. If the postgres instance User is also the db2 instance than you have a local DB2 database.
Execute:

    db2 list database directory
	
If you get a database than try:

    db2 connect to < database name>
 
If that works you can continue with the Installation and configuration.

If not, where is you DB2 database ? Remote or locally under an other user then you hostname is "localhost".
If it is remote try if it is possible the hostname of the remote instance can be resolved by DNS like : 

    host <hostname>
   
If it cannot be resolved use the ip address as remote server name.
 
Find out on which port the DB2 Server is listening with:

    db2 get dbm cfg |grep SVCENAME
  
If this is a number betwenn 1025 and 64000 then use this number if it is a name checkout the number in /etc/services for this name.
 
Then you can configure the node:

    db2 catalog tcpip node <any nodename you want> remote localhost server <port>

After that you configure the database on the give nodename like:

    db2 catalog database <db name> as <alias db name> at node <nodename you have defined before>



6 Installation
==============

If you use a binary distribution of db2_fdw, skip to "Installing the
extension" below.

Building db2_fdw:
--------------------

db2_fdw has been written as a PostgreSQL extension and uses the Extension
Building Infrastructure PGXS.  It should be easy to install.

You will need PostgreSQL headers and PGXS installed (if your PostgreSQL was
installed with packages, install the development package).
You need to install DB2's C header files as well (SDK package for Instant
Client).  If you use the Instant Client ZIP files provided by DB2 and you
are not on Windows, you will have to create a symbolic link from `libclntsh.so`
to the actual shared library file yourself.

Make sure that PostgreSQL is configured `--without-ldap` (at least the server).
See the [Problems](#8-problems) section.

Make sure that `pg_config` is in the PATH (test with `pg_config --pgxs`).
Set the environment variable DB2_HOME to the location of the DB2
installation.

Unpack the source code of db2_fdw and change into the directory.
Then the software installation should be as simple as:

    $ make
    $ make install

For the second step you need write permission on the directories where
PostgreSQL is installed.

If you want to build db2_fdw in a source tree of PostgreSQL, use

    $ make NO_PGXS=1

`make` and `make install` build and install db2_fdw together with its
optional two-phase commit companion `db2_fdw_xa` (see "Installing
db2_fdw_xa" below); `make clean` and `make uninstall` also cover both.
`db2_fdw_xa` stays inactive until it is created and loaded.  To build and
install db2_fdw alone, use

    $ make fdw
    $ make install-fdw

(or add `WITH_XA=no` to any `make` command; `make clean-fdw` and
`make uninstall-fdw` exist as well).

Installing the extension:
-------------------------

Make sure that the db2_fdw shared library is installed in the PostgreSQL
library directory and that db2_fdw.control and the SQL files are in
the PostgreSQL extension directory.

Since the DB2 client shared library is probably not in the standard
library path, you have to make sure that the PostgreSQL server will be able
to find it.  How this is done varies from operating system to operating
system; on Linux you can set LD_LIBRARY_PATH or use `/etc/ld.so.conf`.

Make sure that all necessary DB2 environment variables are set in the
environment of the PostgreSQL server process (DB2_HOME if you don't use
Instant Client, TNS_ADMIN if you have configuration files, etc.)

To install the extension in a database, connect as superuser and

    CREATE EXTENSION db2_fdw;

That will define the required functions and create a foreign data wrapper.

To upgrade from an db2_fdw version before 1.0.0, use

    ALTER EXTENSION db2_fdw UPDATE;

Note that the extension version as shown by the psql command `\x` or the
system catalog `pg_available_extensions` is *not* the installed version
of db2_fdw.  To get the db2_fdw version, use the function `DB2_diag`.

Installing db2_fdw_xa:
----------------------

`db2_fdw_xa` is the optional companion of db2_fdw that commits transactions
spanning several DB2 databases with two-phase commit (see
`DISTRIBUTED_TRANSACTIONS.md`).  It is released together with db2_fdw and
always carries the same version number: install and use both with the
identical version.  Its build refuses to run when `db2_fdw_xa.control` and
`db2_fdw.control` name different versions.

From source, `make` and `make install` (and a PGXN install) build and
install it together with db2_fdw.  To handle `db2_fdw_xa` alone, run in the
top-level directory

    $ make xa
    $ make install-xa

(`make uninstall-xa` and `make clean-xa` exist as well; they all pass on
`PG_CONFIG`).  With RPMs, install the package `postgresql<version>-db2_fdw_xa`
next to `postgresql<version>-db2_fdw`.

Then, as superuser in every database that uses it:

    CREATE EXTENSION db2_fdw_xa;

To upgrade an installation of an earlier development version (0.x), use

    ALTER EXTENSION db2_fdw_xa UPDATE;

For the automatic recovery of in-doubt transactions, also add `db2_fdw_xa`
to `shared_preload_libraries` (server restart required).

See `db2_fdw_xa/README.md` for the complete setup, its settings and
functions, the handling of transactions left in doubt, and how to build
the RPM packages.

Environment setup
-----------------

It is mandatory that you correctly setup environment variables to use the
extension.

DB2 uses a lot of environment variables, usually created by the

    db2profile

script.

If you run PostgreSQL form a shell (via pg_ctl), ensure that the shell
includes that script.

If you run PostgreSQL as a systemd unit, add the variables to the unit
definition file (see [#4](https://github.com/wolfgangbrandl/db2_fdw/issues/4#issuecomment-673426882))

If you use Ubuntu, please put the variables in

    /etc/postgresql/XXX/main/environment

Running the regression tests:
-----------------------------

Unless you are developing db2_fdw or want to test its functionality
on an exotic platform, you don't have to do this.

For the regression tests to work, you must have a PostgreSQL cluster
(10.1 or better) and an DB2 server (11.1 or better with Locator or Spatial)
running, and the db2_fdw binaries must be installed.
The regression tests will create a database called `contrib_regression` and
run a number of tests.

The DB2 database must be prepared as follows:
- The sample database 'SAMPLE' has to be created.
- A second database 'SAMPLE1' has to exist for the testcases that work
  with two DB2 databases (foreign server `sample1` in `test/sql/tcfdw.sql`).
- The tests also need tables and data that `db2sampl` does not create.
  `test/db2/rebuild_sample.sh` adds them to a standard SAMPLE database;
  see `test/db2/README.md`.
A operating system user with password authentication hast to be created 
and for the sake of simplification the rights DBADM granted on the SAMPLE 
database.

The regression tests are run as follows:

    $ make installcheck

The testcases of the two-phase commit companion `db2_fdw_xa` (tc036, tc037
and tc043 to tc046) also need `db2_fdw_xa` installed
(`make install-xa`), a DB2 client codepage that matches the
PostgreSQL `server_encoding` and a free background worker slot; tc046 also needs
`max_prepared_transactions` > 0.  If `db2_fdw_xa` is not installed, or
`max_prepared_transactions` is 0, the affected testcases are skipped with
a `SKIPPED:` line naming the missing prerequisite, and the other testcases
still run.  Run them when changing db2_fdw's transaction handling: it is
shared with `db2_fdw_xa`.

7 Internals
===========

db2_fdw sets the MODULE of the DB2 session to `postgres` and the
ACTION to the backend process number.  This can help identifying the DB2
session and allows you to trace it with DBMS_MONITOR.SERV_MOD_ACT_TRACE_ENABLE.




The isolation level is directly defined in the database. Per default the 
SAMPLE database is create with the isolation level 'currently commited'

To check the isolation level execute:
     db2 get db cfg for SAMPLE|grep CUR_COMMIT

If this is set to OFF the default is cursor stability.


8 Problems
==========
There is a problem running the fdw in Windows. Up to now this fdw can only run if the system local in Windows is set to English(United States). There  are problems with the representation of double,real and float with the '," sign.
If the DB2 database is running Code Page 1252 then also the postgres db should be WIN1252.
Up to now it is not possible to get the XML data type with the OCI db2 functions. Perhaps the odbc driver is more compatible for this feature.


9 Support
=========

If you want to report a problem with db2_fdw, and the name of the
foreign server is (for example) "sample", please include the output of

    SELECT DB2_diag('sample');

in your problem report.
If that causes an error, please also include the output of

    SELECT DB2_diag();

If you have a problem or question or any kind of feedback, the preferred
option is to open an issue on [GitHub](https://github.com/Living-Mainframe/db2_fdw)
This requires a GitHub account.
