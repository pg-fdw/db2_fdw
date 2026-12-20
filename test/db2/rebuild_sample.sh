#!/bin/bash
#
# rebuild_sample.sh - add the objects and data db2_fdw's regression tests need
# to a standard DB2 SAMPLE database (created with db2sampl).
#
# usage: rebuild_sample.sh [-d database] [-u user] [-a test_user] [-S]
#
#   -d database   database alias (default SAMPLE)
#   -u user       connect as this user; the password is taken from the
#                 environment variable DB2_PASSWORD, or the DB2 command line
#                 prompts for it. Without -u, connects as the current
#                 operating system user (local connection).
#   -a test_user  user the regression tests connect as (default DB2APP); it
#                 gets the database authorities in ddl/03_grants.sql and owns
#                 the case-sensitivity test schemas. -a "" skips the grants.
#   -S            skip RUNSTATS on the new tables
#
# Run it as the instance owner (or a user with SYSCTRL, DBADM and SECADM)
# with the DB2 command line processor set up (". ~/sqllib/db2profile").
# The SAMPLE database must have been created by db2sampl as user db2inst1,
# so its objects are in schema DB2INST1, as db2_fdw's tests expect.
#
# Steps: ddl/01_tablespace.sql (skipped if the tablespace exists),
# ddl/02_objects.sql, ddl/03_grants.sql, data/*.sql (in file name order),
# ddl/04_after_data.sql, RUNSTATS, and a row count check of every data file.
# Stops at the first error.
#
set -o pipefail

DIR=$(cd "$(dirname "$0")" && pwd)
DB=SAMPLE
DBUSER=
TESTUSER=DB2APP
RUNSTATS=1

while getopts "d:u:a:Sh" opt; do
  case $opt in
    d) DB=$OPTARG ;;
    u) DBUSER=$OPTARG ;;
    a) TESTUSER=$(echo "$OPTARG" | tr '[:lower:]' '[:upper:]') ;;
    S) RUNSTATS=0 ;;
    *) sed -n '3,20p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
  esac
done

command -v db2 >/dev/null || { echo "db2 command not found: run '. ~/sqllib/db2profile' first" >&2; exit 2; }

# The SQL files are UTF-8. Without this the DB2 command line reads them in the
# codepage of the locale (e.g. ISO-8859-1 for the C locale of a container) and
# converts every non-ASCII character wrongly. It is read when the command
# line's back-end process starts, i.e. at this script's first db2 command.
export DB2CODEPAGE=1208

WORK=$(mktemp -d)
LOG="$WORK/rebuild.log"
trap 'db2 connect reset >/dev/null 2>&1; db2 terminate >/dev/null 2>&1; rm -rf "$WORK"' EXIT

fail() {
  echo "ERROR: $*" >&2
  [ -s "$LOG" ] && { echo "--- last lines of the DB2 output:" >&2; tail -20 "$LOG" >&2; }
  exit 1
}

# one value from a query into $VALUE. db2 must run in this shell, not in a
# subshell or pipeline: the DB2 command line keeps the connection per parent process.
value() {
  db2 -x "$1" > "$WORK/value" 2>&1
  VALUE=$(sed -e 's/^ *//' -e 's/ *$//' "$WORK/value")
}

# run a CLP script; DB2 returns 4 or 8 on errors (1 = no rows, 2 = warning)
run_file() {
  echo "  $(basename "$1")"
  db2 -tsf "$1" >>"$LOG" 2>&1
  [ $? -lt 4 ] || fail "$(basename "$1") failed"
}

echo "Connecting to $DB${DBUSER:+ as $DBUSER}"
if [ -z "$DBUSER" ]; then
  db2 connect to "$DB" >>"$LOG" 2>&1 || fail "cannot connect to $DB"
elif [ -n "$DB2_PASSWORD" ]; then
  db2 connect to "$DB" user "$DBUSER" using "$DB2_PASSWORD" >>"$LOG" 2>&1 || fail "cannot connect to $DB as $DBUSER"
else
  db2 connect to "$DB" user "$DBUSER" || fail "cannot connect to $DB as $DBUSER"
fi

# a standard SAMPLE database, not enriched yet
value "SELECT COUNT(*) FROM SYSCAT.TABLES WHERE TABSCHEMA = 'DB2INST1' AND TABNAME = 'EMPLOYEE'"
[ "$VALUE" = 1 ] \
  || fail "DB2INST1.EMPLOYEE not found: $DB is no SAMPLE database created by db2sampl as user db2inst1"
value "SELECT COUNT(*) FROM SYSCAT.TABLES WHERE TABSCHEMA = 'DB2INST1' AND TABNAME = 'TBCFILEENTRY'"
[ "$VALUE" = 0 ] \
  || fail "DB2INST1.TBCFILEENTRY exists already: $DB has been enriched before"

# the test user's name in the grants and as owner of its schemas
for f in "$DIR"/ddl/*.sql; do
  sed "s/\"DB2APP\"/\"${TESTUSER:-DB2APP}\"/g" "$f" > "$WORK/$(basename "$f")"
done

echo "Creating objects"
value "SELECT COUNT(*) FROM SYSCAT.TABLESPACES WHERE TBSPACE = 'SM2ACCT'"
if [ "$VALUE" = 0 ]; then
  run_file "$WORK/01_tablespace.sql"
else
  echo "  01_tablespace.sql skipped: tablespace SM2ACCT exists"
fi
run_file "$WORK/02_objects.sql"
if [ -n "$TESTUSER" ]; then
  run_file "$WORK/03_grants.sql"
else
  echo "  03_grants.sql skipped (-a \"\")"
fi

echo "Loading data"
for f in "$DIR"/data/*.sql; do
  run_file "$f"
done
run_file "$WORK/04_after_data.sql"

if [ $RUNSTATS = 1 ]; then
  echo "Collecting statistics"
  while read -r t; do
    db2 "RUNSTATS ON TABLE $t WITH DISTRIBUTION AND DETAILED INDEXES ALL" >>"$LOG" 2>&1
    [ $? -lt 4 ] || fail "RUNSTATS on $t failed"
  done < <(grep -oE '^CREATE TABLE "[^"]+"\."[^"]+"' "$WORK/02_objects.sql" | sed 's/^CREATE TABLE //')
fi

echo "Checking row counts"
errors=0
for f in "$DIR"/data/*.sql; do
  # first line: -- SCHEMA.TABLE: N row(s) [(condition)]
  head=$(head -1 "$f")
  table=$(echo "$head" | sed -E 's/^-- ([^:]+): .*/\1/')
  expected=$(echo "$head" | sed -E 's/^-- [^:]+: ([0-9]+) row.*/\1/')
  cond=$(echo "$head" | sed -nE 's/^-- [^:]+: [0-9]+ row\(s\) \((.*)\)$/\1/p')
  schema=${table%%.*}
  name=${table#*.}
  value "SELECT COUNT(*) FROM \"$schema\".\"$name\"${cond:+ WHERE $cond}"
  if [ "$VALUE" != "$expected" ]; then
    echo "  $table: $VALUE row(s), expected $expected" >&2
    errors=$((errors + 1))
  fi
done
[ $errors = 0 ] || fail "$errors table(s) with unexpected row counts"

echo "Done: $DB has the db2_fdw test objects and data."
