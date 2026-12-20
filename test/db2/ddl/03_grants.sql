-- Generated with db2look from the enriched SAMPLE database; see ../README.md.

-- database authorities of the user db2_fdw's regression tests connect as
-- (rebuild_sample.sh replaces DB2APP with the user given by -a)
GRANT DBADM WITHOUT DATAACCESS WITHOUT ACCESSCTRL ON DATABASE  TO USER "DB2APP"  ;
GRANT CREATETAB ON DATABASE  TO USER "DB2APP"  ;
GRANT BINDADD ON DATABASE  TO USER "DB2APP"  ;
GRANT CONNECT ON DATABASE  TO USER "DB2APP"  ;
GRANT IMPLICIT_SCHEMA ON DATABASE  TO USER "DB2APP"  ;
GRANT DATAACCESS ON DATABASE  TO USER "DB2APP"  ;
