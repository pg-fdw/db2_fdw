-- Generated with db2look from the enriched SAMPLE database; see ../README.md.

-- run after the data: the identity continues after the loaded rows
ALTER TABLE "DB2INST1"."TBCFILEENTRY" ALTER COLUMN "TBCFIENTID" RESTART WITH 10001 ;
