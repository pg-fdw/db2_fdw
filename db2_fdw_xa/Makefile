# db2_fdw_xa: optional two-phase commit coordinator for db2_fdw.
# Built and installed separately from db2_fdw, see DISTRIBUTED_TRANSACTIONS.md
# ("Repository layout"):
#   PG_CONFIG=/usr/pgsql-<v>/bin/pg_config make -C db2_fdw_xa clean all
#   sudo PG_CONFIG=/usr/pgsql-<v>/bin/pg_config make -C db2_fdw_xa install
EXTENSION    = db2_fdw_xa
MODULE_big   = db2_fdw_xa
OBJS         = source/xaCoordinator.o source/xaResolver.o
DATA         = $(wildcard sql/*--*.sql)
# ../include holds DB2FdwXaAbi.h, shared with db2_fdw (never copy it here).
# The DB2 client is linked for the static XA switch (db2xa_switch_static_std).
PG_CPPFLAGS  = -fPIC -I../include -isystem $(DB2_HOME)/include
SHLIB_LINK   = -fPIC -L$(DB2_HOME)/lib64 -ldb2
PG_CONFIG   ?= pg_config
PGXS        := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
