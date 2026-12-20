# db2_fdw_xa: optional two-phase commit coordinator for db2_fdw.
# Built and installed separately from db2_fdw, see DISTRIBUTED_TRANSACTIONS.md
# ("Repository layout"):
#   PG_CONFIG=/usr/pgsql-<v>/bin/pg_config make -C db2_fdw_xa clean all
#   sudo PG_CONFIG=/usr/pgsql-<v>/bin/pg_config make -C db2_fdw_xa install
# or, from the top-level directory: make xa / make install-xa.
EXTENSION    = db2_fdw_xa
MODULE_big   = db2_fdw_xa
OBJS         = source/xaCoordinator.o source/xaResolver.o
DATA         = $(wildcard sql/*--*.sql)
# ../include holds DB2FdwXaAbi.h, shared with db2_fdw (never copy it here).
# The DB2 client is linked for the static XA switch (db2xa_switch_static_std).
# db2_fdw_xa is released with db2_fdw and carries the same version.
control_version = $(shell sed -n "s/^default_version[[:space:]]*=[[:space:]]*'\([^']*\)'.*/\1/p" $(1))
XA_VERSION   := $(call control_version,db2_fdw_xa.control)
FDW_VERSION  := $(call control_version,../db2_fdw.control)
ifneq ($(XA_VERSION),$(FDW_VERSION))
$(error db2_fdw_xa.control has version $(XA_VERSION), db2_fdw.control $(FDW_VERSION): they must be equal)
endif
PG_CPPFLAGS  = -fPIC -I../include -isystem $(DB2_HOME)/include -DDB2_FDW_XA_VERSION='"$(XA_VERSION)"'
SHLIB_LINK   = -fPIC -L$(DB2_HOME)/lib64 -ldb2
PG_CONFIG   ?= pg_config
PGXS        := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
