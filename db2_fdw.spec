%global _prefix /usr/local
Summary: PostgreSQL %{pgversion} db2 foreign data wrapper
Name: postgresql%{pgversion}-db2_fdw
Version: %{fdw_version}
Release: 1%{?dist}
License: PostgreSQL License
Group: Applications/Databases
Url: https://github.com/pg-fdw/db2_fdw
%undefine _disable_source_fetch
BuildArch: x86_64

BuildRequires: make
BuildRequires: gcc
BuildRequires: clang
BuildRequires: llvm
BuildRequires: llvm-devel
BuildRequires: postgresql-devel

Requires: postgresql%{pgversion}-server
%global __requires_exclude ^libdb2.*\\.so

%description
db2_fdw is a PostgreSQL extension that provides a Foreign Data Wrapper for easy and efficient
access to DB2 databases, including pushdown of WHERE conditions and required columns as well
as comprehensive EXPLAIN support.

%package -n postgresql%{pgversion}-db2_fdw_xa
Summary: PostgreSQL %{pgversion} two-phase commit coordinator for db2_fdw
Requires: postgresql%{pgversion}-db2_fdw = %{version}-%{release}

%description -n postgresql%{pgversion}-db2_fdw_xa
db2_fdw_xa is the optional companion of db2_fdw that coordinates DB2 work in
PostgreSQL transactions with XA two-phase commit (see DISTRIBUTED_TRANSACTIONS.md).
It is released together with db2_fdw and must be used with the identical version.

%install

cd /host
# builds and installs db2_fdw and db2_fdw_xa (split into the two packages below)
make clean
make
%make_install

#mkdir -p %{buildroot}/usr/pgsql-%pgversion/lib/bitcode/db2_fdw/
#mkdir -p %{buildroot}/usr/pgsql-%pgversion/share/extension/
#mkdir -p %{buildroot}/usr/pgsql-%pgversion/doc/extension/
#
#%{__install} -m 0755 %{_builddir}/usr/pgsql-%pgversion/lib/db2_fdw.so                      %{buildroot}/usr/pgsql-%pgversion/lib/db2_fdw.so
#%{__install} -m 0644 %{_builddir}/usr/pgsql-%pgversion/lib/bitcode/db2_fdw/*               %{buildroot}/usr/pgsql-%pgversion/lib/bitcode/db2_fdw/
#%{__install} -m 0644 %{_builddir}/usr/pgsql-%pgversion/share/extension/db2_fdw*            %{buildroot}/usr/pgsql-%pgversion/share/extension/
#%{__install} -m 0644 %{_builddir}/usr/pgsql-%pgversion/share/extension/uninstall_db2_fdw*  %{buildroot}/usr/pgsql-%pgversion/share/extension/
#%{__install} -m 0644 %{_builddir}/usr/pgsql-%pgversion/doc/extension/db2_fdw.md            %{buildroot}/usr/pgsql-%pgversion/doc/extension/

%clean
rm -rf $RPM_BUILD_ROOT

%files
# Explicit lists, not a /usr/pgsql-<v>/* glob with an exclude: otherwise rpm also
# puts the build-id link of db2_fdw_xa.so into this package, and both conflict.
/usr/pgsql-%{pgversion}/lib/db2_fdw.so
/usr/pgsql-%{pgversion}/lib/bitcode/db2_fdw
/usr/pgsql-%{pgversion}/lib/bitcode/db2_fdw.index.bc
/usr/pgsql-%{pgversion}/share/extension/db2_fdw.control
/usr/pgsql-%{pgversion}/share/extension/db2_fdw--*.sql
/usr/pgsql-%{pgversion}/share/extension/uninstall_db2_fdw--*.sql
/usr/pgsql-%{pgversion}/doc/extension/db2_fdw.md

%files -n postgresql%{pgversion}-db2_fdw_xa
/usr/pgsql-%{pgversion}/lib/db2_fdw_xa.so
/usr/pgsql-%{pgversion}/lib/bitcode/db2_fdw_xa
/usr/pgsql-%{pgversion}/lib/bitcode/db2_fdw_xa.index.bc
/usr/pgsql-%{pgversion}/share/extension/db2_fdw_xa.control
/usr/pgsql-%{pgversion}/share/extension/db2_fdw_xa--*.sql
