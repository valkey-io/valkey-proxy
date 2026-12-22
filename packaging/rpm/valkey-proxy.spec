# Version and git_sha1 are placeholders: packaging/build.sh stamps them, so
# that a rebuild of the source RPM keeps the commit id in the binary.
%global git_sha1 00000000

# Fedora, EL and Amazon Linux harden through their default flags; openSUSE
# needs PIE and BIND_NOW spelled out.
%if 0%{?suse_version}
%global pie_cflags -fPIE
%global pie_ldflags -pie -Wl,-z,relro,-z,now
%endif

# The same settings for every make call: make rebuilds if they differ.
%global make_flags \\\
    POOL_CC="%{__cc}" \\\
    CPPFLAGS= \\\
    CFLAGS="%{optflags} %{?pie_cflags}" \\\
    LDFLAGS="%{?build_ldflags}%{!?build_ldflags:%{?__global_ldflags}} %{?pie_ldflags}" \\\
    PREFIX=%{_prefix} \\\
    BINDIR=%{_bindir} \\\
    MANDIR=%{_mandir}
# There is no .git in the tarball; tools/mkreleasehdr.sh runs on every make.
%global git_env export PROXY_GIT_SHA1=%{git_sha1} PROXY_GIT_DIRTY=0

Name:           valkey-proxy
Version:        0
Release:        1%{?dist}
Summary:        Proxy for Valkey Cluster
License:        BSD-3-Clause
URL:            https://github.com/valkey-io/valkey-proxy
Source0:        %{name}-%{version}.tar.gz
Source1:        %{name}.service
Source2:        %{name}.sysusers
Source3:        gen-conf.sh

BuildRequires:  gcc
BuildRequires:  make
BuildRequires:  systemd-rpm-macros
%if 0%{?suse_version}
BuildRequires:  libopenssl-devel
BuildRequires:  sysuser-shadow
BuildRequires:  sysuser-tools
%{?sysusers_requires}
%else
BuildRequires:  openssl-devel
Requires(pre):  shadow-utils
%endif
%{?systemd_requires}

%description
valkey-proxy accepts client connections and routes each command to the Valkey
Cluster shard that holds its key, so that clients without cluster support can
use the cluster.

# openSUSE builds debuginfo only when asked; this must follow the preamble.
%if 0%{?suse_version}
%debug_package
%endif

%prep
%setup -q

%build
%{git_env}
%make_build %{make_flags}
%if 0%{?suse_version}
%sysusers_generate_pre %{SOURCE2} %{name} %{name}-user.conf
%endif

%install
%{git_env}
make install DESTDIR=%{buildroot} %{make_flags}
sh %{SOURCE3} proxy.conf proxy.conf.packaged
install -Dm0640 proxy.conf.packaged %{buildroot}%{_sysconfdir}/%{name}/proxy.conf
install -Dm0644 %{SOURCE1} %{buildroot}%{_unitdir}/%{name}.service
install -d %{buildroot}%{_localstatedir}/log/%{name}
%if 0%{?suse_version}
install -Dm0644 %{SOURCE2} %{buildroot}%{_sysusersdir}/%{name}-user.conf
%else
install -Dm0644 %{SOURCE2} %{buildroot}%{_sysusersdir}/%{name}.conf
%endif

%check
%{git_env}
make %{make_flags} test-config test-log test-platform-cond

%if 0%{?suse_version}
%pre -f %{name}.pre
%service_add_pre %{name}.service
%else
%pre
%if 0%{?sysusers_create_compat:1}
%sysusers_create_compat %{SOURCE2}
%else
getent group %{name} >/dev/null || groupadd -r %{name}
getent passwd %{name} >/dev/null || \
    useradd -r -g %{name} -d / -s /sbin/nologin -c "Valkey Cluster proxy" %{name}
exit 0
%endif
%endif

%post
%if 0%{?suse_version}
%service_add_post %{name}.service
%else
%systemd_post %{name}.service
%endif

%preun
%if 0%{?suse_version}
%service_del_preun %{name}.service
%else
%systemd_preun %{name}.service
%endif

%postun
%if 0%{?suse_version}
%service_del_postun %{name}.service
%else
%systemd_postun_with_restart %{name}.service
%endif

%files
%license LICENSE
%doc README.md
%{_bindir}/%{name}
%{_mandir}/man1/%{name}.1*
%{_unitdir}/%{name}.service
%if 0%{?suse_version}
%{_sysusersdir}/%{name}-user.conf
%else
%{_sysusersdir}/%{name}.conf
%endif
# Group-writable for PROXY CONFIG SAVE. Not sticky: with fs.protected_regular,
# root couldn't edit the service-owned proxy.conf in place.
%dir %attr(0770,root,%{name}) %{_sysconfdir}/%{name}
%config(noreplace) %attr(0640,%{name},%{name}) %{_sysconfdir}/%{name}/proxy.conf
# Made by systemd when the service starts, with the same owner and mode.
%ghost %dir %attr(0750,%{name},%{name}) %{_localstatedir}/log/%{name}

%changelog
