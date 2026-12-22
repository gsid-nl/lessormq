#!/usr/bin/env bash
# Installs a Debian package as docs/self-hosting.md tells, with MariaDB, and sends a message
# through it. It changes the whole machine, so only use it on one that is thrown away:
#
#   sudo tools/test-deb.sh dist/lessormq-*.deb
set -euo pipefail
DEB=$(realpath "$1")
export DEBIAN_FRONTEND=noninteractive
step() { echo "== $*"; }
trap '[ $? = 0 ] || { journalctl --no-pager -u lessormq -n 50 -o cat; echo FAILED; }' EXIT

step "the package"
# The machines of GitHub have MySQL, and MariaDB cannot be next to it.
if dpkg -l 'mysql-server*' 2>/dev/null | grep -q ^ii; then
  systemctl stop mysql
  apt-get -q -y purge 'mysql-server*' 'mysql-client*' mysql-common >/dev/null
  rm -rf /var/lib/mysql /etc/mysql
fi
apt-get -q update >/dev/null
apt-get -q -y install "$DEB" mariadb-server curl >/dev/null

step "the database"
mariadb <<'SQL'
CREATE DATABASE lessormq CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER 'lessormq'@'localhost' IDENTIFIED VIA unix_socket;
GRANT ALL PRIVILEGES ON lessormq.* TO 'lessormq'@'localhost';
SQL

step "start"
systemctl enable -q --now lessormq.service lessormq-purge.timer lessormq-reap.timer
healthy() {
  for _ in $(seq 60); do curl -sf http://127.0.0.1:8080/healthz >/dev/null && return; sleep 0.5; done
  echo "the server does not answer" >&2
  return 1
}
healthy
systemctl start lessormq-purge.service lessormq-reap.service

step "a message"
operator=$(runuser -u lessormq -- lessormq operator-key:create --name=admin 2>/dev/null | tail -n 1)
call() { curl -fsS -H "Authorization: Bearer $1" -H 'Content-Type: application/json' "http://127.0.0.1:8080/v1/$2" -d "$3"; }
key=$(call "$operator" tenants '{"name": "Acme"}' | grep -o '"secret": *"[^"]*"' | cut -d'"' -f4)
call "$key" queues/orders/messages '{"body": {"order": 1}}' >/dev/null
call "$key" queues/orders/claims '{}' | grep -q '"order": *1'

step "again, with the package installed over itself"
before=$(systemctl show -p MainPID --value lessormq)
apt-get -q -y install --reinstall "$DEB" >/dev/null
[ "$before" != "$(systemctl show -p MainPID --value lessormq)" ] || { echo "the server was not restarted" >&2; exit 1; }
healthy

step "remove"
apt-get -q -y purge lessormq >/dev/null
[ ! -e /etc/lessormq ] && ! systemctl is-active -q lessormq && ! systemctl is-active -q lessormq-purge.timer
echo OK
