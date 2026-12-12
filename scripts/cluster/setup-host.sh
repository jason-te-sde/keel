#!/bin/sh
# Prepares a fresh Ubuntu 24.04 machine. Run as root on every machine:
#
#   setup-host.sh node      a machine that runs keel nodes
#   setup-host.sh client    the machine that also builds the jar and runs keel-bench
#
# Expects keel-net and keel@.service next to it.
set -eu
role=${1:?usage: setup-host.sh node|client}
here=$(cd "$(dirname "$0")" && pwd)

export DEBIAN_FRONTEND=noninteractive
apt-get update -q
if [ "$role" = client ]; then
  apt-get install -y -q openjdk-21-jdk-headless maven git iptables
else
  apt-get install -y -q openjdk-21-jre-headless iptables
fi

id -u keel >/dev/null 2>&1 || useradd --system --create-home keel
mkdir -p /opt/keel /etc/keel /var/lib/keel
chown keel:keel /var/lib/keel
install -m 0755 "$here/keel-net" /usr/local/bin/keel-net
install -m 0644 "$here/keel@.service" /etc/systemd/system/keel@.service
systemctl daemon-reload
