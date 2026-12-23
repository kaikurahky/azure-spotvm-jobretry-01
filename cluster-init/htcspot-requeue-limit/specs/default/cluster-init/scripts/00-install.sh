#!/bin/bash
set -euo pipefail

files=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../files" && pwd)
limit=$(cat -- "$files/requeue-limit.conf")
if [[ ! $limit =~ ^[1-9][0-9]{0,4}$ ]]; then
  printf '%s/requeue-limit.conf must contain an integer from 1 to 99999\n' "$files" >&2
  exit 1
fi

install -o root -g root -m 0644 "$files/requeue-limit.conf" /etc/htcspot-requeue-limit
install -o root -g root -m 0755 "$files/htcspot-requeue-limit" /usr/local/sbin/htcspot-requeue-limit
install -o root -g root -m 0644 \
  "$files/htcspot-requeue-limit.service" "$files/htcspot-requeue-limit.timer" /etc/systemd/system/

systemctl daemon-reload
systemctl enable --now htcspot-requeue-limit.timer
