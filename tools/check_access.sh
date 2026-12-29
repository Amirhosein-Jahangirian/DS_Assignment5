#!/bin/sh
# Run from the host. The analyst may read published files but not raw data.
set -u
run() { docker compose run --rm -T analyst "$@"; }

run sh -c 'id; ls /opt/lake/published' || { echo "FAIL: cannot read published data"; exit 1; }
if out=$(run ls /opt/lake/bronze 2>&1); then
    echo "FAIL: analyst could read Bronze"; exit 1
fi
echo "$out"
echo "$out" | grep -q "Permission denied" && echo "PASS: raw read denied"
