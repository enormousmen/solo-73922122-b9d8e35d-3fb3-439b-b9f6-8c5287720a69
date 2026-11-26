#!/usr/bin/env bash
# Convenience demo requests for the FD/EMFILE drill.
# Usage:
#   API_URL=http://127.0.0.1:8000 scripts/demo-requests.sh
# Extra arguments are passed to scripts/demo.py, e.g.:
#   scripts/demo-requests.sh --echo-host localhost --echo-port 9000

set -euo pipefail

API_URL="${API_URL:-http://127.0.0.1:8000}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "== Health =="
curl -fsS "${API_URL}/healthz" | python3 -m json.tool

echo
echo "== One-request server-side self-test =="
curl -fsS -X POST "${API_URL}/api/v1/drill/self-test" | python3 -m json.tool

echo
echo "== Host TCP/timing demo =="
python3 "${SCRIPT_DIR}/demo.py" --api-base "${API_URL}" "$@"

echo
echo "== EMFILE occupancy snapshot (frozen at the last real accept EMFILE; =="
echo "   still lists sample log paths after release) =="
curl -fsS "${API_URL}/api/v1/drill/emfile-snapshot" \
  | python3 -c '
import json, sys
r = json.load(sys.stdin)
if not r.get("available"):
    print(r.get("message"))
else:
    s = r["snapshot"]
    print("error_time:", s["error_time"])
    print("occupied_total:", s["occupied_total"], "categories:", s["category_counts"])
    for e in s["details"]:
        if e["category"] == "sample_log":
            print("  sample_log fd=%s %s" % (e["fd"], e["path"]))
        elif e["category"] == "echo_connection":
            print("  echo_connection fd=%s peer=%s" % (e["fd"], e["peer"]))
'

echo
echo "Other copy-paste requests are in requests/demo-requests.http and README.md."
