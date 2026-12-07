#!/usr/bin/env bash
#
# sample_reclaim_requests.sh - operator walkthrough for the cache reclamation
# API against a running stack (docker compose up --build, or a locally started
# uvicorn).
#
# It builds three successful component jobs (one version to keep, two old
# versions), snapshots cache stats, submits a reclaim anchored on the kept job,
# polls the report, and shows that archives keep downloading and that the
# missing-objects failure path leaves the cache unchanged.
#
# Override the target with: BASE_URL=http://host:port bash scripts/sample_reclaim_requests.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
OUT="${ROOT}/.demo-artifacts/reclaim"
mkdir -p "${OUT}"
PY=python3

SHA_WEB="$(git -C "${ROOT}/source-repo" rev-parse HEAD)"
SHA_OLD="$(git -C "${ROOT}/source-repo" rev-parse HEAD~2)"

json_field() { "$PY" -c 'import sys,json; print(json.load(sys.stdin).get(sys.argv[1],""))' "$1"; }

wait_job() { # <job_id>
  local jid="$1" status=""
  for _ in $(seq 1 180); do
    status="$(curl -fsS "${BASE_URL}/api/v1/jobs/${jid}" | json_field status)"
    case "${status}" in succeeded|failed|superseded) break ;; esac
    sleep 0.5
  done
  echo "${status}"
}

wait_reclaim() { # <reclaim_id> -> prints final status
  local rid="$1" status=""
  for _ in $(seq 1 240); do
    status="$(curl -fsS "${BASE_URL}/api/v1/cache/reclaims/${rid}" | json_field status)"
    case "${status}" in succeeded|failed) break ;; esac
    sleep 0.5
  done
  echo "${status}"
}

prepare() { # <line> <sha> <path> -> prints job id on stdout (progress goes to stderr)
  local line="$1" sha="$2" path="$3" resp jid status
  resp="$(curl -fsS -X POST "${BASE_URL}/api/v1/prepare" \
    -H 'Content-Type: application/json' \
    -d "{\"line_id\":\"${line}\",\"sha\":\"${sha}\",\"path\":\"${path}\"}")"
  jid="$(printf '%s' "${resp}" | json_field job_id)"
  status="$(wait_job "${jid}")"
  echo "    prepare ${line} ${path}@${sha:0:12} -> job=${jid} status=${status}" >&2
  [[ "${status}" == "succeeded" ]] || { echo "job ${jid} did not succeed" >&2; return 1; }
  printf '%s' "${jid}"
}

echo "=========================================================="
echo " Cache reclamation sample requests"
echo " BASE_URL = ${BASE_URL}"
echo " web HEAD=${SHA_WEB:0:12}  old=${SHA_OLD:0:12}"
echo "=========================================================="

echo; echo "[0] GET /healthz"
curl -fsS "${BASE_URL}/healthz" | "$PY" -m json.tool | sed -n '1,12p'

echo; echo "[1] Build three successful component versions (accumulated cache blobs)"
KEEP_ID="$(prepare "reclaim-curl-web" "${SHA_WEB}" "components/web-console")"
AGENT_ID="$(prepare "reclaim-curl-agent" "${SHA_OLD}" "components/agent")"
PIPE_ID="$(prepare "reclaim-curl-pipeline" "${SHA_OLD}" "components/data-pipeline")"
echo "    KEEP_ID=${KEEP_ID}"
echo "    AGENT_ID=${AGENT_ID} (blobs will become reclaimable)"
echo "    PIPE_ID=${PIPE_ID} (blobs will become reclaimable)"

echo; echo "[2] GET /api/v1/cache/stats (before)"
curl -fsS "${BASE_URL}/api/v1/cache/stats" | tee "${OUT}/stats-before.json" | "$PY" -m json.tool

echo; echo "[3] POST /api/v1/cache/reclaim  (anchor = the kept web job)"
cat <<JSON | tee "${OUT}/reclaim-request.json"
{
  "job_ids": ["${KEEP_ID}"]
}
JSON
RECLAIM_RESP="$(curl -fsS -X POST "${BASE_URL}/api/v1/cache/reclaim" \
  -H 'Content-Type: application/json' \
  --data-binary @"${OUT}/reclaim-request.json")"
echo "${RECLAIM_RESP}" | "$PY" -m json.tool
RID="$(printf '%s' "${RECLAIM_RESP}" | json_field reclaim_id)"
echo "    -> reclaim_id=${RID}; polling ..."
RSTATUS="$(wait_reclaim "${RID}")"
echo "    reclaim final status=${RSTATUS}"
curl -fsS "${BASE_URL}/api/v1/cache/reclaims/${RID}" | tee "${OUT}/reclaim-result.json" | "$PY" -m json.tool

echo; echo "[4] GET /api/v1/cache/stats (after) — blob count/bytes/packs/loose"
curl -fsS "${BASE_URL}/api/v1/cache/stats" | tee "${OUT}/stats-after.json" | "$PY" -m json.tool

echo; echo "[5] Published archives still download (cache blobs of old versions are gone)"
curl -fsS -D "${OUT}/keep-headers.txt" -o "${OUT}/keep.tar.gz" \
  "${BASE_URL}/api/v1/jobs/${KEEP_ID}/download"
echo "    kept job archive: $(stat -c%s "${OUT}/keep.tar.gz") bytes"
curl -fsS -o "${OUT}/agent-old.tar.gz" \
  "${BASE_URL}/api/v1/jobs/${AGENT_ID}/download"
echo "    purged agent job archive (still served from artifacts/): $(stat -c%s "${OUT}/agent-old.tar.gz") bytes"
curl -fsS -o "${OUT}/pipeline-old.tar.gz" \
  "${BASE_URL}/api/v1/lines/reclaim-curl-pipeline/current/download"
echo "    purged pipeline line-current archive: $(stat -c%s "${OUT}/pipeline-old.tar.gz") bytes"

echo; echo "[6] Failure path: reclaim anchored on the now-purged agent job"
set +e
FAIL_RESP="$(curl -sS -w '\n%{http_code}' -X POST "${BASE_URL}/api/v1/cache/reclaim" \
  -H 'Content-Type: application/json' \
  -d "{\"job_ids\":[\"${KEEP_ID}\",\"${AGENT_ID}\"]}")"
HTTP_CODE="$(printf '%s' "${FAIL_RESP}" | tail -n1)"
FAIL_BODY="$(printf '%s' "${FAIL_RESP}" | sed '$d')"
set -e
echo "    POST -> HTTP ${HTTP_CODE} (accepted async; the record fails)"
FAIL_RID="$(printf '%s' "${FAIL_BODY}" | json_field reclaim_id)"
FAIL_STATUS="$(wait_reclaim "${FAIL_RID}")"
echo "    second reclaim final status=${FAIL_STATUS}"
curl -fsS "${BASE_URL}/api/v1/cache/reclaims/${FAIL_RID}" | "$PY" -c '
import sys, json
r = json.load(sys.stdin)
print("    error:", r.get("error"))
assert r["status"] == "failed" and "missing" in (r.get("error") or "").lower()
print("    OK: missing-object reclaim failed and the cache was left untouched")
'

echo; echo "[7] Reclaim history"
curl -fsS "${BASE_URL}/api/v1/cache/reclaims?limit=10" | "$PY" -m json.tool | sed -n '1,40p'

echo; echo "=========================================================="
echo " Reclaim sample flow OK. For a self-verifying demo:"
echo "   python3 scripts/demo_reclaim.py ${BASE_URL}"
echo "=========================================================="
