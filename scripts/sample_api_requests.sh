#!/usr/bin/env bash
#
# sample_api_requests.sh - walk through the Source Preparation API against a
# running stack (docker compose up --build, or a locally started uvicorn).
#
# It uses the bundled ./source-repo sample monorepo and performs real
# requests: health -> prepare -> poll -> current -> download -> extract and
# verify the sparse Git copy (SHA / exec bit / symlinks).
#
# Override the target with BASE_URL=http://host:port bash scripts/sample_api_requests.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
LINE="${LINE:-demo-web-console}"
PATH_IN_REPO="${PATH_IN_REPO:-components/web-console}"
OUT="${ROOT}/.demo-artifacts"
mkdir -p "${OUT}"

PY=python3

echo "=========================================================="
echo " Source Preparation sample requests"
echo " BASE_URL = ${BASE_URL}"
echo " LINE     = ${LINE}"
echo " PATH     = ${PATH_IN_REPO}"
echo "=========================================================="

# ---- 0. local sample repo SHAs -------------------------------------------
SHA_HEAD="$(git -C "${ROOT}/source-repo" rev-parse HEAD)"
SHA_OLD="$(git -C "${ROOT}/source-repo" rev-parse HEAD~1)"
echo "[0] sample repo SHAs: HEAD=${SHA_HEAD:0:12} HEAD~1=${SHA_OLD:0:12}"

# ---- 1. health ------------------------------------------------------------
echo; echo "[1] GET /healthz"
curl -fsS "${BASE_URL}/healthz" | "$PY" -m json.tool | sed -n '1,25p'

# ---- 2. prepare a component at HEAD ---------------------------------------
echo; echo "[2] POST /api/v1/prepare  (line=${LINE}, sha=${SHA_HEAD:0:12}, path=${PATH_IN_REPO})"
cat <<JSON | tee "${OUT}/prepare-request.json"
{
  "line_id": "${LINE}",
  "sha": "${SHA_HEAD}",
  "path": "${PATH_IN_REPO}"
}
JSON
PREP_RESP="$(curl -fsS -X POST "${BASE_URL}/api/v1/prepare" \
  -H 'Content-Type: application/json' \
  --data-binary @"${OUT}/prepare-request.json")"
echo "${PREP_RESP}" | "$PY" -m json.tool
JOB_ID="$(printf '%s' "${PREP_RESP}" | "$PY" -c 'import sys,json; print(json.load(sys.stdin)["job_id"])')"
echo "    -> job_id=${JOB_ID}"

# The same call with curl directly would be:
#   curl -X POST "$BASE_URL/api/v1/prepare" -H 'Content-Type: application/json' \
#        -d '{"line_id":"...","sha":"<40-hex>","path":"components/web-console"}'
# Field aliases accepted: line/build_line, commit/commit_sha, dir/directory.

# ---- 3. poll the job ------------------------------------------------------
echo; echo "[3] GET /api/v1/jobs/${JOB_ID} (poll until terminal)"
for i in $(seq 1 120); do
  JOB_RESP="$(curl -fsS "${BASE_URL}/api/v1/jobs/${JOB_ID}")"
  STATUS="$(printf '%s' "${JOB_RESP}" | "$PY" -c 'import sys,json; print(json.load(sys.stdin)["status"])')"
  STAGE="$(printf '%s' "${JOB_RESP}" | "$PY" -c 'import sys,json; print(json.load(sys.stdin).get("stage",""))')"
  printf '    poll %3d: status=%-10s stage=%s\n' "${i}" "${STATUS}" "${STAGE}"
  case "${STATUS}" in
    succeeded|failed|superseded) echo "${JOB_RESP}" | "$PY" -m json.tool; break ;;
  esac
  sleep 0.5
done
[[ "${STATUS}" == "succeeded" ]] || { echo "job did not succeed"; exit 1; }

# ---- 4. current published copy for the line -------------------------------
echo; echo "[4] GET /api/v1/lines/${LINE}/current"
CUR_RESP="$(curl -fsS "${BASE_URL}/api/v1/lines/${LINE}/current")"
echo "${CUR_RESP}" | "$PY" -m json.tool

# ---- 5. download the Git copy tarball -------------------------------------
echo; echo "[5] GET /api/v1/lines/${LINE}/current/download"
ARCHIVE="${OUT}/${LINE}-${SHA_HEAD:0:12}.tar.gz"
curl -fsS -D "${OUT}/download-headers.txt" -o "${ARCHIVE}" \
  "${BASE_URL}/api/v1/lines/${LINE}/current/download"
echo "    saved ${ARCHIVE} ($(stat -c%s "${ARCHIVE}") bytes)"
grep -i 'x-artifact-sha256\|content-disposition' "${OUT}/download-headers.txt" || true

EXTRACT="${OUT}/extract"
rm -rf "${EXTRACT}"; mkdir -p "${EXTRACT}"
tar -xzf "${ARCHIVE}" -C "${EXTRACT}"
echo "    tar contents (top):"; tar -tzf "${ARCHIVE}" | awk -F/ '{print $1"/"$2}' | sort -u | head

GC="${EXTRACT}/git-copy"

# ---- 6. verify the decoupled sparse Git copy ------------------------------
echo; echo "[6] Verify extracted Git copy"
echo "    HEAD            = $(git -C "${GC}" rev-parse HEAD)"
echo "    expected SHA    = ${SHA_HEAD}"
[[ "$(git -C "${GC}" rev-parse HEAD)" == "${SHA_HEAD}" ]]
echo "    sparse patterns:"; git -C "${GC}" sparse-checkout list | sed 's/^/      /'
echo "    remotes         = [$(git -C "${GC}" remote)]"
[[ -z "$(git -C "${GC}" remote)" ]]

echo "    tracked files under ${PATH_IN_REPO}:"
find "${GC}/${PATH_IN_REPO}" -printf '      %M %y %p -> %l\n' | sed "s#${GC}/##" | sort

BUILD="${GC}/${PATH_IN_REPO}/bin/build.sh"
if [[ -e "${BUILD}" ]]; then
  [[ -x "${BUILD}" ]] && echo "    OK: build.sh has execute bit" || { echo "    FAIL: build.sh not executable"; exit 1; }
fi
LINK="${GC}/${PATH_IN_REPO}/bin/run"
if [[ -L "${LINK}" ]]; then
  echo "    OK: symlink bin/run -> $(readlink "${LINK}")"
fi
CROSS_LINK="${GC}/${PATH_IN_REPO}/link-common"
if [[ -L "${CROSS_LINK}" ]]; then
  echo "    OK: cross-dir symlink link-common -> $(readlink "${CROSS_LINK}")"
fi

# Offline re-checkout from the extracted copy with a scrubbed environment.
# (stderr may contain harmless "invalid object" notices for paths outside the
# exact sparse pattern whose blobs were intentionally not copied.)
TRIAL="${OUT}/offline-trial"
rm -rf "${TRIAL}"; cp -a "${GC}" "${TRIAL}"
find "${TRIAL}" -path "${TRIAL}/.git" -prune -o -mindepth 1 -exec rm -rf -- {} + 2>/dev/null || true
mkdir -p "${OUT}/empty-home"
set +e
env -i PATH=/usr/bin:/bin HOME="${OUT}/empty-home" \
    GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null \
    GIT_TERMINAL_PROMPT=0 GIT_NO_LAZY_FETCH=1 \
  git -C "${TRIAL}" checkout -f -q --detach "${SHA_HEAD}" 2>"${OUT}/offline-checkout.err"
OFFLINE_RC=$?
set -e
if [[ ${OFFLINE_RC} -ne 0 ]]; then
  cat "${OUT}/offline-checkout.err"
  echo "FAIL: offline re-checkout rc=${OFFLINE_RC}"
  exit 1
fi
[[ -x "${TRIAL}/${PATH_IN_REPO}/bin/build.sh" ]]
echo "    OK: wiped worktree and re-checked out offline; exec bit restored"

# ---- 7. second version (older SHA) to show repeat preparation ------------
echo; echo "[7] Prepare another pinned version (HEAD~1) on the same line"
PREP2="$(curl -fsS -X POST "${BASE_URL}/api/v1/prepare" \
  -H 'Content-Type: application/json' \
  -d "{\"line_id\":\"${LINE}\",\"sha\":\"${SHA_OLD}\",\"path\":\"${PATH_IN_REPO}\"}")"
JOB2="$(printf '%s' "${PREP2}" | "$PY" -c 'import sys,json; print(json.load(sys.stdin)["job_id"])')"
for i in $(seq 1 120); do
  S2="$(curl -fsS "${BASE_URL}/api/v1/jobs/${JOB2}" | "$PY" -c 'import sys,json; print(json.load(sys.stdin)["status"])')"
  [[ "${S2}" == "succeeded" || "${S2}" == "failed" || "${S2}" == "superseded" ]] && break
  sleep 0.5
done
echo "    second job ${JOB2} final status=${S2}"
curl -fsS "${BASE_URL}/api/v1/lines/${LINE}/current" | "$PY" -m json.tool | sed -n '1,18p'

echo; echo "=========================================================="
echo " Sample flow OK. Ordering guarantee demo:"
echo "   python3 scripts/demo_ordering.py ${BASE_URL}"
echo " Full automated self-test (spawns its own server):"
echo "   bash scripts/self_test.sh"
echo "=========================================================="
