#!/usr/bin/env bash
#
# Run the end-to-end self-test.  Uses the project's dependencies if they are
# importable; otherwise installs them into .pydeps/ (network required for
# the first run).  The self-test itself spawns uvicorn on an ephemeral port
# with a fresh DATA_DIR, so no service needs to be running.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${ROOT}"

export PYTHONPATH="${ROOT}/.pydeps${PYTHONPATH:+:${PYTHONPATH}}"

if ! python3 -c "import fastapi, uvicorn" >/dev/null 2>&1; then
  if [[ ! -d "${ROOT}/.pydeps" ]]; then
    echo "[self-test] installing dependencies into ${ROOT}/.pydeps ..."
    python3 -m pip install --target "${ROOT}/.pydeps" \
      --break-system-packages -r "${ROOT}/requirements.txt"
  fi
fi

exec python3 "${ROOT}/scripts/self_test.py" "$@"
