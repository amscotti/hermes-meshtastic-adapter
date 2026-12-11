#!/usr/bin/env bash
# Bootstrap the repo .venv on a clean machine (no local Hermes checkout,
# no Meshtastic radio, serial device, or BLE adapter).
#
# Installs the same things CI does (.github/workflows/ci.yml):
#   Python 3.14, NousResearch/hermes-agent at the commit that workflow pins,
#   then that checkout editable plus requirements.txt and requirements-dev.txt.
# Dev tools land in the repo uv .venv. The Hermes pin is read from ci.yml
# so this script does not carry a second copy of the commit.
#
# Usage (from anywhere):
#   bash scripts/setup-dev.sh
#   export HERMES_AGENT_PATH="$PWD/_deps/hermes-agent"
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

if [[ ! -f .github/workflows/ci.yml ]]; then
  echo "setup-dev.sh: .github/workflows/ci.yml not found; run it from this repo" >&2
  exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "setup-dev.sh: python3 is required to read the Hermes pin from ci.yml" >&2
  exit 1
fi

PIN="$(
  python3 - <<'PY'
import re
from pathlib import Path

text = Path(".github/workflows/ci.yml").read_text(encoding="utf-8")
match = re.search(
    r"repository:\s*NousResearch/hermes-agent\b[\s\S]{0,500}?ref:\s*([0-9a-f]{40})",
    text,
)
if match is None:
    raise SystemExit(
        "setup-dev.sh: no NousResearch/hermes-agent ref pin in .github/workflows/ci.yml"
    )
print(match.group(1))
PY
)"

if [[ ! "${PIN}" =~ ^[0-9a-f]{40}$ ]]; then
  echo "setup-dev.sh: refusing to use a non-SHA Hermes pin (${PIN})" >&2
  exit 1
fi

# uv is the repo's venv tool. Install the current release only when it is
# absent. 0.13.14 verified 2026-12-10: the Astral installer selected it, and
# it is the newest GitHub release of astral-sh/uv.
if ! command -v uv >/dev/null 2>&1; then
  if [[ -x "${HOME}/.local/bin/uv" ]]; then
    export PATH="${HOME}/.local/bin:${PATH}"
  else
    if ! command -v curl >/dev/null 2>&1; then
      echo "setup-dev.sh: curl is required to install uv" >&2
      exit 1
    fi
    curl -LsSf "https://astral.sh/uv/0.13.14/install.sh" | sh
    export PATH="${HOME}/.local/bin:${PATH}"
  fi
fi

if ! command -v uv >/dev/null 2>&1; then
  echo "setup-dev.sh: uv is not on PATH after install" >&2
  exit 1
fi

uv python install 3.14

venv_python=".venv/bin/python"
# The probe is inside the if condition so a missing or broken interpreter
# fails the condition under set -e instead of aborting before --clear.
if [[ -x "${venv_python}" ]] \
  && venv_minor="$("${venv_python}" -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")')" \
  && [[ "${venv_minor}" == "3.14" ]]; then
  uv venv --allow-existing --python 3.14 .venv
elif [[ -e .venv ]]; then
  uv venv --clear --python 3.14 .venv
else
  uv venv --python 3.14 .venv
fi

DEST="_deps/hermes-agent"
if [[ ! -d "${DEST}/.git" ]]; then
  mkdir -p _deps
  git clone --filter=blob:none https://github.com/NousResearch/hermes-agent.git "${DEST}"
fi
if ! git -C "${DEST}" cat-file -e "${PIN}^{commit}" 2>/dev/null; then
  git -C "${DEST}" fetch --filter=blob:none origin "${PIN}"
fi
git -C "${DEST}" checkout --detach "${PIN}"

# Same packages CI installs (`pip install -e` hermes, then both requirement
# files). uv pip targets the repo .venv; there is no second dependency set.
# Hermes carries its Pillow override in its own [tool.uv], which uv reads only
# from the project directory, so the editable install runs from the checkout.
(cd "${DEST}" && uv pip install --python "${ROOT}/.venv/bin/python" -e .)
uv pip install --python .venv/bin/python -r requirements.txt -r requirements-dev.txt

echo
echo "Ready. The .venv can run the suite without a radio, serial device, or BLE adapter."
echo "Tests use MockSerialInterface. This plugin's transports are serial, TCP, and the mock."
echo "  export HERMES_AGENT_PATH=\"${ROOT}/_deps/hermes-agent\""
echo "  .venv/bin/python -m unittest discover -s . -p \"test_*.py\""
