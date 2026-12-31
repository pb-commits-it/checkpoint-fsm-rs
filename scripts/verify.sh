#!/usr/bin/env bash
set -euo pipefail

if [ -d "${HOME:-}/.cargo/bin" ]; then
  export PATH="${HOME}/.cargo/bin:${PATH}"
fi
if [ -d "${HOME:-}/.local/bin" ]; then
  export PATH="${HOME}/.local/bin:${PATH}"
fi

if [ -n "${CARGO_TARGET_DIR:-}" ]; then
  export CARGO_TARGET_DIR="$(python3 -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "${CARGO_TARGET_DIR}")"
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

MSRV_TOOLCHAIN="${MSRV_TOOLCHAIN:-1.89.0}"
STABLE_TOOLCHAIN="${STABLE_TOOLCHAIN:-stable}"

if [ -d "${ROOT}/.github/workflows" ]; then
  echo "FAIL: .github/workflows must not exist (local CI only)" >&2
  exit 1
fi

echo "==> [verify] rustfmt check (${STABLE_TOOLCHAIN})"
cargo "+${STABLE_TOOLCHAIN}" fmt --all -- --check

echo "==> [verify] clippy & tests on MSRV (${MSRV_TOOLCHAIN})"
cargo "+${MSRV_TOOLCHAIN}" clippy --locked --workspace --all-targets -- -D warnings
cargo "+${MSRV_TOOLCHAIN}" test --locked --workspace --all-targets
cargo "+${MSRV_TOOLCHAIN}" test --locked --workspace --doc

echo "==> [verify] clippy, tests & release build on stable (${STABLE_TOOLCHAIN})"
cargo "+${STABLE_TOOLCHAIN}" clippy --locked --workspace --all-targets -- -D warnings
cargo "+${STABLE_TOOLCHAIN}" test --locked --workspace --all-targets
cargo "+${STABLE_TOOLCHAIN}" test --locked --workspace --doc
cargo "+${STABLE_TOOLCHAIN}" build --locked --workspace --release

echo "==> [verify] core kernel LOC budget (< 3,800 physical lines)"
python3 - "${ROOT}" <<'PY'
import sys
from pathlib import Path

root = Path(sys.argv[1])
core_files = sorted((root / "crates" / "checkpoint-fsm" / "src").rglob("*.rs"))
phys = 0
sloc = 0
for p in core_files:
    lines = p.read_text("utf-8").splitlines()
    phys += len(lines)
    for line in lines:
        s = line.strip()
        if s and not s.startswith("//"):
            sloc += 1
print(f"    crates/checkpoint-fsm/src: {phys} physical lines, {sloc} non-comment/non-blank SLOC")
if phys >= 3800:
    print(f"FAIL: core kernel exceeded 3,800 physical lines ({phys})", file=sys.stderr)
    sys.exit(1)
PY

if [ -f "${ROOT}/packages/checkpoint-fsm-ts/package.json" ]; then
  echo "==> [verify] TypeScript SDK LOC (< 1,500), 0 runtime deps, build, strict typecheck, unit & interop tests"
  python3 - "${ROOT}" <<'PY'
import sys
from pathlib import Path

root = Path(sys.argv[1])
ts_files = sorted((root / "packages" / "checkpoint-fsm-ts" / "src").rglob("*.ts"))
phys = sum(len(p.read_text("utf-8").splitlines()) for p in ts_files)
print(f"    packages/checkpoint-fsm-ts/src: {phys} physical lines")
if phys >= 1500:
    print(f"FAIL: TypeScript SDK exceeded 1,500 physical lines ({phys})", file=sys.stderr)
    sys.exit(1)
PY
  (
    cd "${ROOT}/packages/checkpoint-fsm-ts"
    if [ ! -d node_modules ] || [ ! -x node_modules/.bin/tsc ]; then
      NPM_CI_ARGS=(ci --include=dev --no-audit --no-fund)
      if [ "${CARGO_NET_OFFLINE:-}" = "true" ] || [ "${NPM_CONFIG_OFFLINE:-}" = "true" ] || [ "${npm_config_offline:-}" = "true" ]; then
        NPM_CI_ARGS=(ci --offline --include=dev --no-audit --no-fund)
      fi
      npm "${NPM_CI_ARGS[@]}"
    fi
    node -e '
      const pkg = require("./package.json");
      const deps = Object.keys(pkg.dependencies || {});
      if (deps.length !== 0) {
        console.error("FAIL: @checkpoint-fsm/core must have 0 runtime dependencies, found:", deps);
        process.exit(1);
      }
      console.log("    @checkpoint-fsm/core runtime dependencies: 0");
    '
    npm run build
    npm run typecheck:test
    npm test
  )
fi

echo "==> [verify] SVG plate deterministic generator check & release hygiene tests"
python3 "${ROOT}/scripts/generate_plates.py" --check
python3 -m unittest "${ROOT}/scripts/test_plate_hygiene.py"

if [ -f "${ROOT}/scripts/check_svg_headroom.py" ] && [ -d "${ROOT}/assets" ]; then
  echo "==> [verify] SVG embedded WOFF2 headroom & README parity check"
  if python3 -c 'import fontTools, brotli' >/dev/null 2>&1; then
    python3 "${ROOT}/scripts/check_svg_headroom.py"
  elif command -v uv >/dev/null 2>&1; then
    export UV_PYTHON="3.12"
    if [ "${CARGO_NET_OFFLINE:-}" = "true" ] || [ "${UV_OFFLINE:-}" = "1" ]; then
      if ! uv run --offline --python 3.12 --with fonttools --with brotli python3 -c 'import fontTools, brotli' >/dev/null 2>&1 \
        && [ -z "${UV_CACHE_DIR:-}" ] && [ -n "${HOME:-}" ] && [ -d "${HOME}/.cache/uv" ]; then
        export UV_CACHE_DIR="${HOME}/.cache/uv"
      fi
      uv run --offline --python 3.12 --with fonttools --with brotli python3 "${ROOT}/scripts/check_svg_headroom.py"
    else
      uv run --python 3.12 --with 'fonttools[woff]==4.56.0' python3 "${ROOT}/scripts/check_svg_headroom.py"
    fi
  else
    python3 "${ROOT}/scripts/check_svg_headroom.py"
  fi
fi

echo "==> verify.sh: ALL CHECKS PASSED"
