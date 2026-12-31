#!/usr/bin/env bash
set -euo pipefail

if [ -d "${HOME:-}/.cargo/bin" ]; then
  export PATH="${HOME}/.cargo/bin:${PATH}"
fi
if [ -d "${HOME:-}/.local/bin" ]; then
  export PATH="${HOME}/.local/bin:${PATH}"
fi

if [ -n "${CARGO_TARGET_DIR:-}" ]; then
  CARGO_TARGET_DIR="$(python3 -I -B -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "${CARGO_TARGET_DIR}")"
  export CARGO_TARGET_DIR
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"
TARGET_DIR="${CARGO_TARGET_DIR:-${ROOT}/target}"

MSRV_TOOLCHAIN="${MSRV_TOOLCHAIN:-1.89.0}"
STABLE_TOOLCHAIN="${STABLE_TOOLCHAIN:-stable}"

CARGO_OFFLINE_ARGS=()
if [ "${CARGO_NET_OFFLINE:-}" = "true" ]; then
  CARGO_OFFLINE_ARGS+=(--offline)
fi

if [ -e "${ROOT}/.github" ]; then
  echo "FAIL: .github must not exist (local CI only)" >&2
  exit 1
fi

echo "==> [verify] rustfmt check (${STABLE_TOOLCHAIN})"
cargo "+${STABLE_TOOLCHAIN}" fmt --all -- --check

echo "==> [verify] clippy & tests on MSRV (${MSRV_TOOLCHAIN})"
cargo "+${MSRV_TOOLCHAIN}" clippy "${CARGO_OFFLINE_ARGS[@]}" --locked --workspace --all-targets -- -D warnings
cargo "+${MSRV_TOOLCHAIN}" test "${CARGO_OFFLINE_ARGS[@]}" --locked --workspace --all-targets
cargo "+${MSRV_TOOLCHAIN}" test "${CARGO_OFFLINE_ARGS[@]}" --locked --workspace --doc

echo "==> [verify] clippy, tests & release build on stable (${STABLE_TOOLCHAIN})"
cargo "+${STABLE_TOOLCHAIN}" clippy "${CARGO_OFFLINE_ARGS[@]}" --locked --workspace --all-targets -- -D warnings
cargo "+${STABLE_TOOLCHAIN}" test "${CARGO_OFFLINE_ARGS[@]}" --locked --workspace --all-targets
cargo "+${STABLE_TOOLCHAIN}" test "${CARGO_OFFLINE_ARGS[@]}" --locked --workspace --doc
cargo "+${STABLE_TOOLCHAIN}" build "${CARGO_OFFLINE_ARGS[@]}" --locked --workspace --release

echo "==> [verify] core kernel LOC budget (< 3,800 physical lines) & Cargo.lock external crate count"
python3 -I -B - "${ROOT}" <<'PY'
import sys
import tomllib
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

lock = tomllib.loads((root / "Cargo.lock").read_text("utf-8"))
ext_crates = [p for p in lock.get("package", []) if "source" in p]
print(f"    Cargo.lock external crates: {len(ext_crates)}")
if len(ext_crates) != 79:
    print(f"FAIL: expected 79 external crates in Cargo.lock, found {len(ext_crates)}", file=sys.stderr)
    sys.exit(1)
PY

if [ -f "${ROOT}/packages/checkpoint-fsm-ts/package.json" ]; then
  echo "==> [verify] TypeScript SDK LOC (< 1,500), 0 runtime deps, build, strict typecheck, unit & interop tests"
  python3 -I -B - "${ROOT}" <<'PY'
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
ts_files = sorted((root / "packages" / "checkpoint-fsm-ts" / "src").rglob("*.ts"))
phys = sum(len(p.read_text("utf-8").splitlines()) for p in ts_files)
print(f"    packages/checkpoint-fsm-ts/src: {phys} physical lines")
if phys >= 1500:
    print(f"FAIL: TypeScript SDK exceeded 1,500 physical lines ({phys})", file=sys.stderr)
    sys.exit(1)

pkg = json.loads((root / "packages" / "checkpoint-fsm-ts" / "package.json").read_text("utf-8"))
for key in ("dependencies", "optionalDependencies", "peerDependencies"):
    val = pkg.get(key, {})
    if val:
        print(f"FAIL: @checkpoint-fsm/core {key} must be empty, found: {val}", file=sys.stderr)
        sys.exit(1)
print("    @checkpoint-fsm/core runtime dependencies: 0")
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
    npm run build
    npm run typecheck:test
    CHECKPOINT_FSM_BIN="${TARGET_DIR}/release/checkpoint-fsm" npm test
  )
fi

echo "==> [verify] SVG plate deterministic generator check & release hygiene tests"
python3 -I -B "${ROOT}/scripts/generate_plates.py" --check
python3 -I -B "${ROOT}/scripts/test_plate_hygiene.py"

if [ -f "${ROOT}/scripts/check_svg_headroom.py" ] && [ -d "${ROOT}/assets" ]; then
  echo "==> [verify] SVG embedded WOFF2 headroom & README parity check (100% offline stdlib, -O)"
  python3 -I -B -O "${ROOT}/scripts/check_svg_headroom.py"
fi

echo "==> [verify] fast v0.2 benchmark smoke check"
BENCH_TMP="$(mktemp -d "${TMPDIR:-/tmp}/cfsm-verify-bench-XXXXXX")"
trap 'rm -rf "${BENCH_TMP}"' EXIT
BENCH_JSON="${BENCH_TMP}/smoke.json"
"${TARGET_DIR}/release/checkpoint-fsm" bench --steps 500 --append-iters 20 --checkpoint-interval 16 --dir "${BENCH_TMP}" --format json > "${BENCH_JSON}"
python3 -I -B - "${BENCH_JSON}" <<'PY'
import json
import math
import sys
from pathlib import Path

doc = json.loads(Path(sys.argv[1]).read_text("utf-8"))
for key in (
    "append_full_commits_per_sec",
    "append_normal_commits_per_sec",
    "pure_replay_steps_per_sec",
    "snapshot_resume_ms",
    "delta_snapshot_resume_ms",
    "snapshot_compaction_ms",
    "snapshot_bytes_saved_pct",
    "schema_upcast_ms",
    "saga_rollback_ms",
    "branch_fork_ms",
    "branch_diff_ms",
):
    val = doc.get(key)
    if not isinstance(val, (int, float)) or not math.isfinite(val) or val < 0.0:
        print(f"FAIL: invalid bench metric {key}={val!r}", file=sys.stderr)
        sys.exit(1)
print(
    f"    bench smoke OK (delta_resume={doc['delta_snapshot_resume_ms']}ms, "
    f"compact={doc['snapshot_compaction_ms']}ms, saved={doc['snapshot_bytes_saved_pct']}%, "
    f"upcast={doc['schema_upcast_ms']}ms, saga_rb={doc['saga_rollback_ms']}ms)"
)
PY

echo "==> verify.sh: ALL CHECKS PASSED"
