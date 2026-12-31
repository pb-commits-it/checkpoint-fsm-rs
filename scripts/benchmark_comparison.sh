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

OFFLINE_BASELINE=""
OUT_PATH=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --offline-baseline)
      if [ "$#" -lt 2 ]; then
        echo "FAIL: --offline-baseline requires a JSON file path" >&2
        exit 1
      fi
      OFFLINE_BASELINE="$2"
      shift 2
      ;;
    -h|--help)
      echo "Usage: $0 [--offline-baseline <baseline.json>] [output.json]" >&2
      exit 0
      ;;
    *)
      if [ -n "${OUT_PATH}" ]; then
        echo "FAIL: unexpected extra argument: $1" >&2
        exit 1
      fi
      OUT_PATH="$1"
      shift
      ;;
  esac
done

CARGO_OFFLINE_ARGS=()
NPM_OFFLINE_ARGS=()
if [ "${CARGO_NET_OFFLINE:-}" = "true" ] || [ -n "${OFFLINE_BASELINE}" ]; then
  CARGO_OFFLINE_ARGS+=(--offline)
  NPM_OFFLINE_ARGS+=(--offline)
fi

export UV_PYTHON="3.12"

TMP_DIR="$(mktemp -d "${BENCH_DIR:-/tmp}/cfsm-bench-XXXXXX")"
export TMPDIR="${TMP_DIR}"
cleanup() { rm -rf "${TMP_DIR}"; }
trap cleanup EXIT

echo "==> [bench] Building release Rust CLI and TypeScript SDK" >&2
cargo +stable build "${CARGO_OFFLINE_ARGS[@]}" --locked --workspace --release >&2
(
  cd "${ROOT}/packages/checkpoint-fsm-ts"
  if [ ! -d node_modules ] || [ ! -x node_modules/.bin/tsc ]; then
    npm ci "${NPM_OFFLINE_ARGS[@]}" --include=dev --no-audit --no-fund >&2
  fi
  npm run build >&2
)

echo "==> [bench] Running Rust checkpoint-fsm bench (10,000 steps) on $(df -T "${TMP_DIR}" | awk 'NR==2{print $2}')" >&2
RUST_BENCH_JSON="${TMP_DIR}/rust_bench.json"
"${TARGET_DIR}/release/checkpoint-fsm" bench --steps 10000 --append-iters 200 --checkpoint-interval 16 --dir "${TMP_DIR}" --format json > "${RUST_BENCH_JSON}"

echo "==> [bench] Measuring TypeScript SDK footprint & 100-step SQLite WAL run" >&2
TS_BENCH_JSON="${TMP_DIR}/ts_bench.json"
node --no-warnings=ExperimentalWarning - "${ROOT}" > "${TS_BENCH_JSON}" <<'JS'
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { execFileSync } = require("node:child_process");

const root = process.argv[2];
const tsRoot = path.join(root, "packages", "checkpoint-fsm-ts");
const distDir = path.join(tsRoot, "dist");
const srcDir = path.join(tsRoot, "src");

function dirBytes(dir) {
  let total = 0;
  for (const ent of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, ent.name);
    total += ent.isDirectory() ? dirBytes(p) : fs.statSync(p).size;
  }
  return total;
}

function countLines(dir, ext) {
  let phys = 0;
  let sloc = 0;
  for (const ent of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, ent.name);
    if (ent.isDirectory()) {
      const sub = countLines(p, ext);
      phys += sub.phys;
      sloc += sub.sloc;
    } else if (ent.name.endsWith(ext)) {
      const raw = fs.readFileSync(p, "utf8");
      const lines = raw.length === 0 ? [] : raw.replace(/\r?\n$/, "").split(/\r?\n/);
      phys += lines.length;
      for (const l of lines) {
        const s = l.trim();
        if (s && !s.startsWith("//")) sloc++;
      }
    }
  }
  return { phys, sloc };
}

const pkg = JSON.parse(fs.readFileSync(path.join(tsRoot, "package.json"), "utf8"));
const runtimeDeps = Object.keys(pkg.dependencies || {}).length;
const distBytes = dirBytes(distDir);
const srcLoc = countLines(srcDir, ".ts");

const probeScript = `
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
const tImport0 = performance.now();
const mod = await import(${JSON.stringify(path.join(distDir, "index.js"))});
const importMs = performance.now() - tImport0;

const wf = mod.defineWorkflow({
  name: "ts-bench",
  phases: ["Init", "Run", "Done"],
  matrix: { Init: ["Run"], Run: ["Run", "Done"], Done: [] },
  initialState: () => ({ phase: "Init", n: 0 }),
  handlers: {
    Init: () => mod.stepOutput({ phase: "Run", n: 1 }, []),
    Run: (s, ev) => ev.stop ? mod.stepOutput({ phase: "Done", n: s.n + 1 }, []) : mod.stepOutput({ phase: "Run", n: s.n + 1 }, []),
  },
  checkInvariants: () => null,
});

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "cfsm-ts-b-"));
const runOnce = (syncNormal) => {
  const db = path.join(tmp, syncNormal ? "n.sqlite" : "f.sqlite");
  const t0 = performance.now();
  const j = mod.Journal.open(db);
  if (syncNormal) j.rawDb().exec("PRAGMA synchronous = NORMAL;");
  j.createRun(wf, "r1", mod.BudgetLimit.UNLIMITED, 16, 1000);
  j.appendStep(wf, "r1", "main", { stop: false }, mod.ZERO_USAGE, 1001);
  for (let i = 1; i <= 98; i++) {
    j.appendStep(wf, "r1", "main", { stop: false }, { cost_micro_usd: 50, input_tokens: 20, output_tokens: 10, wall_clock_ms: 1 }, 1001 + i);
  }
  j.appendStep(wf, "r1", "main", { stop: true }, mod.ZERO_USAGE, 1100);
  j.close();
  return performance.now() - t0;
};
const fullMs = runOnce(false);
const normalMs = runOnce(true);
fs.rmSync(tmp, { recursive: true, force: true });
let rssKib = null;
try {
  const st = fs.readFileSync("/proc/self/status", "utf8");
  const m = st.match(/^VmHWM:\\s+(\\d+)/m);
  if (m) rssKib = Number(m[1]);
} catch {}
console.log(JSON.stringify({ importMs, fullMs, normalMs, rssKib }));
`;

const runs = [];
for (let k = 0; k < 3; k++) {
  const out = execFileSync(process.execPath, ["--no-warnings=ExperimentalWarning", "--input-type=module", "-e", probeScript], {
    encoding: "utf8",
  });
  runs.push(JSON.parse(out.trim()));
}
const med = (arr) => { const s = [...arr].sort((a, b) => a - b); return Math.round(s[Math.floor(s.length / 2)] * 100) / 100; };
console.log(JSON.stringify({
  runtime_deps: runtimeDeps,
  dist_bytes: distBytes,
  src_physical_lines: srcLoc.phys,
  src_sloc: srcLoc.sloc,
  cold_import_ms: med(runs.map((r) => r.importMs)),
  hundred_step_full_ms: med(runs.map((r) => r.fullMs)),
  hundred_step_normal_ms: med(runs.map((r) => r.normalMs)),
  peak_rss_kib: Math.max(...runs.map((r) => r.rssKib || 0)),
}, null, 2));
JS

LG_BENCH_JSON="${TMP_DIR}/lg_bench.json"
if [ -n "${OFFLINE_BASELINE}" ]; then
  echo "==> [bench] Reusing committed LangGraph baseline from ${OFFLINE_BASELINE} (--offline-baseline)" >&2
  python3 -I -B - "${OFFLINE_BASELINE}" "${LG_BENCH_JSON}" <<'PY'
import json
import sys
from pathlib import Path

src = json.loads(Path(sys.argv[1]).read_text("utf-8"))
lg = src.get("langgraph_baseline")
if not isinstance(lg, dict):
    raise SystemExit(f"FAIL: {sys.argv[1]} missing langgraph_baseline object")
Path(sys.argv[2]).write_text(json.dumps(lg, indent=2), "utf-8")
PY
else
  echo "==> [bench] Creating isolated scratch venv with langgraph + langgraph-checkpoint-sqlite" >&2
  VENV_DIR="${TMP_DIR}/lg-venv"
  uv venv --python 3.12 "${VENV_DIR}" >&2
  uv pip install --python "${VENV_DIR}/bin/python" "langgraph==1.3.6" "langgraph-checkpoint-sqlite==3.2.0" >&2

  "${VENV_DIR}/bin/python" -I -B - > "${LG_BENCH_JSON}" <<'PY'
import importlib.metadata as md
import json
import statistics
import subprocess
import sys
import sysconfig
from pathlib import Path

site_dir = Path(sysconfig.get_path("purelib"))
total_bytes = 0
total_py_lines = 0
direct_py_lines = 0
direct_prefixes = ("langgraph", "langchain_core")

for p in site_dir.rglob("*"):
    if p.is_file():
        total_bytes += p.stat().st_size
        if p.suffix == ".py":
            rel_top = p.relative_to(site_dir).parts[0]
            try:
                n = len(p.read_text("utf-8", errors="ignore").splitlines())
            except OSError:
                n = 0
            total_py_lines += n
            if any(rel_top == pref or rel_top.startswith(pref + "_") for pref in direct_prefixes):
                direct_py_lines += n

dists = sorted(md.distributions(), key=lambda d: (d.metadata["Name"] or "").lower())
versions = {}
for name in ("langgraph", "langgraph-checkpoint-sqlite", "langgraph-checkpoint", "langchain-core", "pydantic"):
    try:
        versions[name] = md.version(name)
    except md.PackageNotFoundError:
        pass

probe_code = r'''
import json, sqlite3, tempfile, time
from pathlib import Path
from typing import TypedDict

t0 = time.perf_counter()
from langgraph.graph import StateGraph, END
from langgraph.checkpoint.sqlite import SqliteSaver
import_ms = (time.perf_counter() - t0) * 1000.0

class S(TypedDict):
    n: int

def tick(state: S) -> S:
    return {"n": state["n"] + 1}

def route(state: S) -> str:
    return END if state["n"] >= 100 else "tick"

def run_100(sync_mode: str) -> float:
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "lg.sqlite"
        t_start = time.perf_counter()
        conn = sqlite3.connect(str(db), check_same_thread=False)
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute(f"PRAGMA synchronous = {sync_mode};")
        saver = SqliteSaver(conn)
        g = StateGraph(S)
        g.add_node("tick", tick)
        g.set_entry_point("tick")
        g.add_conditional_edges("tick", route)
        app = g.compile(checkpointer=saver)
        res = app.invoke({"n": 0}, config={"configurable": {"thread_id": "t1"}, "recursion_limit": 200})
        if res["n"] != 100:
            raise RuntimeError(f"unexpected langgraph final state n={res['n']}")
        conn.close()
        return (time.perf_counter() - t_start) * 1000.0

full_ms = run_100("FULL")
normal_ms = run_100("NORMAL")
rss_kib = None
try:
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            rss_kib = int(line.split()[1])
            break
except OSError:
    pass
print(json.dumps({"import_ms": import_ms, "full_ms": full_ms, "normal_ms": normal_ms, "rss_kib": rss_kib}))
'''

runs = []
for _ in range(3):
    out = subprocess.check_output([sys.executable, "-I", "-B", "-c", probe_code], text=True)
    runs.append(json.loads(out.strip()))

print(json.dumps({
    "versions": versions,
    "installed_packages": len(dists),
    "site_packages_bytes": total_bytes,
    "site_packages_py_lines": total_py_lines,
    "direct_packages_py_lines": direct_py_lines,
    "cold_import_ms": round(statistics.median(r["import_ms"] for r in runs), 2),
    "hundred_step_full_ms": round(statistics.median(r["full_ms"] for r in runs), 2),
    "hundred_step_normal_ms": round(statistics.median(r["normal_ms"] for r in runs), 2),
    "peak_rss_kib": max(r["rss_kib"] or 0 for r in runs),
}, indent=2))
PY
fi

COMBINED="$(python3 -I -B - "${ROOT}" "${RUST_BENCH_JSON}" "${TS_BENCH_JSON}" "${LG_BENCH_JSON}" <<'PY'
import json
import platform
import sys
import tomllib
from pathlib import Path

root = Path(sys.argv[1])
rust_bench = json.loads(Path(sys.argv[2]).read_text("utf-8"))
ts_bench = json.loads(Path(sys.argv[3]).read_text("utf-8"))
lg_bench = json.loads(Path(sys.argv[4]).read_text("utf-8"))

def loc_stats(glob_paths):
    phys = sloc = 0
    for p in sorted(glob_paths):
        lines = p.read_text("utf-8").splitlines()
        phys += len(lines)
        for l in lines:
            s = l.strip()
            if s and not s.startswith("//"):
                sloc += 1
    return {"physical_lines": phys, "sloc": sloc}

rust_core_loc = loc_stats((root / "crates" / "checkpoint-fsm" / "src").rglob("*.rs"))
rust_cli_loc = loc_stats((root / "crates" / "checkpoint-fsm-cli" / "src").rglob("*.rs"))
rust_tests_loc = loc_stats(
    list((root / "crates" / "checkpoint-fsm" / "tests").rglob("*.rs"))
    + list((root / "crates" / "checkpoint-fsm-cli" / "tests").rglob("*.rs"))
)

cargo_toml = tomllib.loads((root / "Cargo.toml").read_text("utf-8"))
crate_version = cargo_toml["workspace"]["package"]["version"]
host_platform = f"{platform.system()} {platform.machine()}"

ratios = {
    "ts_dist_vs_langgraph_site_packages_x": round(lg_bench["site_packages_bytes"] / max(1, ts_bench["dist_bytes"]), 1),
    "rust_bin_vs_langgraph_site_packages_x": round(lg_bench["site_packages_bytes"] / max(1, rust_bench["binary_size_bytes"]), 1),
    "rust_core_loc_vs_langgraph_site_py_loc_x": round(lg_bench["site_packages_py_lines"] / max(1, rust_core_loc["physical_lines"]), 1),
    "ts_core_loc_vs_langgraph_site_py_loc_x": round(lg_bench["site_packages_py_lines"] / max(1, ts_bench["src_physical_lines"]), 1),
    "rust_core_loc_vs_langgraph_direct_py_loc_x": round(lg_bench["direct_packages_py_lines"] / max(1, rust_core_loc["physical_lines"]), 1),
    "rust_100step_full_speedup_vs_langgraph_x": round(lg_bench["hundred_step_full_ms"] / max(0.01, rust_bench["hundred_step_full_ms"]), 1),
    "rust_100step_normal_speedup_vs_langgraph_x": round(lg_bench["hundred_step_normal_ms"] / max(0.01, rust_bench["hundred_step_normal_ms"]), 1),
    "rust_rss_vs_langgraph_x": round(lg_bench["peak_rss_kib"] / max(1, rust_bench["peak_rss_kib"] or 1), 1),
}

out = {
    "crate_version": crate_version,
    "platform": host_platform,
    "gpu_measured": "not measured",
    "loc_breakdown": {
        "rust_core": rust_core_loc,
        "rust_cli": rust_cli_loc,
        "rust_tests": rust_tests_loc,
        "ts_core": {"physical_lines": ts_bench["src_physical_lines"], "sloc": ts_bench["src_sloc"]},
    },
    "rust": rust_bench,
    "typescript": ts_bench,
    "langgraph_baseline": lg_bench,
    "ratios": ratios,
}
print(json.dumps(out, indent=2))
PY
)"

if [ -n "${OUT_PATH}" ]; then
  printf '%s\n' "${COMBINED}" > "${OUT_PATH}"
  echo "==> [bench] Wrote comparison report to ${OUT_PATH}" >&2
else
  printf '%s\n' "${COMBINED}"
fi
