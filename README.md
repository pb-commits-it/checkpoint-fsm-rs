# `checkpoint-fsm-rs`

**Zero-bloat typed finite-state and event-sourced workflow kernel in Rust (`1,980 LOC`) and TypeScript (`1,197 LOC`, `0` runtime dependencies).**

Build deterministic, `kill -9` crash-resumable, time-travel-debuggable agent loops and backend sagas backed by a single embedded SQLite WAL file—with typed transition exhaustiveness, cryptographic SHA-256 hash-chained journals, metadata-only Git-like branching, and hard integer dollar/token/wall-clock/step budgets.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/architecture-plate-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="assets/architecture-plate.svg" />
  <img alt="checkpoint-fsm-rs architecture: pure algebraic reducer, two-phase SQLite WAL outbox, 7 SIGKILL cutpoints, and bidirectional Rust-TypeScript journal parity" src="assets/architecture-plate.svg" width="100%" />
</picture>

---

## Why This Exists

Most agent and workflow orchestration stacks force an ugly tradeoff: deploy a heavyweight distributed workflow cluster, or import tens of megabytes of untyped dynamic graph wrappers (`TypedDict` state bags, string node routers, I/O embedded directly inside node callbacks, and observability-layer spend trackers that fail to halt runaway loops).

`checkpoint-fsm-rs` takes the opposite approach—an algebraic state-machine kernel:

```text
step(State, Event) -> Result<(State, Vec<Effect>), TransitionError>
```

1. **Pure reducer, impure outbox:** `step()` performs zero I/O, reads no wall clock, and draws no randomness. External tool calls, LLM requests, and API writes are returned as serializable `Effect` values and executed by a two-phase SQLite WAL outbox (`effect_ledger`).
2. **Typed transition exhaustiveness (Rust & TypeScript):**
   - **Rust:** Single-source `declare_edges!` generates both zero-cost compile-time `AllowedEdge<From, To>` witnesses for `TypedMachine<F, P, S>` (verified via `compile_fail` doctests) and the runtime `ALLOWED_EDGES` table enforced on every `Workflow::step()` call. `validate_graph()` checks forward reachability, zero outgoing edges on terminals, and reverse co-reachability to reject non-terminal sink cycles statically.
   - **TypeScript (`@checkpoint-fsm/core`):** Phase-indexed `PhaseHandlers` narrows each handler's input state to `Extract<S, { phase: K }>` and restricts its return state to `Extract<S, { phase: M[K][number] }>`. Returning an illegal target phase or omitting a non-terminal phase fails `tsc --noEmit`; pairing `switch (event.type)` with `assertNever(event)` enforces event exhaustiveness at compile time (verified via `@ts-expect-error` tests).
3. **Provable `SIGKILL` (`kill -9`) recovery:** Every effect executes through a 4-transaction SQLite WAL state machine (`pending -> dispatched -> completed -> applied_seq`) with deterministic domain-separated SHA-256 `idempotency_key`s, verified by a pipe-synchronized OS `SIGKILL` subprocess harness across all 7 crash cutpoints (counting raw executor invocations, deduplication hits, committed side effects, and effect attempts against an unkilled reference run).
4. **Metadata-only Git-like branching & deterministic replay diffing:** Forking any historical step `at_seq` writes a single row in `branches` bound to the parent's `entry_hash` (`fork_hash`) without copying ancestor entries (`O(branch depth)` queries for `CleanEventFork`, plus `O(unapplied effects)` for `RequeueUnapplied` using `cancelled_at_seq` so effects cancelled after `at_seq` are accurately restored). `diff_branches()` computes exact multi-level LCA, first divergence, JSON-path state diffs, emitted effect diffs, and exact budget deltas.
5. **Exact integer hard budgets:** Monetary spend uses integer micro-USD (`$1 = 1,000,000` micro-USD), alongside exact token counts, cumulative recorded execution milliseconds (via an injectable `Clock` trait), and step caps—all bounded to `0..=2^53 - 1` so Rust `u64`, SQLite `i64`, and JavaScript `Number` agree without floating-point drift. Run-level budget ceilings are bound cryptographically into genesis `seq = 0`'s `prev_hash` via `hash_run_header()`.
6. **Bidirectional Rust <-> TypeScript `.sqlite` parity:** Both runtimes share SQLite schema `v1`, an integer-only RFC 8785 UTF-16 code-unit key-sorted canonical JSON subset, and domain-separated SHA-256 hashes. A Rust CLI run can be opened, verified, replayed, forked, and extended in Node 24 TypeScript, then re-verified and diffed back in Rust byte-for-byte.

---

## 2-Minute Quickstart

### Rust CLI & Library (MSRV `1.89.0`+)

```bash
# Build release CLI
cargo build --locked --release

# 1. Run an Agent Code-Fix workflow on 'main' (retry path) + time-travel fork 'alt-plan'
./target/release/checkpoint-fsm demo --db /tmp/demo.sqlite --workflow agent-fix

# 2. Inspect, verify SQLite integrity + full SHA-256 hash chain, and diff branches
./target/release/checkpoint-fsm inspect --db /tmp/demo.sqlite --run demo-agent-fix-1 --branch main
./target/release/checkpoint-fsm verify-journal --db /tmp/demo.sqlite --run demo-agent-fix-1
./target/release/checkpoint-fsm diff --db /tmp/demo.sqlite --run demo-agent-fix-1 main alt-plan

# 3. Run the 7-cutpoint real OS SIGKILL (kill -9) crash-recovery drill
./target/release/checkpoint-fsm kill9-drill

# 4. Run the CPU microbenchmark (200 FULL & 800 NORMAL appends + 10,000-step replay & fork)
./target/release/checkpoint-fsm bench --steps 10000 --append-iters 200
```

Minimal Rust kernel example:

```rust
use checkpoint_fsm::{
    BudgetLimit, BudgetUsage, Journal, PhaseEnum, ReplayMode, StepOutput, TransitionError,
    TypedMachine, Workflow, declare_edges, replay_branch,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum Phase { Init, Running, Done }
impl PhaseEnum for Phase {
    const ALL: &'static [Self] = &[Self::Init, Self::Running, Self::Done];
    fn as_str(self) -> &'static str {
        match self { Self::Init => "Init", Self::Running => "Running", Self::Done => "Done" }
    }
}

struct MyFsm; struct PInit; struct PRunning; struct PDone;
declare_edges! {
    fsm: MyFsm, phase_enum: Phase,
    edges: [
        (PInit, Phase::Init) -> (PRunning, Phase::Running),
        (PRunning, Phase::Running) -> (PDone, Phase::Done),
    ]
}
// TypedMachine::<MyFsm, PInit, ()>::new(()).transition::<PDone>(()); // <-- compile error!
```

### TypeScript SDK (`@checkpoint-fsm/core`, Node `>= 24`, `0` runtime deps)

```bash
cd packages/checkpoint-fsm-ts
npm ci --include=dev
npm run build
npm run typecheck:test   # verifies positive + @ts-expect-error negative exhaustiveness tests
npm test                 # runs unit tests + bidirectional Rust <-> TS shared .sqlite interop
```

```ts
import {
  BudgetLimit, Journal, Runner, VirtualClock,
  assertNever, defineWorkflow, diffBranches, stepOutput, type TransitionMatrix,
} from "@checkpoint-fsm/core";

type Phase = "Intake" | "Working" | "Completed";
type State =
  | { readonly phase: "Intake"; readonly task: string }
  | { readonly phase: "Working"; readonly task: string; readonly attempt: number }
  | { readonly phase: "Completed"; readonly task: string; readonly output: string };
type Event =
  | { readonly type: "Start"; readonly task: string }
  | { readonly type: "Done"; readonly output: string };
type Effect = { readonly type: "RunTool"; readonly attempt: number };

const MATRIX = {
  Intake: ["Working"],
  Working: ["Working", "Completed"],
  Completed: [],
} as const satisfies TransitionMatrix<Phase>;

const workflow = defineWorkflow<Phase, State, Event, Effect, typeof MATRIX>({
  name: "quick-agent",
  phases: ["Intake", "Working", "Completed"],
  matrix: MATRIX,
  initialState: () => ({ phase: "Intake", task: "" }),
  handlers: {
    Intake: (_s, ev) => {
      switch (ev.type) {
        case "Start": return stepOutput({ phase: "Working", task: ev.task, attempt: 1 }, [{ type: "RunTool", attempt: 1 }]);
        case "Done": throw new Error("unexpected Done in Intake");
        default: return assertNever(ev);
      }
    },
    Working: (s, ev) => {
      switch (ev.type) {
        case "Start": return stepOutput({ phase: "Working", task: s.task, attempt: s.attempt + 1 }, []);
        case "Done": return stepOutput({ phase: "Completed", task: s.task, output: ev.output }, []);
        default: return assertNever(ev);
      }
    },
  },
  checkInvariants: () => null,
});
```

---

## Kill-9 (`SIGKILL`) Crash-Recovery Matrix

`checkpoint-fsm kill9-drill` spawns real child worker processes, synchronizes on a stdout pipe token at the exact transaction boundary, delivers OS `SIGKILL` (asserting `ExitStatusExt::signal() == Some(9)`), restarts a fresh worker against the same SQLite WAL database and durable external side-effect ledger, and verifies `PRAGMA integrity_check`, full SHA-256 hash-chain replay, side-effect deduplication, and byte-identical final `state_hash` against an unkilled reference run.

| Scenario | Cutpoint | Durable SQLite State at `SIGKILL` | Recovery Behavior | Verified Result |
|---|---|---|---|---|
| `1` | Mid-uncommitted Tx 1 | Uncommitted `BEGIN IMMEDIATE` rolled back by WAL | Restart re-applies trigger cleanly | `PASS` · `0` lost / `0` dups |
| `2` | Post-Tx 1, pre-dispatch | `journal_entries` committed; effect `pending` | Restart dispatches FIFO effect | `PASS` · `0` lost / `0` dups |
| `3a` | Post-Tx 2, before external I/O | Effect `dispatched`, `applied_seq IS NULL` | `RetryWithIdempotencyKey` executes once | `PASS` · `0` lost / `0` dups |
| `3b` | Post-external side effect, pre-Tx 3 | Effect `dispatched`; external ledger recorded key | Retry sends identical `idempotency_key`; external dedupe hits (`count == 1`) | `PASS` · `0` lost / `0` dups |
| `3c` | Post-Tx 2 under fail-closed policy | Effect `dispatched`, `applied_seq IS NULL` | `FailOnAmbiguousDispatch` cancels remaining pending effects, halts `halted_ambiguous` | `PASS` · fail-closed halt |
| `4` | Post-Tx 3, pre-Tx 4 | Effect `completed` with `outcome_event_json`, `applied_seq IS NULL` | Folds recorded outcome directly; **never re-executes** (`attempts == 1`) | `PASS` · `0` lost / `0` dups |
| `5` | Post-Tx 4 | `applied_seq` set, next `journal_entries` row durable | Advances directly to next FIFO effect or terminal state | `PASS` · `0` lost / `0` dups |

---

## Measured Footprint & CPU Performance

All benchmarks below were measured on `checkpoint-fsm-rs` `v0.1.0` on a single `Linux x86_64` host with local `ext4` NVMe storage (`PRAGMA journal_mode = WAL`), reproduced via `./scripts/benchmark_comparison.sh`. **GPU: not measured** (CPU-only SQLite WAL kernel).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/benchmark-plate-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="assets/benchmark-plate.svg" />
  <img alt="Measured footprint and CPU performance of checkpoint-fsm-rs vs LangGraph 1.3.6 on ext4 NVMe" src="assets/benchmark-plate.svg" width="100%" />
</picture>

### Footprint & 100-Step Comparison vs Heavyweight Orchestration Baseline

Baseline installed into an isolated Python 3.12 virtual environment via `uv`: `langgraph 1.3.6`, `langgraph-checkpoint-sqlite 3.2.0`, `langgraph-checkpoint 4.4.2`, `langchain-core 1.9.6`, `pydantic 2.14.4` (`41` installed distributions). Subprocess timing metrics for LangGraph and TypeScript report the median of `n = 3` fresh process invocations (`Peak RSS` reports max `VmHWM` across those `3` runs); Rust `100`-step WAL timings report `n = 1` end-to-end `100`-commit run per `synchronous` mode from `checkpoint-fsm bench`.

| Metric | `LangGraph 1.3.6` (`41` pkgs) | `checkpoint-fsm` Rust Core + CLI | `@checkpoint-fsm/core` TypeScript (`0` deps) | Measured Ratio |
|---|---:|---:|---:|---:|
| **Unpacked install footprint** | `55.09 MB` (`52.54 MiB`, `55,094,481 B` `site-packages`) | `2.08 MiB` (`2.18 MB`, `2,181,552 B` stripped static binary + bundled SQLite) | `65.4 KB` (`63.89 KiB`, `65,420 B` `dist/`) | **`842.2x` smaller** (TS) · `25.3x` smaller (Rust binary, by bytes) |
| **Runtime source LOC (physical)** | `492,886 LOC` (`site-packages`) / `137,386 LOC` (direct `langgraph*` + `langchain_core*`) | `1,980 LOC` (`1,873` SLOC) | `1,197 LOC` (`1,105` SLOC) | **`248.9x` / `69.4x`** (Rust) · **`411.8x` / `114.8x`** (TS) |
| **Runtime dependencies** | `41` installed packages | `5` direct crates (bundled SQLite) | `0` (`"dependencies": {}`) | zero-dep TS runtime |
| **Cold import / startup latency** | `671.9 ms` (`671.85 ms`, median `n = 3`) | `not measured` (compiled native binary; no module import step) | `7.38 ms` (`node:sqlite`, median `n = 3`) | **`91.0x` faster** (TS vs LangGraph) |
| **Peak RSS (VmHWM)** | `82.0 MiB` (`83,976 KiB`) | `17.8 MiB` (`18,184 KiB`) | `67.7 MiB` (`69,332 KiB`, Node 24 V8) | **`4.6x` lower** (Rust vs LangGraph) |
| **100-step SQLite WAL run (`synchronous = FULL`)** | `1045.57 ms` (median `n = 3`) | `99.01 ms` (`n = 1`) | `109.82 ms` (median `n = 3`) | **`10.6x` faster** (Rust) · `9.5x` faster (TS) |
| **100-step SQLite WAL run (`synchronous = NORMAL`)** | `152.30 ms` (median `n = 3`) | `20.17 ms` (`n = 1`) | `30.24 ms` (median `n = 3`) | **`7.6x` faster** (Rust) · `5.0x` faster (TS) |

### Rust Kernel Throughput & Latency (`Linux x86_64`, `ext4` NVMe, `checkpoint_interval = 16`)

Sample counts are separated by operation (`./target/release/checkpoint-fsm bench --steps 10000 --append-iters 200 --checkpoint-interval 16`): single-step WAL append microbenchmarks sample `n = 200` `FULL` commits and `n = 800` `NORMAL` commits (`4 × append_iters`), whereas replay, snapshot resume, and O(1) fork operate on a separate `10,000`-step journal (`seq = 1..=10,000`).

| Operation | Sample / Population | Measured Result | Detail |
|---|---|---:|---|
| **Durable WAL append (`synchronous = FULL`)** | `n = 200` sequential commits | **`1,197.2/s`** (`1,197.19 commits/s`) | median `0.809 ms` · p95 `1.255 ms` (real NVMe `fdatasync`) |
| **WAL append (`synchronous = NORMAL`)** | `n = 800` sequential commits | **`10,870.2/s`** (`10,870.21 commits/s`) | median `0.084 ms` · p95 `0.122 ms` |
| **Full cryptographic audit replay** | `10,000`-step journal (median `n = 3` replays) | **`197,454 steps/s`** (`197,453.95 steps/s`) | `50.64 ms` total (verifies every SHA-256 hash, snapshot, monotonicity, status) |
| **Snapshot-accelerated resume** | `seq = 9,999` of `10,000`-step journal (median `n = 15`) | **`0.104 ms`** | `15` tail steps replayed from `seq = 9,984` (`487x` faster than `50.64 ms` full replay) |
| **Metadata-only branch fork** | `seq = 5,000` of `10,000`-step journal (median `n = 10` forks) | **`0.026 ms`** | single `branches` row + `fork_hash` check (`26` microseconds) |
| **Multi-branch LCA replay diff** | `2 × 100`-step branches, `lca_seq = 50` (`200` audited steps, median `n = 5`) | **`1.987 ms`** | full audit of both branches + JSON-path state diff + budget delta |
| **Kill-9 subprocess recovery drill** | `7` crash cutpoints (`./target/release/checkpoint-fsm kill9-drill`) | **`7/7` PASS** | real OS `SIGKILL` (signal `9`), `0` lost events, `0` duplicate side effects |

> **Reproducibility note:** Absolute WAL append and replay timings depend on host CPU, storage `fdatasync` latency, and concurrent system load; run `./scripts/benchmark_comparison.sh` to measure on your own hardware.

### Transparent LOC Breakdown

| Component | Physical Lines | Non-comment/Non-blank SLOC |
|---|---:|---:|
| `crates/checkpoint-fsm/src/` (Rust core kernel) | `1,980` | `1,873` |
| `packages/checkpoint-fsm-ts/src/` (TypeScript core SDK) | `1,197` | `1,105` |
| `crates/checkpoint-fsm-cli/src/` (CLI, reference workflows, kill-9 drill, bench) | `2,304` | `2,176` |
| Rust integration & property tests (`crates/*/tests/`) | `2,248` | `2,073` |

### Reproduce All Measurements

```bash
# Full reproducible comparison (builds Rust release + TS dist + isolated LangGraph venv)
./scripts/benchmark_comparison.sh /tmp/checkpoint-fsm-bench.json

# Direct Rust kernel microbenchmark (200 FULL & 800 NORMAL appends + 10,000-step replay & fork)
./target/release/checkpoint-fsm bench --steps 10000 --append-iters 200 --checkpoint-interval 16 --format json

# Regenerate or verify light & dark SVG plates (defaults to assets/benchmark-data.json)
python3 scripts/generate_plates.py
python3 scripts/generate_plates.py --check

# Regenerate light & dark SVG plates from your own run
python3 scripts/generate_plates.py --bench-json /tmp/checkpoint-fsm-bench.json
```

---

## Local Verification & Security Checks

All verification runs locally with zero external CI service dependencies:

```bash
# Format, clippy & tests on MSRV 1.89.0 AND stable, release build, core LOC gates,
# TypeScript build/strict typecheck/unit/Rust<->TS interop, and SVG WOFF2 headroom + README parity
./scripts/verify.sh

# gitleaks git+dir secret scan, cargo-audit (0 vulnerabilities),
# npm audit --omit=dev --audit-level=high, and offline-asset/key-header check
./scripts/security.sh
```

---

## Tradeoffs & Limitations

- **Integrity threat model (unkeyed SHA-256):** The hash chain covers **committed journal entries, snapshots, branch `fork_hash` links, and the run header** (`workflow_name`, `budget_limit`, `checkpoint_interval`), plus `FullAudit` monotonicity/budget/status verification. It provides tamper detection against accidental corruption and naive edits to committed history, **not** cryptographic authenticity against an adversary with arbitrary SQLite write access (who could rewrite the chain or modify uncommitted `effect_ledger` outcomes / non-budget runner halt statuses such as `halted_error` or `halted_ambiguous` before folding). To defend against a malicious writer, anchor the tip `entry_hash` externally (e.g., a signed checkpoint or append-only transparency log).
- **Budget overshoot bounded by `estimate_effect()`:** Pre-dispatch admission checks `spent + estimate <= limit`; if a workflow leaves `estimate_effect()` at its `ZERO` default, the runner allows a `ZERO`-estimated effect to dispatch (including under a `0` cap) and halts cleanly after at most one in-flight effect's actual overshoot (`halted_budget`), cancelling all subsequent queued effects. Implement `estimate_effect()` for strict pre-dispatch ceiling admission.
- **Single active runner per branch:** SQLite WAL + `PRAGMA busy_timeout = 5000` + `BEGIN IMMEDIATE` serializes writers cleanly, but two live runners driving the *same* `(run_id, branch_id)` concurrently could misclassify each other's in-flight `dispatched` effects as crashed. Coordinate one active runner per branch (fork separate branches for parallel exploration).
- **OS `SIGKILL` vs physical power-loss faults:** The 7-cutpoint drill proves crash safety under OS process termination (`kill -9`) against SQLite WAL `synchronous = FULL`, not storage controller firmware that ignores `fdatasync` barriers during physical power loss.
- **Integer-only RFC 8785 canonical JSON subset (`[-2^53+1, 2^53-1]`):** To guarantee cross-language SHA-256 parity between Rust, SQLite (`i64`), and JavaScript (`Number`) without float formatting drift, v1 canonical JSON forbids fractional/non-finite floats and integers outside `[-2^53 + 1, 2^53 - 1]`. Store monetary values in integer micro-USD and fractional metrics in scaled integers (e.g., basis points).
- **Node.js `>= 24` for TypeScript SQLite journals:** `@checkpoint-fsm/core` achieves `0` runtime npm dependencies by using Node 24's built-in `node:sqlite` (`DatabaseSync`). Older Node versions require a polyfill or running the Rust binary.
- **MSRV `1.89.0`:** Pinned to `1.89.0` because `rusqlite 0.44.0` (`libsqlite3-sys 0.41.0`) resolves `RUSTSEC-2026-0459` (affecting `libsqlite3-sys < 0.39.0`) with zero `cargo-audit` vulnerabilities.

## License

MIT — see [`LICENSE`](LICENSE). Bundled SVG plate fonts (`Instrument Serif`, `Inter Tight`, `Checkpoint Mono`) are licensed under the SIL Open Font License 1.1 — see [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) and `assets/fonts/LICENSE-*.txt`.
