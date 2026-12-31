# `checkpoint-fsm-rs`

**Zero-bloat typed finite-state and event-sourced workflow kernel in Rust (`3,785 LOC`) and TypeScript (`1,486 LOC`, `0` runtime dependencies).**

Build deterministic, `kill -9` crash-resumable, time-travel-debuggable agent loops and backend sagas backed by a single embedded SQLite WAL file—with typed transition exhaustiveness, cryptographic SHA-256 hash-chained journals, versioned `v1 -> v2` schema migration & read-only payload upcasting, bounded delta snapshot compaction, journaled LIFO saga compensation, transition-trace diff/visualization, zero-mutation storage health diagnostics, metadata-only Git-like branching, and hard integer dollar/token/wall-clock/step budgets.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/architecture-plate-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="assets/architecture-plate.svg" />
  <img alt="checkpoint-fsm-rs architecture: pure algebraic reducer, two-phase SQLite WAL outbox, 10 SIGKILL cutpoints, saga compensation, and bidirectional Rust-TypeScript v1/v2 journal parity" src="assets/architecture-plate.svg" width="100%" />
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
3. **Provable `SIGKILL` (`kill -9`) recovery (10 real OS cutpoints):** Every effect executes through a 4-transaction SQLite WAL state machine (`pending -> dispatched -> completed -> applied_seq`) with deterministic domain-separated SHA-256 `idempotency_key`s, verified across 7 runner cutpoints plus 3 WAL-spilled snapshot compaction cutpoints (`AfterDeltaInsertBeforeDelete`, `AfterDeleteBeforeCommit`, `PostCommit`).
4. **Versioned schema migration (`v1 -> v2`), workflow schema binding & read-only upcasting:** Existing `v1` journals open non-mutatingly with frozen `v1` hash domains; `migrate_to_latest()` verifies every branch's hash chain before applying transactional additive `v2` DDL and recording a deterministic `checkpoint-fsm:v2:migration` receipt. `Workflow::STATE_SCHEMA_VERSION` (default `1`) is enforced fail-closed on append, runner, and exact replay in both Rust and TypeScript, while `replay_branch_upcast()` projects older runs through registered `PayloadUpcaster` hops read-only.
5. **Bounded snapshot compaction & single-hop incremental deltas:** `compact_snapshots()` bounds full snapshot retention (`CompactionPolicy`), preserves transitive fork anchors, and converts pruned full snapshots into single-hop `snapshot_deltas` bound by `ON DELETE RESTRICT` foreign keys and `checkpoint-fsm:v2:delta` SHA-256 hashes—reducing serialized snapshot payload bytes by **`90.99%`** on realistic agent contexts while verifying every reconstructed state against the hash-chained `journal_entries.state_hash`.
6. **Journaled runner-driven saga compensation:** `begin_saga_rollback()` atomically freezes an `Active` branch in place (cancelling pending forward effects and marking completed-but-unapplied rows applied), while `fork_for_rollback()` forks only already-halted branches (`HaltedError` / `HaltedAmbiguous`) via `CleanEventFork` and refuses unfrozen `Active`, `Completed`, or `HaltedBudget` sources so forward work can never race with rollback. Both entry points route in-doubt `dispatched` forward effects fail-closed to terminal `NeedsReconciliation` and drive strict LIFO compensation through the standard runner with global origin-effect deduplication (`compensation_claims`, `checkpoint-fsm:v2:compensation`) and journal-verified sibling claim proofs (`SiblingClaimPolicy`).
7. **Transition-trace diff, allowlist-escaped visualizer & zero-mutation storage health:** `diff_transition_traces()` aligns branches across LCA and divergence rows; `export_run_dag()`, `export_workflow_graph()`, and `render_trace_diff()` emit sanitized DOT (strict allowlist `&#<dec>;` entity encoding with zero raw backslashes or quotes), Mermaid (strict allowlist `#<dec>;` encoding), and JSON graphs with sequential `n0..nN` node IDs. `Journal::inspect_storage_health()` and `checkpoint-fsm verify-journal [--deep]` inspect a bounded private `0o700` temp copy read-only (`SQLITE_OPEN_READ_ONLY`, `PRAGMA query_only = ON`) without ever mutating or creating `.sqlite`, `-wal`, or `-shm` beside the source file.
8. **Exact integer hard budgets & bidirectional Rust <-> TypeScript parity:** Monetary spend uses integer micro-USD (`$1 = 1,000,000` micro-USD) alongside exact tokens, cumulative recorded execution milliseconds (`Clock` trait), and step caps—all bounded to `0..=2^53 - 1`. Both runtimes share SQLite schemas `v1` and `v2`, an integer-only RFC 8785 UTF-16 code-unit key-sorted canonical JSON subset, and domain-separated SHA-256 hashes.

---

## 2-Minute Quickstart

### Rust CLI & Library (MSRV `1.89.0`+)

```bash
# Build release CLI
cargo build --locked --release

# 1. Run an Agent Code-Fix workflow on 'main' (retry path) + time-travel fork 'alt-plan'
./target/release/checkpoint-fsm demo --db /tmp/demo.sqlite --workflow agent-fix

# 2. Inspect, verify storage health + full SHA-256 hash chain (zero-mutation temp copy), and diff branches
./target/release/checkpoint-fsm inspect --db /tmp/demo.sqlite --run demo-agent-fix-1 --branch main
./target/release/checkpoint-fsm verify-journal --db /tmp/demo.sqlite --run demo-agent-fix-1 --deep
./target/release/checkpoint-fsm diff --db /tmp/demo.sqlite --run demo-agent-fix-1 main alt-plan
./target/release/checkpoint-fsm trace-diff --db /tmp/demo.sqlite --run demo-agent-fix-1 main alt-plan --format mermaid

# 3. Export run branch DAG or static workflow graph (DOT / Mermaid / JSON)
./target/release/checkpoint-fsm viz --db /tmp/demo.sqlite --run demo-agent-fix-1 --format dot
./target/release/checkpoint-fsm viz --workflow-graph travel-saga --format mermaid

# 4. Migrate a v1 journal to v2 and compact snapshots into incremental deltas
./target/release/checkpoint-fsm migrate --db /tmp/demo.sqlite
./target/release/checkpoint-fsm compact --db /tmp/demo.sqlite --run demo-agent-fix-1 --keep-full 2 --as-deltas

# 5. Run the Travel Booking Saga workflow (fails car reservation) and execute journaled LIFO rollback
./target/release/checkpoint-fsm demo --db /tmp/travel.sqlite --workflow travel-saga
./target/release/checkpoint-fsm compensate --db /tmp/travel.sqlite --run demo-travel-saga-1 --dry-run
./target/release/checkpoint-fsm compensate --db /tmp/travel.sqlite --run demo-travel-saga-1

# 6. Run the 7-cutpoint real OS SIGKILL (kill -9) runner recovery drill
./target/release/checkpoint-fsm kill9-drill

# 7. Run the CPU microbenchmark (appends, 10,000-step replay, delta compaction, upcast, saga rollback, fork/diff)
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
npm test                 # runs unit tests + bidirectional Rust <-> TS shared .sqlite interop (v1 & v2)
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
  stateSchemaVersion: 1,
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

`checkpoint-fsm kill9-drill` and `tests/compaction_and_deltas.rs` spawn real child worker processes, synchronize on a stdout pipe token at the exact transaction boundary, deliver OS `SIGKILL` (asserting `ExitStatusExt::signal() == Some(9)`), restart a fresh worker against the same SQLite WAL database, and verify `PRAGMA integrity_check`, `PRAGMA foreign_key_check`, full SHA-256 hash-chain replay, side-effect deduplication, and byte-identical final `state_hash` against an unkilled reference run.

| Scenario | Cutpoint | Durable SQLite State at `SIGKILL` | Recovery Behavior | Verified Result |
|---|---|---|---|---|
| `Runner 1` | Mid-uncommitted Tx 1 | Uncommitted `BEGIN IMMEDIATE` rolled back by WAL | Restart re-applies trigger cleanly | `PASS` · `0` lost / `0` dups |
| `Runner 2` | Post-Tx 1, pre-dispatch | `journal_entries` committed; effect `pending` | Restart dispatches FIFO effect | `PASS` · `0` lost / `0` dups |
| `Runner 3a` | Post-Tx 2, before external I/O | Effect `dispatched`, `applied_seq IS NULL` | `RetryWithIdempotencyKey` executes once | `PASS` · `0` lost / `0` dups |
| `Runner 3b` | Post-external side effect, pre-Tx 3 | Effect `dispatched`; external ledger recorded key | Retry sends identical `idempotency_key`; external dedupe hits (`count == 1`) | `PASS` · `0` lost / `0` dups |
| `Runner 3c` | Post-Tx 2 under fail-closed policy | Effect `dispatched`, `applied_seq IS NULL` | `FailOnAmbiguousDispatch` cancels remaining pending effects, halts `halted_ambiguous` | `PASS` · fail-closed halt |
| `Runner 4` | Post-Tx 3, pre-Tx 4 | Effect `completed` with `outcome_event_json`, `applied_seq IS NULL` | Folds recorded outcome directly; **never re-executes** (`attempts == 1`) | `PASS` · `0` lost / `0` dups |
| `Runner 5` | Post-Tx 4 | `applied_seq` set, next `journal_entries` row durable | Advances directly to next FIFO effect or terminal state | `PASS` · `0` lost / `0` dups |
| `Compact 1` | After delta insert, before delete (`cache_size = 1` WAL spill) | Dirty uncommitted delta frames spilled to `-wal` | WAL rolls back cleanly; original full snapshots intact, `0` deltas | `PASS` · atomic rollback |
| `Compact 2` | After snapshot delete, before commit (`cache_size = 1` WAL spill) | Dirty insert + delete frames spilled to `-wal` | WAL rolls back cleanly; all full snapshots intact, `FullAudit` matches | `PASS` · atomic rollback |
| `Compact 3` | Immediately after `COMMIT` | Compacted deltas + pruned snapshots durable in WAL | Re-open verifies deltas present, pruned snapshots gone, identical `FullAudit` | `PASS` · durable compaction |

---

## Measured Footprint & CPU Performance

All `checkpoint-fsm-rs` `v0.2.0` measurements below were captured on `Linux x86_64` with local `ext4` NVMe storage (`PRAGMA journal_mode = WAL`) via `./scripts/benchmark_comparison.sh --offline-baseline assets/benchmark-data.json assets/benchmark-data.json`, reusing the committed same-host `LangGraph 1.3.6` baseline offline. **GPU: not measured** (CPU-only SQLite WAL kernel).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/benchmark-plate-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="assets/benchmark-plate.svg" />
  <img alt="Measured footprint and CPU performance of checkpoint-fsm-rs v0.2.0 vs LangGraph 1.3.6 on ext4 NVMe" src="assets/benchmark-plate.svg" width="100%" />
</picture>

### Footprint & 100-Step Comparison vs Heavyweight Orchestration Baseline

Baseline captured in an isolated Python 3.12 virtual environment via `uv`: `langgraph 1.3.6`, `langgraph-checkpoint-sqlite 3.2.0`, `langgraph-checkpoint 4.4.2`, `langchain-core 1.9.6`, `pydantic 2.14.4` (`41` installed distributions). Subprocess timing metrics for LangGraph and TypeScript report the median of `n = 3` fresh process invocations (`Peak RSS` reports max `VmHWM` across those `3` runs); Rust `100`-step WAL timings report `n = 1` end-to-end `100`-commit run per `synchronous` mode from `checkpoint-fsm bench`.

| Metric | `LangGraph 1.3.6` (`41` pkgs) | `checkpoint-fsm` Rust Core + CLI (`v0.2.0`) | `@checkpoint-fsm/core` TypeScript (`0` deps) | Measured Ratio |
|---|---:|---:|---:|---:|
| **Unpacked install footprint** | `55.09 MB` (`52.54 MiB`, `55,094,481 B` `site-packages`) | `2.69 MiB` (`2.82 MB`, `2,822,064 B` stripped static binary + bundled SQLite) | `86.5 KB` (`84.48 KiB`, `86,508 B` `dist/`) | **`636.9x` smaller** (TS) · **`19.5x` smaller** (Rust binary, by bytes) |
| **Runtime source LOC (physical)** | `492,886 LOC` (`site-packages`) / `137,386 LOC` (direct `langgraph*` + `langchain_core*`) | `3,785 LOC` (`3,641` SLOC) | `1,486 LOC` (`1,377` SLOC) | **`130.2x` / `36.3x`** (Rust) · **`331.7x` / `92.5x`** (TS) |
| **Runtime dependencies** | `41` installed packages | `5` direct crates (bundled SQLite) | `0` (`"dependencies": {}`) | zero-dep TS runtime |
| **Cold import / startup latency** | `671.9 ms` (`671.85 ms`, median `n = 3`) | `not measured` (compiled native binary; no module import step) | `9.36 ms` (`node:sqlite`, median `n = 3`) | **`71.8x` faster** (TS vs LangGraph) |
| **Peak RSS (VmHWM)** | `82.0 MiB` (`83,976 KiB`) | `17.1 MiB` (`17,544 KiB`) | `68.5 MiB` (`70,128 KiB`, Node 24 V8) | **`4.8x` lower** (Rust vs LangGraph) |
| **100-step SQLite WAL run (`synchronous = FULL`)** | `1045.57 ms` (median `n = 3`) | `109.04 ms` (`n = 1`) | `142.20 ms` (median `n = 3`) | **`9.6x` faster** (Rust) · **`7.4x` faster** (TS) |
| **100-step SQLite WAL run (`synchronous = NORMAL`)** | `152.30 ms` (median `n = 3`) | `28.04 ms` (`n = 1`) | `39.01 ms` (median `n = 3`) | **`5.4x` faster** (Rust) · **`3.9x` faster** (TS) |

### Rust Kernel Throughput & Latency (`Linux x86_64`, `ext4` NVMe, `checkpoint_interval = 16`)

Sample counts are separated by operation (`./target/release/checkpoint-fsm bench --steps 10000 --append-iters 200 --checkpoint-interval 16`): single-step WAL append microbenchmarks sample `n = 200` `FULL` commits and `n = 800` `NORMAL` commits (`4 × append_iters`), whereas replay, snapshot resume, delta compaction, upcast, saga rollback, and O(1) fork operate on `PRAGMA synchronous = NORMAL` journals (`10,000` steps for replay/resume/compaction/fork, `1,000` steps for upcast).

| Operation | Sample / Population | Measured Result | Detail |
|---|---|---:|---|
| **Durable WAL append (`synchronous = FULL`)** | `n = 200` sequential commits | **`1,104.4/s`** (`1,104.36 commits/s`) | median `0.874 ms` · p95 `1.237 ms` (real NVMe `fdatasync`) |
| **WAL append (`synchronous = NORMAL`)** | `n = 800` sequential commits | **`6,552.8/s`** (`6,552.81 commits/s`) | median `0.135 ms` · p95 `0.230 ms` |
| **Full cryptographic audit replay** | `10,000`-step journal (median `n = 3` replays) | **`170,352 steps/s`** (`170,352.34 steps/s`) | `58.70 ms` total (verifies every SHA-256 hash, snapshot, monotonicity, status) |
| **Snapshot-accelerated resume** | `seq = 9,999` of `10,000`-step journal (median `n = 15`) | **`0.163 ms`** | `15` tail steps replayed from `seq = 9,984` (`360x` faster than `58.70 ms` full replay) |
| **Compacted delta snapshot resume (v0.2)** | `seq = 9,999` after delta compaction (median `n = 15`) | **`0.252 ms`** | reconstructs verified `snapshot_deltas` row from base `seq = 0` + replays `15` tail steps |
| **Bounded snapshot compaction (v0.2)** | `625` full snapshots (`10,000` steps) -> `2` full + deltas (`synchronous = NORMAL`) | **`90.99%`** bytes saved | `51.41 ms` transactional compaction on ~2 KiB agent workflow states |
| **Read-only `v1 -> v2` schema upcast (v0.2)** | `1,000`-step `v1` journal (median `n = 3` full audits) | **`6.17 ms`** | verifies raw `v1` SHA-256 hashes + upcasts & audits under `v2` workflow |
| **Journaled LIFO saga rollback (v0.2)** | `TravelBookingSagaWorkflow` rollback (median `n = 5`, `synchronous = NORMAL`) | **`1.204 ms`** | atomic `fork_for_rollback` + runner LIFO execution + global `compensation_claims` dedupe |
| **Metadata-only branch fork** | `seq = 5,000` of `10,000`-step journal (median `n = 10` forks) | **`0.037 ms`** | single `branches` row + `fork_hash` check (`37` microseconds) |
| **Multi-branch LCA replay diff** | `2 × 100`-step branches, `lca_seq = 50` (`200` audited steps, median `n = 5`) | **`2.997 ms`** | full audit of both branches + JSON-path state diff + budget delta |
| **Kill-9 subprocess recovery drills** | `10` real OS `SIGKILL` cutpoints (`7` runner + `3` compaction) | **`10/10` PASS** | real OS `SIGKILL` (signal `9`), `0` lost events, `0` duplicate side effects |

> **Reproducibility & `v0.2.0` overhead note:** Compared to `v0.1.0`, `v0.2.0` adds modest CPU-path overhead (~10–45% on replay, snapshot resume, and branch fork, and ~8% on `synchronous = FULL` appends) due to dynamic per-transaction `schema_version` reads, `snapshot_deltas` lookups, and SQL `LENGTH(CAST(... AS BLOB)) <= 16777216` bounded cell-fetch guards. Absolute WAL `fdatasync` and replay timings depend on host CPU, storage `fdatasync` latency, and concurrent system load; run `./scripts/benchmark_comparison.sh` on your own hardware for a same-session comparison.

### Transparent LOC Breakdown

| Component | Physical Lines | Non-comment/Non-blank SLOC |
|---|---:|---:|
| `crates/checkpoint-fsm/src/` (Rust core kernel) | `3,785` | `3,641` |
| `packages/checkpoint-fsm-ts/src/` (TypeScript core SDK) | `1,486` | `1,377` |
| `crates/checkpoint-fsm-cli/src/` (CLI, reference workflows, kill-9 drill, bench) | `3,711` | `3,523` |
| Rust integration, fuzz & property tests (`crates/*/tests/`) | `7,451` | `6,906` |

### Reproduce All Measurements

```bash
# Full reproducible comparison (builds Rust release + TS dist + isolated LangGraph venv)
./scripts/benchmark_comparison.sh /tmp/checkpoint-fsm-bench.json

# Offline refresh of Rust & TS metrics reusing the committed LangGraph baseline
./scripts/benchmark_comparison.sh --offline-baseline assets/benchmark-data.json /tmp/checkpoint-fsm-bench.json

# Direct Rust kernel microbenchmark (200 FULL & 800 NORMAL appends + 10,000-step replay, compaction, upcast, saga & fork)
./target/release/checkpoint-fsm bench --steps 10000 --append-iters 200 --checkpoint-interval 16 --format json

# Regenerate or verify light & dark SVG plates (defaults to assets/benchmark-data.json)
python3 -I -B scripts/generate_plates.py
python3 -I -B scripts/generate_plates.py --check

# Regenerate light & dark SVG plates from your own run
python3 -I -B scripts/generate_plates.py --bench-json /tmp/checkpoint-fsm-bench.json
```

---

## Local Verification & Security Checks

All verification runs locally and 100% offline with zero external CI service dependencies and zero Python pip dependencies:

```bash
# Format, clippy & tests on MSRV 1.89.0 AND stable, release build, core LOC gates (<3,800 Rust / <1,500 TS),
# Cargo.lock & 0-dep TS invariance, TypeScript build/strict typecheck/unit/Rust<->TS interop,
# deterministic plate check, hygiene + golden WOFF2 width tests, stdlib WOFF2 headroom (-O), and bench smoke check
CARGO_NET_OFFLINE=true ./scripts/verify.sh

# gitleaks git+dir secret scan, cargo-audit (0 vulnerabilities),
# npm audit --omit=dev --audit-level=high, and offline-asset/key-header check
./scripts/security.sh
```

---

## Tradeoffs & Limitations

- **Schema `v2` compatibility (`v0.1.0` binaries cannot open `schema_version = '2'` databases):** `v0.2.0` reads both `schema_version = '1'` and `schema_version = '2'` journals seamlessly and migrates `v1 -> v2` atomically via `migrate_to_latest()` / `checkpoint-fsm migrate`. However, older **`v0.1.0` binaries reject `schema_version = '2'` databases fail-closed**. Production rollbacks after creating or migrating `v2` journals must therefore ship a forward fix (e.g., `v0.2.1`) that preserves the `v2` reader rather than downgrading binaries to `v0.1.0`.
- **Read-only `replay_branch_upcast` semantics in `v0.2.0`:** `Workflow::STATE_SCHEMA_VERSION` (default `1`) is checked fail-closed across `append_step`, `Runner`, and exact `replay_branch` in both Rust and TypeScript so a newly deployed `v2` workflow cannot silently append `v2` state payloads into an un-migrated `v1` run's hash chain. `replay_branch_upcast()` provides read-only deterministic audit and projection of older runs through registered `PayloadUpcaster` hops without mutating committed history; in-place state-schema rewrite is intentionally not performed in `v0.2.0`.
- **Best-effort point-in-time temp-copy inspection (`verify-journal` / `--deep`):** `Journal::open_snapshot_copy()`, `Journal::inspect_storage_health()`, and both plain `checkpoint-fsm verify-journal` and `verify-journal --deep` never open the user's original `.sqlite`, `-wal`, or `-shm` files with SQLite. They probe raw headers via read-only OS file handles, copy `.sqlite` and `-wal` into a private `0o700` RAII temporary directory under a streaming size cap (`--max-copy-bytes`, default `512 MiB`), check the 32-byte WAL header before and after copying (retrying on concurrent checkpoints and returning a distinct retryable `InvalidInput` error—never `TamperDetected`—if the WAL rotates faster than retries), and open the copy with `SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON`. Inspecting a live writer's database therefore evaluates a best-effort point-in-time copy; for large journals over `512 MiB`, pass `--max-copy-bytes <N>`.
- **Integrity threat model (unkeyed SHA-256):** The hash chain covers **committed journal entries, snapshots, single-hop deltas, branch `fork_hash` links, and the run header** (`workflow_name`, `budget_limit`, `checkpoint_interval`, and `state_schema_version` under `v2:run`), plus `FullAudit` monotonicity/budget/status verification. It provides tamper detection against accidental corruption and naive edits to committed history, **not** cryptographic authenticity against an adversary with arbitrary SQLite write access (who could rewrite the chain or modify uncommitted `effect_ledger` / `compensation_claims` rows—note `AcceptSiblingCompleted` mitigates forged sibling claims by requiring verified journal proof on the sibling branch). To defend against a malicious writer, anchor the tip `entry_hash` externally (e.g., a signed checkpoint or append-only transparency log).
- **Budget overshoot bounded by `estimate_effect()` (incl. saga compensation):** Pre-dispatch admission checks `spent + estimate <= limit`; if a workflow leaves `estimate_effect()` at its `ZERO` default, the runner allows a `ZERO`-estimated effect to dispatch (including under a `0` cap) and halts cleanly after at most one in-flight effect's actual overshoot (`halted_budget`), cancelling all subsequent queued effects. Compensation effects share the run's budget ceiling—if a rollback exhausts the cap mid-stack, the branch halts fail-closed (`halted_budget`, never reporting `Compensated`); leave budget headroom for rollback or configure `BudgetLimit::UNLIMITED` on compensating sagas. Implement `estimate_effect()` for strict pre-dispatch ceiling admission.
- **Single active runner per branch:** SQLite WAL + `PRAGMA busy_timeout = 5000` + `BEGIN IMMEDIATE` serializes writers cleanly, but two live runners driving the *same* `(run_id, branch_id)` concurrently could misclassify each other's in-flight `dispatched` effects as crashed. Coordinate one active runner per branch (fork separate branches for parallel exploration).
- **OS `SIGKILL` vs physical power-loss faults:** The 10-cutpoint drills prove crash safety under OS process termination (`kill -9`) against SQLite WAL `synchronous = FULL`, not storage controller firmware that ignores `fdatasync` barriers during physical power loss (corrupt/truncated WAL tolerance is covered separately by the adversarial fuzz suite in `tests/adversarial_fuzz.rs`).
- **Integer-only RFC 8785 canonical JSON subset (`[-2^53+1, 2^53-1]`):** To guarantee cross-language SHA-256 parity between Rust, SQLite (`i64`), and JavaScript (`Number`) without float formatting drift, canonical JSON forbids fractional/non-finite floats and integers outside `[-2^53 + 1, 2^53 - 1]`. Store monetary values in integer micro-USD and fractional metrics in scaled integers (e.g., basis points).
- **Node.js `>= 24` for TypeScript SQLite journals:** `@checkpoint-fsm/core` achieves `0` runtime npm dependencies by using Node 24's built-in `node:sqlite` (`DatabaseSync`). Older Node versions require a polyfill or running the Rust binary.
- **MSRV `1.89.0`:** Pinned to `1.89.0` because `rusqlite 0.44.0` (`libsqlite3-sys 0.41.0`) resolves `RUSTSEC-2026-0459` (affecting `libsqlite3-sys < 0.39.0`) with zero `cargo-audit` vulnerabilities.

## License

MIT — see [`LICENSE`](LICENSE). Bundled SVG plate fonts (`Instrument Serif`, `Inter Tight`, `Checkpoint Mono`) are licensed under the SIL Open Font License 1.1 — see [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) and `assets/fonts/LICENSE-*.txt`.
