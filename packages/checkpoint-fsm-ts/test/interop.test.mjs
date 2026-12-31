import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  BudgetLimit,
  Journal,
  Runner,
  VirtualClock,
  canonicalJson,
  compensationIdempotencyKey,
  defineWorkflow,
  diffBranches,
  effectIdempotencyKey,
  hashDelta,
  hashEffects,
  hashEntry,
  hashMigrationDigest,
  hashRunHeaderVersioned,
  hashState,
  hashUpcastState,
  replayBranch,
  stepOutput,
} from "../dist/index.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "../../..");

function findRustCli(env = process.env) {
  if (env.CHECKPOINT_FSM_BIN) {
    if (fs.existsSync(env.CHECKPOINT_FSM_BIN)) return env.CHECKPOINT_FSM_BIN;
    throw new Error(`CHECKPOINT_FSM_BIN not found: ${env.CHECKPOINT_FSM_BIN}`);
  }
  const targetRoots = [];
  if (env.CARGO_TARGET_DIR) {
    targetRoots.push(path.resolve(REPO_ROOT, env.CARGO_TARGET_DIR));
  }
  targetRoots.push(path.join(REPO_ROOT, "target"));
  for (const root of targetRoots) {
    const rel = path.join(root, "release", "checkpoint-fsm");
    if (fs.existsSync(rel)) return rel;
    const dbg = path.join(root, "debug", "checkpoint-fsm");
    if (fs.existsSync(dbg)) return dbg;
  }
  throw new Error("checkpoint-fsm Rust binary not found in CHECKPOINT_FSM_BIN, CARGO_TARGET_DIR, or target/");
}

// TypeScript mirror of Rust's AgentFixWorkflow (identical wire format & reducer semantics!)
const AGENT_MATRIX = {
  Intake: ["Planning"],
  Planning: ["ToolRunning", "Failed"],
  ToolRunning: ["Verifying", "Planning", "Failed"],
  Verifying: ["AwaitingApproval", "Planning", "Failed"],
  AwaitingApproval: ["Completed", "Planning", "Failed"],
  Completed: [],
  Failed: [],
};

const agentFixWorkflow = defineWorkflow({
  name: "agent-fix",
  phases: ["Intake", "Planning", "ToolRunning", "Verifying", "AwaitingApproval", "Completed", "Failed"],
  matrix: AGENT_MATRIX,
  initialState: () => ({
    phase: "Intake",
    task: "",
    attempts: 0,
    max_attempts: 3,
    active_plan: null,
    patch_id: null,
    verified: false,
    approved: false,
    notes: [],
  }),
  handlers: {
    Intake: (state, event) => {
      if (event.type !== "SubmitTask") throw new Error(`bad event ${event.type}`);
      return stepOutput(
        { ...state, phase: "Planning", task: event.task, attempts: 1 },
        [{ type: "LlmPlan", task: event.task, attempt: 1 }],
      );
    },
    Planning: (state, event) => {
      if (event.type !== "PlanReady") throw new Error(`bad event ${event.type}`);
      return stepOutput(
        { ...state, phase: "ToolRunning", active_plan: event.plan, notes: [...state.notes, `plan: ${event.plan}`] },
        [{ type: "RunTool", command: event.command, attempt: state.attempts }],
      );
    },
    ToolRunning: (state, event) => {
      if (event.type !== "ToolCompleted") throw new Error(`bad event ${event.type}`);
      const notes = [...state.notes, event.detail];
      if (event.ok) {
        return stepOutput(
          { ...state, phase: "Verifying", patch_id: event.patch_id, notes },
          [{ type: "VerifySuite", patch_id: event.patch_id }],
        );
      }
      if (state.attempts >= state.max_attempts) {
        return stepOutput({ ...state, phase: "Failed", notes }, []);
      }
      const nextAtt = state.attempts + 1;
      return stepOutput(
        { ...state, phase: "Planning", attempts: nextAtt, notes },
        [{ type: "LlmPlan", task: state.task, attempt: nextAtt }],
      );
    },
    Verifying: (state, event) => {
      if (event.type !== "VerifyResult") throw new Error(`bad event ${event.type}`);
      const notes = [...state.notes, event.summary];
      if (event.passed) {
        return stepOutput(
          { ...state, phase: "AwaitingApproval", verified: true, notes },
          [{ type: "RequestApproval", patch_id: state.patch_id ?? "" }],
        );
      }
      if (state.attempts >= state.max_attempts) {
        return stepOutput({ ...state, phase: "Failed", notes }, []);
      }
      const nextAtt = state.attempts + 1;
      return stepOutput(
        { ...state, phase: "Planning", attempts: nextAtt, verified: false, notes },
        [{ type: "LlmPlan", task: state.task, attempt: nextAtt }],
      );
    },
    AwaitingApproval: (state, event) => {
      if (event.type !== "ApprovalDecision") throw new Error(`bad event ${event.type}`);
      const notes = [...state.notes, event.reviewer_note];
      if (event.approved) {
        return stepOutput({ ...state, phase: "Completed", approved: true, notes }, []);
      }
      if (state.attempts >= state.max_attempts) {
        return stepOutput({ ...state, phase: "Failed", notes }, []);
      }
      const nextAtt = state.attempts + 1;
      return stepOutput(
        { ...state, phase: "Planning", attempts: nextAtt, verified: false, notes },
        [{ type: "LlmPlan", task: state.task, attempt: nextAtt }],
      );
    },
  },
  checkInvariants: (s) => {
    if (s.attempts > s.max_attempts) return "attempts > max_attempts";
    if (s.phase === "AwaitingApproval" && !s.verified) return "unverified approval";
    if (s.phase === "Completed" && !(s.verified && s.approved)) return "incomplete";
    return null;
  },
});

test("golden canonical JSON, SHA-256 hash chain, and idempotency key vectors match Rust byte-for-byte", () => {
  const vecPath = path.join(REPO_ROOT, "vectors", "canonical_hash_vectors.json");
  const vectors = JSON.parse(fs.readFileSync(vecPath, "utf8"));
  for (const v of vectors.canonical_cases) {
    assert.equal(canonicalJson(v.input), v.expected_canonical, `canonical mismatch on ${v.name}`);
    assert.equal(hashState(v.input), v.expected_state_hash, `state_hash mismatch on ${v.name}`);
  }
  const ev = vectors.entry_vector;
  assert.equal(hashEffects(ev.effects), ev.expected_effects_hash);
  assert.equal(
    hashEntry({
      run_id: ev.run_id,
      branch_id: ev.branch_id,
      seq: ev.seq,
      prev_hash: ev.prev_hash,
      phase: ev.phase,
      event_json: canonicalJson(ev.event),
      state_hash: ev.state_hash,
      effects_hash: ev.expected_effects_hash,
      budget_spent: ev.budget_spent,
    }),
    ev.expected_entry_hash,
  );
  const kv = vectors.idempotency_vector;
  assert.equal(
    effectIdempotencyKey(kv.run_id, kv.branch_id, kv.seq, kv.effect_index, kv.effect),
    kv.expected_idempotency_digest,
  );
  for (const key of ["run_header_v1_vector", "run_header_v2_vector"]) {
    const rv = vectors[key];
    assert.equal(
      hashRunHeaderVersioned(rv.run_id, rv.workflow_name, rv.budget_limit, rv.checkpoint_interval, rv.state_schema_version),
      rv.expected_run_header_hash,
      `${key} mismatch`,
    );
  }
  const mv = vectors.migration_digest_v2_vector;
  assert.equal(hashMigrationDigest(mv.branch_tips), mv.expected_migration_digest);
  const uv = vectors.upcast_v2_vector;
  assert.equal(hashUpcastState(uv.state), uv.expected_upcast_hash);
  const dv = vectors.delta_v2_vector;
  assert.equal(hashDelta(dv.delta_ops), dv.expected_delta_hash);
  const cv = vectors.compensation_v2_vector;
  assert.equal(
    compensationIdempotencyKey(cv.origin_effect_key, cv.compensation),
    cv.expected_compensation_key,
  );
});

test("findRustCli honors CHECKPOINT_FSM_BIN and custom CARGO_TARGET_DIR", () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "cfsm-target-resolve-"));
  try {
    const relDir = path.join(tmpDir, "release");
    fs.mkdirSync(relDir, { recursive: true });
    const fakeBin = path.join(relDir, "checkpoint-fsm");
    fs.writeFileSync(fakeBin, "");
    assert.equal(findRustCli({ CARGO_TARGET_DIR: tmpDir }), fakeBin);
    assert.equal(findRustCli({ CHECKPOINT_FSM_BIN: fakeBin }), fakeBin);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("bidirectional Rust <-> TypeScript shared SQLite journal verification, replay, fork, and diff", () => {
  const cli = findRustCli();
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "cfsm-interop-"));
  const dbPath = path.join(tmpDir, "shared.sqlite");
  try {
    // 1. Rust writes multi-branch AgentFixWorkflow SQLite journal (main + alt-plan).
    const demoRaw = execFileSync(cli, ["demo", "--db", dbPath, "--workflow", "agent-fix", "--format", "json"], {
      encoding: "utf8",
    });
    const demo = JSON.parse(demoRaw);
    const runId = demo.run_id;

    // 2. TypeScript opens Rust-written .sqlite, verifies integrity, replays both branches, and diffs!
    const j = Journal.open(dbPath);
    j.verifyIntegrity();
    const tsRepMain = replayBranch(j, agentFixWorkflow, runId, "main", null, "full_audit");
    const tsRepAlt = replayBranch(j, agentFixWorkflow, runId, "alt-plan", null, "full_audit");
    const tsDiff = diffBranches(j, agentFixWorkflow, runId, "main", "alt-plan");

    const rustRepMain = JSON.parse(
      execFileSync(cli, ["replay", "--db", dbPath, "--run", runId, "--branch", "main", "--mode", "full", "--format", "json"], {
        encoding: "utf8",
      }),
    );
    assert.equal(tsRepMain.tip_hash, rustRepMain.tip_hash, "Rust->TS main tip_hash must match byte-for-byte");
    assert.equal(tsRepAlt.final_phase, "Completed");
    assert.equal(tsDiff.lca_seq, demo.diff.lca_seq);
    assert.equal(tsDiff.first_divergence_seq, demo.diff.first_divergence_seq);
    assert.deepEqual(tsDiff.budget_delta_b_minus_a, demo.diff.budget_delta_b_minus_a);

    // 3. TypeScript forks a NEW branch 'ts-fork' at seq 1 (requeue_unapplied) and drives it to Completed!
    j.forkBranch(runId, "main", 1, "ts-fork", "requeue_unapplied", 1_700_000_005_000);
    const clock = new VirtualClock(1_700_000_005_100);
    const tsRunner = new Runner(j, agentFixWorkflow, {
      execute(effect) {
        switch (effect.type) {
          case "LlmPlan":
            return {
              event: { type: "PlanReady", plan: "ts-plan-v1", command: "apply-ts-1" },
              usage: { cost_micro_usd: 5_000, input_tokens: 900, output_tokens: 300, wall_clock_ms: 25 },
            };
          case "RunTool":
            return {
              event: { type: "ToolCompleted", patch_id: "patch-ts-1", ok: true, detail: "ts patched cleanly" },
              usage: { cost_micro_usd: 700, input_tokens: 90, output_tokens: 30, wall_clock_ms: 10 },
            };
          case "VerifySuite":
            return {
              event: { type: "VerifyResult", passed: true, summary: "patch-ts-1: 42/42 green" },
              usage: { cost_micro_usd: 400, input_tokens: 50, output_tokens: 15, wall_clock_ms: 15 },
            };
          case "RequestApproval":
            return {
              event: { type: "ApprovalDecision", approved: true, reviewer_note: "approved ts-fork" },
              usage: { cost_micro_usd: 0, input_tokens: 0, output_tokens: 0, wall_clock_ms: 4 },
            };
          default:
            throw new Error(`unknown effect ${effect.type}`);
        }
      },
    }, clock);
    const tsRunRes = tsRunner.driveBranch(runId, "ts-fork");
    assert.equal(tsRunRes.status, "completed");
    const tsForkRep = replayBranch(j, agentFixWorkflow, runId, "ts-fork", null, "full_audit");
    j.close();

    // 4. Rust opens the exact TS-mutated .sqlite, verifies ALL branches (incl. ts-fork), replays & diffs!
    const rustVerify = JSON.parse(
      execFileSync(cli, ["verify-journal", "--db", dbPath, "--run", runId, "--format", "json"], {
        encoding: "utf8",
      }),
    );
    assert.equal(rustVerify.integrity, "ok");
    assert.equal(rustVerify.all_branches_verified, true);
    assert.equal(rustVerify.branches.length, 3);

    const rustTsForkRep = JSON.parse(
      execFileSync(cli, ["replay", "--db", dbPath, "--run", runId, "--branch", "ts-fork", "--mode", "full", "--format", "json"], {
        encoding: "utf8",
      }),
    );
    assert.equal(rustTsForkRep.tip_hash, tsForkRep.tip_hash, "TS->Rust ts-fork tip_hash must match byte-for-byte");

    const rustDiff = JSON.parse(
      execFileSync(cli, ["diff", "--db", dbPath, "--run", runId, "main", "ts-fork", "--format", "json"], {
        encoding: "utf8",
      }),
    );
    assert.equal(rustDiff.lca_seq, 1);
    assert.equal(rustDiff.phase_b, "Completed");

    // 5. Bidirectional state_schema_version = 2 run created in TS and verified by Rust CLI!
    const v2Wf = defineWorkflow({
      name: "interop-v2-wf",
      stateSchemaVersion: 2,
      phases: ["Init", "Done"],
      matrix: { Init: ["Done"], Done: [] },
      initialState: () => ({ phase: "Init", count: 0, schema_tag: "v2" }),
      handlers: {
        Init: (s, ev) => stepOutput({ ...s, phase: "Done", count: s.count + ev.delta }, []),
      },
      checkInvariants: () => null,
    });
    const j2 = Journal.open(dbPath);
    j2.createRun(v2Wf, "ts-v2-run", BudgetLimit.UNLIMITED, 4, 1_700_000_010_000);
    j2.appendStep(v2Wf, "ts-v2-run", "main", { delta: 7 }, { cost_micro_usd: 10, input_tokens: 2, output_tokens: 1, wall_clock_ms: 1 }, 1_700_000_010_010);
    const tsV2Rep = replayBranch(j2, v2Wf, "ts-v2-run", "main", null, "full_audit");
    j2.close();
    const rustV2Verify = JSON.parse(
      execFileSync(cli, ["verify-journal", "--db", dbPath, "--run", "ts-v2-run", "--format", "json"], {
        encoding: "utf8",
      }),
    );
    assert.equal(rustV2Verify.integrity, "ok");
    assert.equal(rustV2Verify.branches[0].tip_hash, tsV2Rep.tip_hash);

    // 6. Rust compacts agent-fix main branch into snapshot_deltas; TS FullAudit verifies parity and catches delta tamper!
    execFileSync(cli, ["compact", "--db", dbPath, "--run", runId, "--branch", "main", "--keep-full", "2", "--as-deltas", "--format", "json"], {
      encoding: "utf8",
    });
    const jCompact = Journal.open(dbPath);
    const tsAfterCompact = replayBranch(jCompact, agentFixWorkflow, runId, "main", null, "full_audit");
    assert.equal(tsAfterCompact.tip_hash, rustRepMain.tip_hash);
    const deltaRow = jCompact.rawDb().prepare("SELECT seq, delta_json FROM snapshot_deltas WHERE run_id = ? AND branch_id = 'main' LIMIT 1").get(runId);
    assert.ok(deltaRow, "expected compacted snapshot_deltas row on agent-fix main");
    jCompact.rawDb().prepare("UPDATE snapshot_deltas SET delta_hash = '0000000000000000000000000000000000000000000000000000000000000000' WHERE run_id = ? AND branch_id = 'main' AND seq = ?").run(runId, deltaRow.seq);
    assert.throws(() => replayBranch(jCompact, agentFixWorkflow, runId, "main", null, "full_audit"), (err) => err?.name === "TamperDetectedError");
    jCompact.close();
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
