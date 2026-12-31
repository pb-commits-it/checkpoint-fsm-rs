import assert from "node:assert/strict";
import test from "node:test";
import {
  MAX_JSON_DEPTH,
  MAX_SAFE_INT,
  BudgetLimit,
  Journal,
  Runner,
  VirtualClock,
  assertNever,
  canonicalJson,
  canonicalizeRawJson,
  defineWorkflow,
  diffBranches,
  effectIdempotencyKey,
  hashEffects,
  hashState,
  replayBranch,
  stepOutput,
  validateGraph,
} from "../dist/index.js";

const MINI_MATRIX = {
  Init: ["Working"],
  Working: ["Working", "Done", "Failed"],
  Done: [],
  Failed: [],
};

const miniWorkflow = defineWorkflow({
  name: "ts-mini",
  phases: ["Init", "Working", "Done", "Failed"],
  matrix: MINI_MATRIX,
  initialState: () => ({ phase: "Init", attempts: 0, max_attempts: 2, out: null }),
  estimateEffect: () => ({ cost_micro_usd: 400, input_tokens: 50, output_tokens: 25, wall_clock_ms: 10 }),
  handlers: {
    Init: (state, event) => {
      switch (event.type) {
        case "Start":
          return stepOutput({ ...state, phase: "Working", attempts: 1 }, [{ type: "Run", attempt: 1 }]);
        default:
          throw new Error(`unexpected ${event.type}`);
      }
    },
    Working: (state, event) => {
      switch (event.type) {
        case "Ok":
          return stepOutput({ ...state, phase: "Done", out: event.value }, []);
        case "Err":
          if (state.attempts >= state.max_attempts) {
            return stepOutput({ ...state, phase: "Failed" }, []);
          }
          return stepOutput(
            { ...state, phase: "Working", attempts: state.attempts + 1 },
            [{ type: "Run", attempt: state.attempts + 1 }],
          );
        default:
          throw new Error(`unexpected ${event.type}`);
      }
    },
  },
  checkInvariants: (s) => (s.attempts > s.max_attempts ? "attempts overflow" : null),
});

test("canonical JSON sorts by UTF-16 code units, escapes controls, and rejects floats/lone surrogates", () => {
  const input = {
    "\uE000": 2,
    "\u{1F680}": 1,
    b: "line\n\t\x00\x1f\"\\",
    a: [MAX_SAFE_INT, -MAX_SAFE_INT, -0],
  };
  assert.equal(
    canonicalJson(input),
    `{"a":[9007199254740991,-9007199254740991,0],"b":"line\\n\\t\\u0000\\u001f\\"\\\\","\u{1F680}":1,"\uE000":2}`,
  );
  assert.throws(() => canonicalJson({ x: 1.5 }), /float/i);
  assert.throws(() => canonicalJson({ x: MAX_SAFE_INT + 1 }), /safe/i);
  assert.throws(() => canonicalJson({ s: "\uD800" }), /surrogate/i);
  let deep = 1;
  for (let i = 0; i <= MAX_JSON_DEPTH; i++) deep = [deep];
  assert.throws(() => canonicalJson(deep), /depth/i);
});

test("domain-separated hashes, graph sink-cycle validation, and zero-cap budgets", () => {
  assert.notEqual(hashState([]), hashEffects([]));
  assert.equal(hashState([]).length, 64);
  const k1 = effectIdempotencyKey("r", "main", 1, 0, { type: "Run" });
  const k2 = effectIdempotencyKey("r", "exp", 1, 0, { type: "Run" });
  assert.notEqual(k1, k2);
  assert.doesNotThrow(() => validateGraph(miniWorkflow));

  const sinkWf = defineWorkflow({
    name: "sink",
    phases: ["Start", "TrapA", "TrapB", "Done"],
    matrix: { Start: ["Done", "TrapA"], TrapA: ["TrapB"], TrapB: ["TrapA"], Done: [] },
    initialState: () => ({ phase: "Start" }),
    handlers: {
      Start: () => stepOutput({ phase: "Done" }, []),
      TrapA: () => stepOutput({ phase: "TrapB" }, []),
      TrapB: () => stepOutput({ phase: "TrapA" }, []),
    },
    checkInvariants: () => null,
  });
  assert.throws(() => validateGraph(sinkWf), /terminal/i);

  const lim = new BudgetLimit({ max_cost_micro_usd: 0, max_tokens: null, max_wall_clock_ms: null, max_steps: 2 });
  assert.equal(lim.checkPreDispatch({ cost_micro_usd: 0, input_tokens: 0, output_tokens: 0, wall_clock_ms: 0, steps: 0 }, { cost_micro_usd: 0, input_tokens: 0, output_tokens: 0, wall_clock_ms: 0 }), null);
  assert.equal(lim.checkPreDispatch({ cost_micro_usd: 0, input_tokens: 0, output_tokens: 0, wall_clock_ms: 0, steps: 0 }, { cost_micro_usd: 1, input_tokens: 0, output_tokens: 0, wall_clock_ms: 0 })?.dimension, "cost_micro_usd");
});

test("TS Journal, Runner, branching, replay, tamper detection, and LCA diff", () => {
  const j = Journal.openInMemory();
  j.verifyIntegrity();
  j.createRun(miniWorkflow, "ts-run-1", BudgetLimit.UNLIMITED, 2, 1000);

  const clock = new VirtualClock(1000);
  const runner = new Runner(j, miniWorkflow, {
    execute(effect) {
      if (effect.attempt === 1) {
        return { event: { type: "Err" }, usage: { cost_micro_usd: 300, input_tokens: 40, output_tokens: 20, wall_clock_ms: 8 } };
      }
      return { event: { type: "Ok", value: "fixed" }, usage: { cost_micro_usd: 350, input_tokens: 45, output_tokens: 25, wall_clock_ms: 9 } };
    },
  }, clock);

  const res = runner.startWithEvent("ts-run-1", "main", { type: "Start" });
  assert.equal(res.status, "completed");
  assert.equal(res.final_state.phase, "Done");

  // Fork at seq 1 with RequeueUnapplied and run an alternate executor that succeeds on attempt 1!
  j.forkBranch("ts-run-1", "main", 1, "fast", "requeue_unapplied", 2000);
  const fastRunner = new Runner(j, miniWorkflow, {
    execute() {
      return { event: { type: "Ok", value: "first-try" }, usage: { cost_micro_usd: 200, input_tokens: 30, output_tokens: 15, wall_clock_ms: 5 } };
    },
  }, clock);
  const fastRes = fastRunner.driveBranch("ts-run-1", "fast");
  assert.equal(fastRes.status, "completed");

  const repFull = replayBranch(j, miniWorkflow, "ts-run-1", "main", null, "full_audit");
  const repSnap = replayBranch(j, miniWorkflow, "ts-run-1", "main", null, "from_latest_snapshot");
  assert.equal(repFull.tip_hash, repSnap.tip_hash);

  const diff = diffBranches(j, miniWorkflow, "ts-run-1", "main", "fast");
  assert.equal(diff.lca_seq, 1);
  assert.equal(diff.first_divergence_seq, 2);
  assert.equal(diff.budget_delta_b_minus_a.cost_micro_usd, 200 - 650);
  assert.ok(diff.tip_state_diffs.some((d) => d.path === "$.out"));

  // Tamper with intermediate snapshot (seq 2) -> FullAudit catches it immediately.
  j.rawDb().exec("UPDATE snapshots SET state_json = '{\"attempts\":99,\"max_attempts\":2,\"out\":null,\"phase\":\"Working\"}' WHERE run_id = 'ts-run-1' AND branch_id = 'main' AND seq = 2");
  assert.throws(() => replayBranch(j, miniWorkflow, "ts-run-1", "main", null, "full_audit"), /tamper/i);
  // Tamper with latest tip snapshot (seq 3) -> FromLatestSnapshot catches it immediately too!
  j.rawDb().exec("UPDATE snapshots SET state_json = '{\"attempts\":99,\"max_attempts\":2,\"out\":\"tampered\",\"phase\":\"Done\"}' WHERE run_id = 'ts-run-1' AND branch_id = 'main' AND seq = 3");
  assert.throws(() => replayBranch(j, miniWorkflow, "ts-run-1", "main", null, "from_latest_snapshot"), /tamper/i);
  j.close();
});

test("assertNever throws at runtime if called with invalid cast", () => {
  assert.throws(() => assertNever("bogus"), /Unhandled/);
});

test("M1/M3/L4 audit regressions: cancelled_at_seq requeue, run header binding, empty-fork tamper, strict budget_spent_json", () => {
  const j = Journal.openInMemory();
  const lim = new BudgetLimit({ max_cost_micro_usd: 250, max_tokens: null, max_wall_clock_ms: null, max_steps: null });
  j.createRun(miniWorkflow, "audit-1", lim, 2, 100);
  j.appendStep(miniWorkflow, "audit-1", "main", { type: "Start" }, { cost_micro_usd: 100, input_tokens: 10, output_tokens: 5, wall_clock_ms: 2 }, 101);
  // Step 2 breaches budget (100 + 300 > 250) -> cancels seq 1's effect with cancelled_at_seq = 2
  const out2 = j.appendStep(miniWorkflow, "audit-1", "main", { type: "Err" }, { cost_micro_usd: 300, input_tokens: 10, output_tokens: 5, wall_clock_ms: 2 }, 102);
  assert.ok(out2.budget_violation !== null);
  assert.equal(j.listEffects("audit-1", "main")[0].cancelled_at_seq, 2);
  // M1: Fork at seq 1 (before halt) MUST requeue seq 1's effect!
  j.forkBranch("audit-1", "main", 1, "before-halt", "requeue_unapplied", 103);
  assert.equal(j.listEffects("audit-1", "before-halt").length, 1);
  // Fork at seq 2 (at halt) must NOT requeue!
  j.forkBranch("audit-1", "main", 2, "at-halt", "requeue_unapplied", 104);
  assert.equal(j.listEffects("audit-1", "at-halt").length, 0);

  // M3: Tampering with runs.budget_limit_json breaks genesis run header hash!
  j.rawDb().exec("UPDATE runs SET budget_limit_json = '{\"max_cost_micro_usd\":null,\"max_steps\":null,\"max_tokens\":null,\"max_wall_clock_ms\":null}' WHERE run_id = 'audit-1'");
  assert.throws(() => replayBranch(j, miniWorkflow, "audit-1", "main", null, "full_audit"), /tamper/i);

  // L4: Extra field or non-canonical budget_spent_json rejected!
  j.createRun(miniWorkflow, "audit-2", BudgetLimit.UNLIMITED, 2, 200);
  j.rawDb().exec("UPDATE journal_entries SET budget_spent_json = '{\"cost_micro_usd\":0,\"extra\":1,\"input_tokens\":0,\"output_tokens\":0,\"steps\":0,\"wall_clock_ms\":0}' WHERE run_id = 'audit-2' AND seq = 0");
  assert.throws(() => j.resolveHistory("audit-2", "main"), /tamper/i);

  // L3: Raw JSON fractional/scientific literals and non-plain objects rejected identically to Rust!
  for (const bad of ["4503599627370496.5", "1.00000000000000011102230246251565404236316680908203125", "-1e-400", "9007199254740990.9999999999", "{\"x\":1.0}", "{\"x\":1e2}"]) {
    assert.throws(() => canonicalizeRawJson(bad), /Unsupported float/);
  }
  assert.equal(canonicalizeRawJson("{\"s\":\"1.5e-2\",\"n\":-0}"), "{\"n\":0,\"s\":\"1.5e-2\"}");
  assert.throws(() => canonicalJson(new Map([["a", 1]])), /non-plain object/);
  assert.throws(() => canonicalJson(new Date(0)), /non-plain object/);

  // Negative budget_spent throws TamperDetectedError (parity with Rust TamperDetected).
  j.createRun(miniWorkflow, "audit-neg", BudgetLimit.UNLIMITED, 2, 300);
  j.rawDb().exec("UPDATE journal_entries SET budget_spent_json = '{\"cost_micro_usd\":-1,\"input_tokens\":0,\"output_tokens\":0,\"steps\":0,\"wall_clock_ms\":0}' WHERE run_id = 'audit-neg' AND seq = 0");
  assert.throws(() => j.resolveHistory("audit-neg", "main"), (err) => err?.name === "TamperDetectedError");

  // L-2: Tampered child fork_seq exceeding parent tip must not fall through to grandparent main[seq].
  j.createRun(miniWorkflow, "audit-gp", BudgetLimit.UNLIMITED, 4, 400);
  j.appendStep(miniWorkflow, "audit-gp", "main", { type: "Start" }, { cost_micro_usd: 1, input_tokens: 1, output_tokens: 1, wall_clock_ms: 1 }, 401);
  j.appendStep(miniWorkflow, "audit-gp", "main", { type: "Err" }, { cost_micro_usd: 1, input_tokens: 1, output_tokens: 1, wall_clock_ms: 1 }, 402);
  j.appendStep(miniWorkflow, "audit-gp", "main", { type: "Ok", value: "done" }, { cost_micro_usd: 1, input_tokens: 1, output_tokens: 1, wall_clock_ms: 1 }, 403);
  const mainSeq3Hash = j.resolveHistory("audit-gp", "main")[3].entry_hash;
  j.forkBranch("audit-gp", "main", 1, "parent", "clean_event_fork", 404);
  j.appendStep(miniWorkflow, "audit-gp", "parent", { type: "Err" }, { cost_micro_usd: 1, input_tokens: 1, output_tokens: 1, wall_clock_ms: 1 }, 405);
  j.forkBranch("audit-gp", "parent", 2, "child", "clean_event_fork", 406);
  j.rawDb().prepare("UPDATE branches SET fork_seq = 3, fork_hash = ? WHERE run_id = 'audit-gp' AND branch_id = 'child'").run(mainSeq3Hash);
  assert.throws(() => j.resolveHistory("audit-gp", "child"), (err) => err?.name === "TamperDetectedError");
  j.close();
});

test("M-1 runner halt regression: forking at halt tip requeues all sibling effects and completes", () => {
  const twoFxWf = defineWorkflow({
    name: "ts-two-fx",
    phases: ["Init", "Wait", "Done"],
    matrix: { Init: ["Wait"], Wait: ["Wait", "Done"], Done: [] },
    initialState: () => ({ phase: "Init", got1: false, got2: false }),
    handlers: {
      Init: () => stepOutput({ phase: "Wait", got1: false, got2: false }, [{ type: "Call", n: 1 }, { type: "Call", n: 2 }]),
      Wait: (s, ev) => {
        const g1 = s.got1 || ev.n === 1;
        const g2 = s.got2 || ev.n === 2;
        return stepOutput({ phase: g1 && g2 ? "Done" : "Wait", got1: g1, got2: g2 }, []);
      },
    },
    checkInvariants: () => null,
  });
  const j = Journal.openInMemory();
  const clock = new VirtualClock(500);
  j.createRun(twoFxWf, "m1-ts", BudgetLimit.UNLIMITED, 4, 500);
  const failRunner = new Runner(j, twoFxWf, {
    execute() { throw new Error("boom"); },
  }, clock);
  const s1 = failRunner.startWithEvent("m1-ts", "main", { type: "Go" }, { cost_micro_usd: 0, input_tokens: 0, output_tokens: 0, wall_clock_ms: 0 });
  assert.equal(s1.status, "halted_error");
  assert.equal(s1.tip_seq, 1);
  // Forking at halt tip (seq 1) MUST requeue BOTH Call(1) and Call(2)!
  j.forkBranch("m1-ts", "main", 1, "retry", "requeue_unapplied", 505);
  assert.equal(j.listEffects("m1-ts", "retry").length, 2);
  const okRunner = new Runner(j, twoFxWf, {
    execute(eff) {
      return { event: { type: "Res", n: eff.n }, usage: { cost_micro_usd: 10, input_tokens: 5, output_tokens: 5, wall_clock_ms: 1 } };
    },
  }, clock);
  const s2 = okRunner.driveBranch("m1-ts", "retry");
  assert.equal(s2.status, "completed");
  assert.equal(s2.final_state.phase, "Done");
  j.close();
});

test("schema v1 non-mutating open, atomic migrateToLatest, and fail-closed stateSchemaVersion binding", () => {
  const j = Journal.openInMemory();
  assert.equal(j.readSchemaVersion(), 2);

  // Build an explicit legacy v1 database using node:sqlite and open non-mutatingly.
  const v1 = Journal.openInMemory();
  v1.rawDb().exec("DROP TABLE schema_migrations; DROP TABLE effect_ledger; DROP TABLE snapshots; DROP TABLE journal_entries; DROP TABLE branches; DROP TABLE runs; DROP TABLE schema_meta;");
  v1.rawDb().exec(`
    CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
    CREATE TABLE runs (run_id TEXT PRIMARY KEY, workflow_name TEXT NOT NULL, initial_state_json TEXT NOT NULL, budget_limit_json TEXT NOT NULL, checkpoint_interval INTEGER NOT NULL, created_at_ms INTEGER NOT NULL);
    CREATE TABLE branches (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, parent_branch_id TEXT, fork_seq INTEGER NOT NULL, fork_hash TEXT NOT NULL, status TEXT NOT NULL, halt_reason TEXT, created_at_ms INTEGER NOT NULL, PRIMARY KEY (run_id, branch_id), FOREIGN KEY (run_id) REFERENCES runs(run_id));
    CREATE TABLE journal_entries (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, prev_hash TEXT NOT NULL, entry_hash TEXT NOT NULL, phase TEXT NOT NULL, event_json TEXT NOT NULL, state_hash TEXT NOT NULL, effects_json TEXT NOT NULL, effects_hash TEXT NOT NULL, budget_spent_json TEXT NOT NULL, recorded_at_ms INTEGER NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id) REFERENCES branches(run_id, branch_id));
    CREATE TABLE snapshots (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, state_json TEXT NOT NULL, state_hash TEXT NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id, seq) REFERENCES journal_entries(run_id, branch_id, seq));
    CREATE TABLE effect_ledger (idempotency_key TEXT PRIMARY KEY, run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, effect_index INTEGER NOT NULL, effect_json TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, outcome_event_json TEXT, usage_json TEXT, error_text TEXT, applied_seq INTEGER, cancelled_at_seq INTEGER, updated_at_ms INTEGER NOT NULL, UNIQUE (run_id, branch_id, seq, effect_index), FOREIGN KEY (run_id, branch_id) REFERENCES branches(run_id, branch_id));
    INSERT INTO schema_meta VALUES ('schema_version', '1');
  `);
  assert.equal(v1.readSchemaVersion(), 1);
  v1.createRun(miniWorkflow, "v1-run", BudgetLimit.UNLIMITED, 2, 100);
  v1.appendStep(miniWorkflow, "v1-run", "main", { type: "Start" }, { cost_micro_usd: 0, input_tokens: 0, output_tokens: 0, wall_clock_ms: 0 }, 101);

  const miniV2 = defineWorkflow({
    name: "ts-mini",
    stateSchemaVersion: 2,
    phases: ["Init", "Working", "Done", "Failed"],
    matrix: MINI_MATRIX,
    initialState: () => ({ phase: "Init", attempts: 0, max_attempts: 2, out: null }),
    handlers: {
      Init: (s) => stepOutput({ ...s, phase: "Working", attempts: 1 }, [{ type: "Run", attempt: 1 }]),
      Working: (s, ev) => stepOutput({ ...s, phase: "Done", out: ev.value ?? "ok" }, []),
    },
    checkInvariants: () => null,
  });

  // Creating a v2 workflow run on v1 DB fails closed.
  assert.throws(() => v1.createRun(miniV2, "blocked-v2", BudgetLimit.UNLIMITED, 2, 102), /schema v1/);

  // Migrate v1 -> v2 atomically and verify idempotency.
  const mig = v1.migrateToLatest(200);
  assert.equal(mig.migrated, true);
  assert.equal(mig.from_version, "1");
  assert.equal(mig.to_version, "2");
  assert.equal(mig.pre_digest, mig.post_digest);
  assert.equal(mig.branches_verified, 1);
  const mig2 = v1.migrateToLatest(201);
  assert.equal(mig2.migrated, false);

  // Fail-closed state_schema_version mismatch on appendStep, replayBranch, AND Runner.driveBranch!
  assert.throws(
    () => v1.appendStep(miniV2, "v1-run", "main", { type: "Ok", value: "bad" }, { cost_micro_usd: 0, input_tokens: 0, output_tokens: 0, wall_clock_ms: 0 }, 202),
    /state_schema_version mismatch/,
  );
  assert.throws(() => replayBranch(v1, miniV2, "v1-run", "main", null, "full_audit"), /state_schema_version mismatch/);
  assert.throws(() => replayBranch(v1, miniV2, "v1-run", "main", null, "from_latest_snapshot"), /state_schema_version mismatch/);
  const mismatchRunner = new Runner(v1, miniV2, {
    execute() { throw new Error("executor must never run on schema version mismatch"); },
  }, new VirtualClock(300));
  assert.throws(() => mismatchRunner.driveBranch("v1-run", "main"), /state_schema_version mismatch/);

  // Creating a v2 workflow run now succeeds cleanly.
  v1.createRun(miniV2, "v2-run", BudgetLimit.UNLIMITED, 2, 205);
  assert.equal(v1.getRun("v2-run").state_schema_version, 2);
  v1.close();
  j.close();
});
