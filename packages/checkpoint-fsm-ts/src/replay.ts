import { ZERO_USAGE, type BudgetSpent } from "./budget.js";
import { hashStateRawJson } from "./canonical.js";
import type { Workflow } from "./fsm.js";
import { Journal, TamperDetectedError, foldEntries, type JournalEntry } from "./journal.js";

export type ReplayMode = "full_audit" | "from_latest_snapshot";
export interface ReplayReport<S> {
  readonly run_id: string; readonly branch_id: string; readonly tip_seq: number;
  readonly steps_replayed: number; readonly snapshot_seq_used: number | null;
  readonly final_phase: string; readonly final_state: S;
  readonly final_budget_spent: BudgetSpent; readonly tip_hash: string;
}
export interface StateDiffItem { readonly path: string; readonly left: unknown; readonly right: unknown; }
export interface BudgetDelta {
  readonly cost_micro_usd: number; readonly input_tokens: number; readonly output_tokens: number;
  readonly wall_clock_ms: number; readonly steps: number;
}
export interface BranchDiffReport {
  readonly run_id: string; readonly branch_a: string; readonly branch_b: string;
  readonly lca_branch: string; readonly lca_seq: number; readonly lca_hash: string;
  readonly first_divergence_seq: number | null; readonly tip_seq_a: number; readonly tip_seq_b: number;
  readonly phase_a: string; readonly phase_b: string;
  readonly divergence_state_diffs: readonly StateDiffItem[];
  readonly tip_state_diffs: readonly StateDiffItem[];
  readonly effects_only_in_a: readonly [number, unknown][];
  readonly effects_only_in_b: readonly [number, unknown][];
  readonly budget_delta_b_minus_a: BudgetDelta;
}

export function replayBranch<P extends string, S extends { readonly phase: P }, Ev, Ef>(
  journal: Journal, wf: Workflow<P, S, Ev, Ef>, runId: string, branchId: string,
  upToSeq: number | null = null, mode: ReplayMode = "full_audit",
): ReplayReport<S> {
  const run = journal.getRun(runId);
  if (run.workflow_name !== wf.name) throw new Error(`workflow mismatch: ${run.workflow_name}`);
  if (run.state_schema_version !== wf.stateSchemaVersion) {
    throw new Error(`state_schema_version mismatch: workflow expects ${wf.stateSchemaVersion}, run is ${run.state_schema_version}`);
  }
  let snapUsed: number | null = null;
  let entries: JournalEntry[];
  let startState: S;

  if (mode === "from_latest_snapshot") {
    const tail = journal.loadSnapshotTail<S>(runId, branchId, upToSeq);
    snapUsed = tail.snapshotSeq;
    entries = tail.tailEntries;
    startState = tail.snapshotState;
  } else {
    entries = journal.resolveHistory(runId, branchId, upToSeq);
    if (hashStateRawJson(run.initial_state_json) !== entries[0]!.state_hash) {
      throw new TamperDetectedError("initial_state_json hash mismatch");
    }
    startState = JSON.parse(run.initial_state_json) as S;
    const inv = wf.checkInvariants(startState);
    if (inv !== null) throw new Error(`invariant violation: ${inv}`);
    const snapStmt = journal.rawDb().prepare("SELECT seq, state_json, state_hash FROM snapshots WHERE run_id = ? AND branch_id = ? AND seq >= ? AND seq <= ?");
    for (const seg of journal.resolveSegments(runId, branchId, upToSeq)) {
      if (seg.high_seq === null) continue;
      for (const r of snapStmt.all(runId, seg.branch.branch_id, seg.low_seq, seg.high_seq) as Record<string, unknown>[]) {
        const seq = r["seq"] as number;
        const sj = r["state_json"] as string;
        const sh = r["state_hash"] as string;
        const e = entries[seq];
        if (!e) throw new TamperDetectedError(`orphan snapshot at seq ${seq}`);
        const ch = hashStateRawJson(sj);
        if (ch !== sh || ch !== e.state_hash) throw new TamperDetectedError(`snapshot tamper at seq ${seq}`);
      }
    }
    for (let i = 0; i < entries.length; i++) {
      const e = entries[i]!;
      if (e.budget_spent.steps !== e.seq) throw new TamperDetectedError(`step count mismatch at seq ${e.seq}`);
      if (i > 0) {
        const p = entries[i - 1]!.budget_spent;
        const c = e.budget_spent;
        if (c.cost_micro_usd < p.cost_micro_usd || c.input_tokens < p.input_tokens || c.output_tokens < p.output_tokens || c.wall_clock_ms < p.wall_clock_ms) {
          throw new TamperDetectedError(`non-monotonic budget at seq ${e.seq}`);
        }
        if (run.budget_limit.checkPreDispatch(p, ZERO_USAGE) !== null) {
          throw new TamperDetectedError(`step ${e.seq} recorded past budget halt`);
        }
      }
    }
  }
  const { tip, state } = foldEntries(wf, startState, entries);
  if (mode === "full_audit" && upToSeq === null) {
    const brRec = journal.getBranch(runId, branchId);
    const breached = run.budget_limit.checkPostStep(tip.budget_spent) !== null;
    const term = wf.isTerminal(state.phase);
    if ((breached && brRec.status !== "halted_budget") || (!breached && term && brRec.status !== "completed") || (!term && brRec.status === "completed")) {
      throw new TamperDetectedError(`branch status '${brRec.status}' inconsistent with tip`);
    }
  }
  return {
    run_id: runId, branch_id: branchId, tip_seq: tip.seq, steps_replayed: Math.max(0, entries.length - 1),
    snapshot_seq_used: snapUsed, final_phase: state.phase, final_state: state,
    final_budget_spent: tip.budget_spent, tip_hash: tip.entry_hash,
  };
}

export function diffBranches<P extends string, S extends { readonly phase: P }, Ev, Ef>(
  journal: Journal, wf: Workflow<P, S, Ev, Ef>, runId: string, branchA: string, branchB: string,
): BranchDiffReport {
  const ha = journal.resolveHistory(runId, branchA, null);
  const hb = journal.resolveHistory(runId, branchB, null);
  let common = 0;
  while (common < Math.min(ha.length, hb.length) && ha[common]!.entry_hash === hb[common]!.entry_hash) common++;
  const lca = ha[Math.max(0, common - 1)]!;
  const firstDiv = common < ha.length || common < hb.length ? common : null;
  const ra = replayBranch(journal, wf, runId, branchA, null, "full_audit");
  const rb = replayBranch(journal, wf, runId, branchB, null, "full_audit");
  let divDiffs: StateDiffItem[] = [];
  if (firstDiv !== null && firstDiv <= ra.tip_seq && firstDiv <= rb.tip_seq) {
    const da = replayBranch(journal, wf, runId, branchA, firstDiv, "from_latest_snapshot");
    const db = replayBranch(journal, wf, runId, branchB, firstDiv, "from_latest_snapshot");
    divDiffs = diffJsonStates(da.final_state, db.final_state);
  }
  const [sa, sb] = [ra.final_budget_spent, rb.final_budget_spent];
  return {
    run_id: runId, branch_a: branchA, branch_b: branchB, lca_branch: lca.branch_id, lca_seq: lca.seq,
    lca_hash: lca.entry_hash, first_divergence_seq: firstDiv, tip_seq_a: ra.tip_seq, tip_seq_b: rb.tip_seq,
    phase_a: ra.final_phase, phase_b: rb.final_phase, divergence_state_diffs: divDiffs,
    tip_state_diffs: diffJsonStates(ra.final_state, rb.final_state),
    effects_only_in_a: collectEffectsAfter(ha, lca.seq),
    effects_only_in_b: collectEffectsAfter(hb, lca.seq),
    budget_delta_b_minus_a: {
      cost_micro_usd: sb.cost_micro_usd - sa.cost_micro_usd, input_tokens: sb.input_tokens - sa.input_tokens,
      output_tokens: sb.output_tokens - sa.output_tokens, wall_clock_ms: sb.wall_clock_ms - sa.wall_clock_ms,
      steps: sb.steps - sa.steps,
    },
  };
}

function collectEffectsAfter(hist: readonly JournalEntry[], afterSeq: number): [number, unknown][] {
  const out: [number, unknown][] = [];
  for (const e of hist) {
    if (e.seq <= afterSeq) continue;
    for (const eff of JSON.parse(e.effects_json) as unknown[]) out.push([e.seq, eff]);
  }
  return out;
}

export function diffJsonStates(left: unknown, right: unknown): StateDiffItem[] {
  const out: StateDiffItem[] = [];
  diffRec("$", left, right, out);
  return out;
}

const isObj = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);

function diffRec(path: string, l: unknown, r: unknown, out: StateDiffItem[]): void {
  if (l === r) return;
  if (isObj(l) && isObj(r)) {
    for (const k of Array.from(new Set([...Object.keys(l), ...Object.keys(r)])).sort()) {
      const p = `${path}.${k}`;
      if (Object.hasOwn(l, k) && Object.hasOwn(r, k)) diffRec(p, l[k], r[k], out);
      else out.push({ path: p, left: Object.hasOwn(l, k) ? l[k] : null, right: Object.hasOwn(r, k) ? r[k] : null });
    }
    return;
  }
  if (Array.isArray(l) && Array.isArray(r)) {
    for (let i = 0; i < Math.max(l.length, r.length); i++) {
      const p = `${path}[${i}]`;
      if (i < l.length && i < r.length) diffRec(p, l[i], r[i], out);
      else out.push({ path: p, left: i < l.length ? l[i] : null, right: i < r.length ? r[i] : null });
    }
    return;
  }
  out.push({ path, left: l ?? null, right: r ?? null });
}
