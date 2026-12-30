import { ZERO_USAGE, validateUsage, type BudgetSpent, type BudgetUsage, type BudgetViolation } from "./budget.js";
import { MAX_SAFE_INT, canonicalJson, validateSafeInt } from "./canonical.js";
import { InvariantViolationError, TransitionRejectedError, type Workflow } from "./fsm.js";
import { Journal, foldEntries, parseEffectRow, type BranchStatus, type EffectRecord } from "./journal.js";

export interface Clock { nowMs(): number; }
export class SystemClock implements Clock { nowMs(): number { return Math.min(Date.now(), MAX_SAFE_INT); } }
export class VirtualClock implements Clock {
  private current: number;
  constructor(startMs: number) { this.current = validateSafeInt(startMs, "start_ms"); }
  nowMs(): number { return this.current; }
  advance(deltaMs: number): number {
    this.current = Math.min(this.current + validateSafeInt(deltaMs, "delta_ms"), MAX_SAFE_INT);
    return this.current;
  }
}

export type EffectRecoveryPolicy = "retry_with_idempotency_key" | "fail_on_ambiguous_dispatch";
export interface EffectOutcome<Ev> { readonly event: Ev; readonly usage: BudgetUsage; }
export interface EffectExecutor<Ev, Ef> { execute(effect: Ef, idempotencyKey: string): EffectOutcome<Ev>; }
export interface RunSummary<S> {
  readonly run_id: string; readonly branch_id: string; readonly status: BranchStatus;
  readonly tip_seq: number; readonly final_state: S; readonly budget_spent: BudgetSpent;
  readonly effects_executed: number; readonly effects_folded: number;
  readonly budget_violation: BudgetViolation | null; readonly halt_reason: string | null;
}

export class Runner<P extends string, S extends { readonly phase: P }, Ev, Ef> {
  constructor(
    private readonly journal: Journal,
    private readonly wf: Workflow<P, S, Ev, Ef>,
    private readonly executor: EffectExecutor<Ev, Ef>,
    private readonly clock: Clock = new SystemClock(),
    private readonly policy: EffectRecoveryPolicy = "retry_with_idempotency_key",
  ) {}

  startWithEvent(runId: string, branchId: string, event: Ev, usage: BudgetUsage = ZERO_USAGE): RunSummary<S> {
    this.journal.appendStep(this.wf, runId, branchId, event, usage, validateSafeInt(this.clock.nowMs(), "now_ms"));
    return this.driveBranch(runId, branchId);
  }

  driveBranch(runId: string, branchId: string): RunSummary<S> {
    let executed = 0;
    let folded = 0;
    let viol: BudgetViolation | null = null;
    const db = this.journal.rawDb();
    const nextStmt = db.prepare("SELECT * FROM effect_ledger WHERE run_id=? AND branch_id=? AND applied_seq IS NULL AND status IN ('pending','dispatched','completed') ORDER BY seq,effect_index LIMIT 1");
    const keyStmt = db.prepare("SELECT * FROM effect_ledger WHERE idempotency_key=?");
    const dispStmt = db.prepare("UPDATE effect_ledger SET status='dispatched', attempts=attempts+1, updated_at_ms=? WHERE idempotency_key=? AND status=? AND applied_seq IS NULL");
    const doneStmt = db.prepare("UPDATE effect_ledger SET status='completed', outcome_event_json=?, usage_json=?, updated_at_ms=? WHERE idempotency_key=? AND status='dispatched' AND applied_seq IS NULL");

    while (this.journal.getBranch(runId, branchId).status === "active") {
      const row = nextStmt.get(runId, branchId) as Record<string, unknown> | undefined;
      if (!row) break;
      const eff = parseEffectRow(row);
      const key = eff.idempotency_key;
      if (eff.status === "completed") {
        viol = this.foldCompleted(runId, branchId, eff);
        folded++;
        continue;
      }
      const retry = eff.status === "dispatched";
      const tail = this.journal.loadSnapshotTail<S>(runId, branchId, null);
      const { tip } = foldEntries(this.wf, tail.snapshotState, tail.tailEntries);
      if (retry && this.policy === "fail_on_ambiguous_dispatch") {
        this.halt(runId, branchId, "halted_ambiguous", key, null, tip.seq);
        break;
      }
      const typed = JSON.parse(eff.effect_json) as Ef;
      const pre = this.journal.getRun(runId).budget_limit.checkPreDispatch(tip.budget_spent, this.wf.estimateEffect(typed));
      if (pre !== null) {
        this.halt(runId, branchId, "halted_budget", canonicalJson(pre), [key, "cancelled"], tip.seq);
        viol = pre;
        break;
      }
      const now = validateSafeInt(this.clock.nowMs(), "now_ms");
      this.journal.withImmediateTransaction(() => {
        if (Number(dispStmt.run(now, key, retry ? "dispatched" : "pending").changes) !== 1) throw new Error("dispatch CAS failed");
      });
      const t0 = this.clock.nowMs();
      let outcome: EffectOutcome<Ev>;
      try {
        outcome = this.executor.execute(typed, key);
      } catch (err) {
        this.halt(runId, branchId, "halted_error", err instanceof Error ? err.message : String(err), [key, "failed"], tip.seq);
        break;
      }
      let evJ: string;
      let uJ: string;
      let nowDone: number;
      try {
        const usage: BudgetUsage = outcome.usage.wall_clock_ms === 0
          ? { ...outcome.usage, wall_clock_ms: Math.max(0, this.clock.nowMs() - t0) }
          : outcome.usage;
        validateUsage(usage);
        [evJ, uJ, nowDone] = [canonicalJson(outcome.event), canonicalJson(usage), validateSafeInt(this.clock.nowMs(), "now_ms")];
      } catch (err) {
        this.halt(runId, branchId, "halted_error", err instanceof Error ? err.message : String(err), [key, "failed"], tip.seq);
        break;
      }
      this.journal.withImmediateTransaction(() => {
        if (Number(doneStmt.run(evJ, uJ, nowDone, key).changes) !== 1) throw new Error("complete CAS failed");
      });
      executed++;
      viol = this.foldCompleted(runId, branchId, parseEffectRow(keyStmt.get(key) as Record<string, unknown>));
      folded++;
    }
    return this.summarize(runId, branchId, executed, folded, viol);
  }

  private foldCompleted(runId: string, branchId: string, eff: EffectRecord): BudgetViolation | null {
    if (eff.outcome_event_json === null) throw new Error("missing outcome_event_json");
    const ev = JSON.parse(eff.outcome_event_json) as Ev;
    const now = validateSafeInt(this.clock.nowMs(), "now_ms");
    try {
      return this.journal.withImmediateTransaction(() =>
        this.journal.appendStepInTx(this.wf, runId, branchId, ev, eff.usage ?? ZERO_USAGE, now, eff.idempotency_key).budget_violation,
      );
    } catch (err) {
      if (err instanceof TransitionRejectedError || err instanceof InvariantViolationError) {
        const tail = this.journal.loadSnapshotTail<S>(runId, branchId, null);
        const tipSeq = tail.tailEntries[tail.tailEntries.length - 1]?.seq ?? 0;
        this.halt(runId, branchId, "halted_error", err.message, [eff.idempotency_key, "failed"], tipSeq);
        return null;
      }
      throw err;
    }
  }

  private halt(runId: string, br: string, status: BranchStatus, reason: string, eff: readonly [string, "failed" | "cancelled"] | null, tipSeq: number): void {
    const [now, cAt] = [validateSafeInt(this.clock.nowMs(), "now_ms"), validateSafeInt(tipSeq + 1, "cancelled_at_seq")];
    const db = this.journal.rawDb();
    this.journal.withImmediateTransaction(() => {
      if (eff !== null) {
        db.prepare("UPDATE effect_ledger SET status=?, error_text=?, cancelled_at_seq=?, updated_at_ms=? WHERE idempotency_key=? AND applied_seq IS NULL")
          .run(eff[1], eff[1] === "failed" ? reason : null, eff[1] === "cancelled" ? cAt : null, now, eff[0]);
      }
      this.journal.cancelPendingEffectsInTx(runId, br, cAt, now);
      db.prepare("UPDATE branches SET status=?, halt_reason=? WHERE run_id=? AND branch_id=?").run(status, reason, runId, br);
    });
  }

  private summarize(runId: string, br: string, executed: number, folded: number, viol: BudgetViolation | null): RunSummary<S> {
    const rec = this.journal.getBranch(runId, br);
    const tail = this.journal.loadSnapshotTail<S>(runId, br, null);
    const { tip, state } = foldEntries(this.wf, tail.snapshotState, tail.tailEntries);
    return {
      run_id: runId, branch_id: br, status: rec.status, tip_seq: tip.seq, final_state: state,
      budget_spent: tip.budget_spent, effects_executed: executed, effects_folded: folded,
      budget_violation: viol, halt_reason: rec.halt_reason,
    };
  }
}
