import { MAX_SAFE_INT, validateSafeInt } from "./canonical.js";

export type BudgetDimension = "cost_micro_usd" | "tokens" | "wall_clock_ms" | "steps";
export interface BudgetViolation { readonly dimension: BudgetDimension; readonly limit: number; readonly observed: number; }
export interface BudgetLimitSpec {
  readonly max_cost_micro_usd: number | null;
  readonly max_tokens: number | null;
  readonly max_wall_clock_ms: number | null;
  readonly max_steps: number | null;
}
export interface BudgetUsage {
  readonly cost_micro_usd: number;
  readonly input_tokens: number;
  readonly output_tokens: number;
  readonly wall_clock_ms: number;
}
export interface BudgetSpent extends BudgetUsage { readonly steps: number; }

export const ZERO_USAGE: BudgetUsage = { cost_micro_usd: 0, input_tokens: 0, output_tokens: 0, wall_clock_ms: 0 };
export const ZERO_SPENT: BudgetSpent = { ...ZERO_USAGE, steps: 0 };

function safeAdd(a: number, b: number, label: string): number {
  const sum = a + b;
  if (!Number.isSafeInteger(sum) || sum > MAX_SAFE_INT) throw new Error(`Budget overflow on ${label}`);
  return sum;
}

export function validateUsage(u: BudgetUsage): void {
  validateSafeInt(u.cost_micro_usd, "cost_micro_usd");
  validateSafeInt(u.input_tokens, "input_tokens");
  validateSafeInt(u.output_tokens, "output_tokens");
  safeAdd(u.input_tokens, u.output_tokens, "total_tokens");
  validateSafeInt(u.wall_clock_ms, "wall_clock_ms");
}

export function validateSpent(s: BudgetSpent): void {
  validateUsage(s);
  validateSafeInt(s.steps, "steps");
}

export function applyBudgetStep(s: BudgetSpent, u: BudgetUsage): BudgetSpent {
  validateSpent(s);
  validateUsage(u);
  const next: BudgetSpent = {
    cost_micro_usd: safeAdd(s.cost_micro_usd, u.cost_micro_usd, "cost_micro_usd"),
    input_tokens: safeAdd(s.input_tokens, u.input_tokens, "input_tokens"),
    output_tokens: safeAdd(s.output_tokens, u.output_tokens, "output_tokens"),
    wall_clock_ms: safeAdd(s.wall_clock_ms, u.wall_clock_ms, "wall_clock_ms"),
    steps: safeAdd(s.steps, 1, "steps"),
  };
  validateSpent(next);
  return next;
}

function checkPre(dimension: BudgetDimension, spent: number, est: number, limit: number | null): BudgetViolation | null {
  if (limit === null) return null;
  const proj = spent + est;
  return spent > limit || proj > limit || (limit > 0 && spent >= limit && est === 0)
    ? { dimension, limit, observed: Math.max(proj, spent) }
    : null;
}

function checkPost(dimension: BudgetDimension, observed: number, limit: number | null): BudgetViolation | null {
  return limit !== null && observed > limit ? { dimension, limit, observed } : null;
}

export class BudgetLimit implements BudgetLimitSpec {
  readonly max_cost_micro_usd: number | null;
  readonly max_tokens: number | null;
  readonly max_wall_clock_ms: number | null;
  readonly max_steps: number | null;

  static readonly UNLIMITED = new BudgetLimit({
    max_cost_micro_usd: null, max_tokens: null, max_wall_clock_ms: null, max_steps: null,
  });

  constructor(spec: BudgetLimitSpec) {
    this.max_cost_micro_usd = spec.max_cost_micro_usd === null ? null : validateSafeInt(spec.max_cost_micro_usd, "max_cost_micro_usd");
    this.max_tokens = spec.max_tokens === null ? null : validateSafeInt(spec.max_tokens, "max_tokens");
    this.max_wall_clock_ms = spec.max_wall_clock_ms === null ? null : validateSafeInt(spec.max_wall_clock_ms, "max_wall_clock_ms");
    this.max_steps = spec.max_steps === null ? null : validateSafeInt(spec.max_steps, "max_steps");
  }

  toJSON(): BudgetLimitSpec {
    return {
      max_cost_micro_usd: this.max_cost_micro_usd, max_tokens: this.max_tokens,
      max_wall_clock_ms: this.max_wall_clock_ms, max_steps: this.max_steps,
    };
  }

  checkPreDispatch(s: BudgetSpent, e: BudgetUsage): BudgetViolation | null {
    if (this.max_steps !== null && s.steps >= this.max_steps) {
      return { dimension: "steps", limit: this.max_steps, observed: s.steps + 1 };
    }
    return (
      checkPre("cost_micro_usd", s.cost_micro_usd, e.cost_micro_usd, this.max_cost_micro_usd) ??
      checkPre("tokens", s.input_tokens + s.output_tokens, e.input_tokens + e.output_tokens, this.max_tokens) ??
      checkPre("wall_clock_ms", s.wall_clock_ms, e.wall_clock_ms, this.max_wall_clock_ms)
    );
  }

  checkPostStep(s: BudgetSpent): BudgetViolation | null {
    return (
      checkPost("steps", s.steps, this.max_steps) ??
      checkPost("cost_micro_usd", s.cost_micro_usd, this.max_cost_micro_usd) ??
      checkPost("tokens", s.input_tokens + s.output_tokens, this.max_tokens) ??
      checkPost("wall_clock_ms", s.wall_clock_ms, this.max_wall_clock_ms)
    );
  }
}
