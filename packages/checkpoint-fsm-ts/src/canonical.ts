import { createHash } from "node:crypto";
import type { BudgetLimitSpec, BudgetSpent } from "./budget.js";

export const MAX_SAFE_INT = 9_007_199_254_740_991;
export const MAX_JSON_DEPTH = 64;
export const MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;
export const GENESIS_PREV_HASH = "0".repeat(64);

const DOM_STATE = "checkpoint-fsm:v1:state";
const DOM_EFFECTS = "checkpoint-fsm:v1:effects";
const DOM_ENTRY = "checkpoint-fsm:v1:entry";
const DOM_EFF_KEY = "checkpoint-fsm:v1:effect";
const DOM_RUN = "checkpoint-fsm:v1:run";

export function validateSafeInt(v: number, label = "integer"): number {
  if (typeof v !== "number" || !Number.isFinite(v) || !Number.isInteger(v)) {
    throw new Error(`Unsupported float or non-integer for ${label}: ${String(v)}`);
  }
  if (v < 0 || v > MAX_SAFE_INT) {
    throw new Error(`Integer out of safe range (0..=${MAX_SAFE_INT}) for ${label}: ${v}`);
  }
  return v === 0 ? 0 : v;
}

function escapeString(s: string): string {
  let out = '"';
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c >= 0xd800 && c <= 0xdbff) {
      const next = i + 1 < s.length ? s.charCodeAt(i + 1) : 0;
      if (next < 0xdc00 || next > 0xdfff) throw new Error(`Lone high UTF-16 surrogate at ${i}`);
      out += s[i]! + s[++i]!;
      continue;
    }
    if (c >= 0xdc00 && c <= 0xdfff) throw new Error(`Lone low UTF-16 surrogate at ${i}`);
    if (c === 0x22) out += '\\"';
    else if (c === 0x5c) out += "\\\\";
    else if (c === 0x08) out += "\\b";
    else if (c === 0x0c) out += "\\f";
    else if (c === 0x0a) out += "\\n";
    else if (c === 0x0d) out += "\\r";
    else if (c === 0x09) out += "\\t";
    else if (c < 0x20) out += `\\u${c.toString(16).padStart(4, "0")}`;
    else out += s[i]!;
  }
  return out + '"';
}

function writeCanonical(val: unknown, depth: number): string {
  if (depth > MAX_JSON_DEPTH) throw new Error(`JSON nesting depth exceeded (${MAX_JSON_DEPTH})`);
  if (val === null) return "null";
  if (typeof val === "boolean") return val ? "true" : "false";
  if (typeof val === "number") {
    if (!Number.isFinite(val) || !Number.isInteger(val)) throw new Error(`Unsupported float in canonical JSON: ${val}`);
    if (Math.abs(val) > MAX_SAFE_INT) throw new Error(`Integer out of safe range: ${val}`);
    return Object.is(val, -0) || val === 0 ? "0" : String(val);
  }
  if (typeof val === "string") return escapeString(val);
  if (Array.isArray(val)) return `[${val.map((x) => writeCanonical(x, depth + 1)).join(",")}]`;
  if (typeof val === "object") {
    const proto = Object.getPrototypeOf(val);
    if (proto !== Object.prototype && proto !== null) throw new Error("Unsupported non-plain object in canonical JSON");
    const obj = val as Record<string, unknown>;
    const keys = Object.keys(obj).filter((k) => obj[k] !== undefined);
    keys.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    return `{${keys.map((k) => `${escapeString(k)}:${writeCanonical(obj[k], depth + 1)}`).join(",")}}`;
  }
  throw new Error(`Unsupported canonical JSON value: ${typeof val}`);
}

const INT_LIT_RE = /^-?(?:0|[1-9]\d*)$/;
function parseStrictIntJson(raw: string): unknown {
  return JSON.parse(raw, (_k: string, v: unknown, ctx?: { source?: string }) => {
    if (typeof v === "number" && (ctx?.source === undefined || !INT_LIT_RE.test(ctx.source))) {
      throw new Error(`Unsupported float in canonical JSON: ${ctx?.source ?? String(v)}`);
    }
    return v;
  });
}

export function canonicalJson(value: unknown): string {
  const out = writeCanonical(value, 0);
  if (Buffer.byteLength(out, "utf8") > MAX_PAYLOAD_BYTES) throw new Error(`Payload exceeded ${MAX_PAYLOAD_BYTES} bytes`);
  return out;
}

export function canonicalizeRawJson(raw: string): string {
  if (Buffer.byteLength(raw, "utf8") > MAX_PAYLOAD_BYTES) throw new Error(`Payload exceeded ${MAX_PAYLOAD_BYTES} bytes`);
  return canonicalJson(parseStrictIntJson(raw));
}

export function sha256DomainHex(domain: string, payload: string): string {
  return createHash("sha256").update(domain, "utf8").update("\0", "utf8").update(payload, "utf8").digest("hex");
}

export const hashState = (state: unknown): string => sha256DomainHex(DOM_STATE, canonicalJson(state));
export const hashStateRawJson = (raw: string): string => sha256DomainHex(DOM_STATE, canonicalizeRawJson(raw));
export const hashEffects = (effects: readonly unknown[]): string => sha256DomainHex(DOM_EFFECTS, canonicalJson(effects));
export const hashEffectsRawJson = (raw: string): string => sha256DomainHex(DOM_EFFECTS, canonicalizeRawJson(raw));

export interface EntryHashInput {
  readonly run_id: string;
  readonly branch_id: string;
  readonly seq: number;
  readonly prev_hash: string;
  readonly phase: string;
  readonly event_json: string;
  readonly state_hash: string;
  readonly effects_hash: string;
  readonly budget_spent: BudgetSpent;
}

export function hashRunHeader(runId: string, wf: string, limit: BudgetLimitSpec, interval: number): string {
  if (interval < 1) throw new Error("checkpoint_interval must be >= 1");
  validateSafeInt(interval, "checkpoint_interval");
  return sha256DomainHex(DOM_RUN, canonicalJson({ run_id: runId, workflow_name: wf, budget_limit: limit, checkpoint_interval: interval }));
}

export function hashEntry(i: EntryHashInput): string {
  validateSafeInt(i.seq, "seq");
  if (Buffer.byteLength(i.event_json, "utf8") > MAX_PAYLOAD_BYTES) {
    throw new Error(`Payload exceeded ${MAX_PAYLOAD_BYTES} bytes`);
  }
  return sha256DomainHex(
    DOM_ENTRY,
    canonicalJson({
      run_id: i.run_id, branch_id: i.branch_id, seq: i.seq, prev_hash: i.prev_hash,
      phase: i.phase, event: parseStrictIntJson(i.event_json), state_hash: i.state_hash,
      effects_hash: i.effects_hash, budget_spent: i.budget_spent,
    }),
  );
}

export function effectIdempotencyKey(runId: string, branchId: string, seq: number, effectIndex: number, effect: unknown): string {
  validateSafeInt(seq, "seq");
  validateSafeInt(effectIndex, "effect_index");
  return sha256DomainHex(DOM_EFF_KEY, canonicalJson({ run_id: runId, branch_id: branchId, seq, effect_index: effectIndex, effect }));
}
