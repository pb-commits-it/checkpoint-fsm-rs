import { DatabaseSync } from "node:sqlite";
import {
  BudgetLimit, ZERO_SPENT, ZERO_USAGE, applyBudgetStep, validateSpent, validateUsage,
  type BudgetLimitSpec, type BudgetSpent, type BudgetUsage, type BudgetViolation,
} from "./budget.js";
import {
  MAX_SAFE_INT, canonicalJson, effectIdempotencyKey, hashEffects, hashEffectsRawJson, hashEntry,
  hashMigrationDigest, hashRunHeaderVersioned, hashState, hashStateRawJson, validateSafeInt,
} from "./canonical.js";
import { executePureStep, validateGraph, type Workflow } from "./fsm.js";

export const MIN_SUPPORTED_SCHEMA_VERSION = "1";
export const SCHEMA_VERSION = "2";
export const MAX_ANCESTRY_DEPTH = 256;

const SCHEMA_V2_CORE_SQL = `
CREATE TABLE IF NOT EXISTS schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS runs (run_id TEXT PRIMARY KEY, workflow_name TEXT NOT NULL, initial_state_json TEXT NOT NULL, budget_limit_json TEXT NOT NULL, checkpoint_interval INTEGER NOT NULL, created_at_ms INTEGER NOT NULL, state_schema_version INTEGER NOT NULL DEFAULT 1);
CREATE TABLE IF NOT EXISTS branches (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, parent_branch_id TEXT, fork_seq INTEGER NOT NULL, fork_hash TEXT NOT NULL, status TEXT NOT NULL, halt_reason TEXT, created_at_ms INTEGER NOT NULL, PRIMARY KEY (run_id, branch_id), FOREIGN KEY (run_id) REFERENCES runs(run_id));
CREATE TABLE IF NOT EXISTS journal_entries (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, prev_hash TEXT NOT NULL, entry_hash TEXT NOT NULL, phase TEXT NOT NULL, event_json TEXT NOT NULL, state_hash TEXT NOT NULL, effects_json TEXT NOT NULL, effects_hash TEXT NOT NULL, budget_spent_json TEXT NOT NULL, recorded_at_ms INTEGER NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id) REFERENCES branches(run_id, branch_id));
CREATE TABLE IF NOT EXISTS snapshots (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, state_json TEXT NOT NULL, state_hash TEXT NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id, seq) REFERENCES journal_entries(run_id, branch_id, seq));
CREATE TABLE IF NOT EXISTS effect_ledger (idempotency_key TEXT PRIMARY KEY, run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, effect_index INTEGER NOT NULL, effect_json TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, outcome_event_json TEXT, usage_json TEXT, error_text TEXT, applied_seq INTEGER, cancelled_at_seq INTEGER, updated_at_ms INTEGER NOT NULL, UNIQUE (run_id, branch_id, seq, effect_index), FOREIGN KEY (run_id, branch_id) REFERENCES branches(run_id, branch_id));
CREATE INDEX IF NOT EXISTS idx_effect_ledger_branch_queue ON effect_ledger(run_id, branch_id, applied_seq, seq, effect_index);`;

const SCHEMA_V2_ADDITIVE_SQL = `
CREATE TABLE IF NOT EXISTS schema_migrations (id INTEGER PRIMARY KEY AUTOINCREMENT, from_version TEXT NOT NULL, to_version TEXT NOT NULL, pre_digest TEXT NOT NULL, post_digest TEXT NOT NULL, branches_verified INTEGER NOT NULL, migrated_at_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS snapshot_deltas (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, base_branch_id TEXT NOT NULL, base_seq INTEGER NOT NULL, delta_json TEXT NOT NULL, delta_hash TEXT NOT NULL, state_hash TEXT NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id, seq) REFERENCES journal_entries(run_id, branch_id, seq), FOREIGN KEY (run_id, base_branch_id, base_seq) REFERENCES snapshots(run_id, branch_id, seq) ON DELETE RESTRICT);
CREATE INDEX IF NOT EXISTS idx_snapshot_deltas_base ON snapshot_deltas(run_id, base_branch_id, base_seq);
CREATE TABLE IF NOT EXISTS compaction_log (id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, branch_id TEXT NOT NULL, pruned_snapshots INTEGER NOT NULL, deltas_created INTEGER NOT NULL, retained_full_snapshots INTEGER NOT NULL, min_retained_seq INTEGER NOT NULL, compacted_at_ms INTEGER NOT NULL);`;

const V2_ADDITIVE_TABLES = ["schema_migrations", "snapshot_deltas", "compaction_log"] as const;
const Q_RUN_V1 = "SELECT run_id, workflow_name, initial_state_json, budget_limit_json, checkpoint_interval, created_at_ms, 1 AS state_schema_version FROM runs";
const Q_RUN_V2 = "SELECT run_id, workflow_name, initial_state_json, budget_limit_json, checkpoint_interval, created_at_ms, state_schema_version FROM runs";

export type BranchStatus = "active" | "completed" | "halted_budget" | "halted_ambiguous" | "halted_error";
export type EffectStatus = "pending" | "dispatched" | "completed" | "failed" | "cancelled";
export type ForkMode = "requeue_unapplied" | "clean_event_fork";

export interface RunRecord {
  readonly run_id: string; readonly workflow_name: string; readonly initial_state_json: string;
  readonly budget_limit: BudgetLimit; readonly checkpoint_interval: number; readonly created_at_ms: number;
  readonly state_schema_version: number;
}
export interface MigrationReport {
  readonly from_version: string; readonly to_version: string; readonly migrated: boolean;
  readonly branches_verified: number; readonly pre_digest: string; readonly post_digest: string;
  readonly migrated_at_ms: number;
}
export interface BranchRecord {
  readonly run_id: string; readonly branch_id: string; readonly parent_branch_id: string | null;
  readonly fork_seq: number; readonly fork_hash: string; readonly status: BranchStatus;
  readonly halt_reason: string | null; readonly created_at_ms: number;
}
export interface JournalEntry {
  readonly run_id: string; readonly branch_id: string; readonly seq: number; readonly prev_hash: string;
  readonly entry_hash: string; readonly phase: string; readonly event_json: string; readonly state_hash: string;
  readonly effects_json: string; readonly effects_hash: string; readonly budget_spent: BudgetSpent;
  readonly recorded_at_ms: number;
}
export interface EffectRecord {
  readonly idempotency_key: string; readonly run_id: string; readonly branch_id: string;
  readonly seq: number; readonly effect_index: number; readonly effect_json: string;
  readonly status: EffectStatus; readonly attempts: number; readonly outcome_event_json: string | null;
  readonly usage: BudgetUsage | null; readonly error_text: string | null;
  readonly applied_seq: number | null; readonly cancelled_at_seq: number | null; readonly updated_at_ms: number;
}
export interface AppendOutcome<S, Ef> {
  readonly entry: JournalEntry; readonly state: S; readonly effects: readonly Ef[];
  readonly budget_violation: BudgetViolation | null;
}
export interface HistorySegment {
  readonly branch: BranchRecord; readonly low_seq: number; readonly high_seq: number | null;
}

export class TamperDetectedError extends Error {
  constructor(message: string) { super(`Tamper detected: ${message}`); this.name = "TamperDetectedError"; }
}
export class ReplayDivergenceError extends Error {
  readonly seq: number;
  constructor(seq: number, detail: string) {
    super(`Replay divergence at seq ${seq}: ${detail}`);
    this.name = "ReplayDivergenceError";
    this.seq = seq;
  }
}

const VALID_BR = new Set(["active", "completed", "halted_budget", "halted_ambiguous", "halted_error"]);
const VALID_EF = new Set(["pending", "dispatched", "completed", "failed", "cancelled"]);
const ENTRY_SCHEMA_VER = new WeakMap<readonly JournalEntry[], number>();
type SqlRow = Record<string, unknown>;

const col = (r: SqlRow, k: string): unknown => (Object.hasOwn(r, k) ? r[k] : undefined);
const sCol = (r: SqlRow, k: string): string => { const v = col(r, k); if (typeof v !== "string") throw new TamperDetectedError(k); return v; };
const osCol = (r: SqlRow, k: string): string | null => { const v = col(r, k); if (v == null) return null; if (typeof v !== "string") throw new TamperDetectedError(k); return v; };
const nCol = (r: SqlRow, k: string): number => { const v = col(r, k); if (typeof v !== "number" || !Number.isInteger(v) || v < 0 || v > MAX_SAFE_INT) throw new TamperDetectedError(k); return v === 0 ? 0 : v; };
const onCol = (r: SqlRow, k: string): number | null => { const v = col(r, k); if (v == null) return null; if (typeof v !== "number" || !Number.isInteger(v) || v < 0 || v > MAX_SAFE_INT) throw new TamperDetectedError(k); return v === 0 ? 0 : v; };

const KERNEL_COLS: Record<string, readonly (readonly string[])[]> = {
  schema_meta: [["key:TEXT:0:1", "value:TEXT:1:0"]],
  runs: [
    ["run_id:TEXT:0:1", "workflow_name:TEXT:1:0", "initial_state_json:TEXT:1:0", "budget_limit_json:TEXT:1:0", "checkpoint_interval:INTEGER:1:0", "created_at_ms:INTEGER:1:0"],
    ["run_id:TEXT:0:1", "workflow_name:TEXT:1:0", "initial_state_json:TEXT:1:0", "budget_limit_json:TEXT:1:0", "checkpoint_interval:INTEGER:1:0", "created_at_ms:INTEGER:1:0", "state_schema_version:INTEGER:1:0"],
  ],
  branches: [["run_id:TEXT:1:1", "branch_id:TEXT:1:2", "parent_branch_id:TEXT:0:0", "fork_seq:INTEGER:1:0", "fork_hash:TEXT:1:0", "status:TEXT:1:0", "halt_reason:TEXT:0:0", "created_at_ms:INTEGER:1:0"]],
  journal_entries: [["run_id:TEXT:1:1", "branch_id:TEXT:1:2", "seq:INTEGER:1:3", "prev_hash:TEXT:1:0", "entry_hash:TEXT:1:0", "phase:TEXT:1:0", "event_json:TEXT:1:0", "state_hash:TEXT:1:0", "effects_json:TEXT:1:0", "effects_hash:TEXT:1:0", "budget_spent_json:TEXT:1:0", "recorded_at_ms:INTEGER:1:0"]],
  snapshots: [["run_id:TEXT:1:1", "branch_id:TEXT:1:2", "seq:INTEGER:1:3", "state_json:TEXT:1:0", "state_hash:TEXT:1:0"]],
  effect_ledger: [["idempotency_key:TEXT:0:1", "run_id:TEXT:1:0", "branch_id:TEXT:1:0", "seq:INTEGER:1:0", "effect_index:INTEGER:1:0", "effect_json:TEXT:1:0", "status:TEXT:1:0", "attempts:INTEGER:1:0", "outcome_event_json:TEXT:0:0", "usage_json:TEXT:0:0", "error_text:TEXT:0:0", "applied_seq:INTEGER:0:0", "cancelled_at_seq:INTEGER:0:0", "updated_at_ms:INTEGER:1:0"]],
  schema_migrations: [["id:INTEGER:0:1", "from_version:TEXT:1:0", "to_version:TEXT:1:0", "pre_digest:TEXT:1:0", "post_digest:TEXT:1:0", "branches_verified:INTEGER:1:0", "migrated_at_ms:INTEGER:1:0"]],
  snapshot_deltas: [["run_id:TEXT:1:1", "branch_id:TEXT:1:2", "seq:INTEGER:1:3", "base_branch_id:TEXT:1:0", "base_seq:INTEGER:1:0", "delta_json:TEXT:1:0", "delta_hash:TEXT:1:0", "state_hash:TEXT:1:0"]],
  compaction_log: [["id:INTEGER:0:1", "run_id:TEXT:1:0", "branch_id:TEXT:1:0", "pruned_snapshots:INTEGER:1:0", "deltas_created:INTEGER:1:0", "retained_full_snapshots:INTEGER:1:0", "min_retained_seq:INTEGER:1:0", "compacted_at_ms:INTEGER:1:0"]],
};

function parseEntryRow(r: SqlRow): JournalEntry {
  const sj = sCol(r, "budget_spent_json");
  const raw = JSON.parse(sj) as unknown;
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) throw new TamperDetectedError("bad budget_spent_json");
  const rec = raw as Record<string, unknown>;
  const spent: BudgetSpent = {
    cost_micro_usd: nCol(rec, "cost_micro_usd"), input_tokens: nCol(rec, "input_tokens"),
    output_tokens: nCol(rec, "output_tokens"), wall_clock_ms: nCol(rec, "wall_clock_ms"), steps: nCol(rec, "steps"),
  };
  validateSpent(spent);
  if (Object.keys(rec).length !== 5 || sj !== canonicalJson(spent)) throw new TamperDetectedError("non-canonical budget_spent_json");
  return {
    run_id: sCol(r, "run_id"), branch_id: sCol(r, "branch_id"), seq: nCol(r, "seq"),
    prev_hash: sCol(r, "prev_hash"), entry_hash: sCol(r, "entry_hash"), phase: sCol(r, "phase"),
    event_json: sCol(r, "event_json"), state_hash: sCol(r, "state_hash"),
    effects_json: sCol(r, "effects_json"), effects_hash: sCol(r, "effects_hash"),
    budget_spent: spent, recorded_at_ms: nCol(r, "recorded_at_ms"),
  };
}

export function parseEffectRow(r: SqlRow): EffectRecord {
  const st = sCol(r, "status");
  if (!VALID_EF.has(st)) throw new TamperDetectedError(`effect status '${st}'`);
  const uRaw = osCol(r, "usage_json");
  return {
    idempotency_key: sCol(r, "idempotency_key"), run_id: sCol(r, "run_id"), branch_id: sCol(r, "branch_id"),
    seq: nCol(r, "seq"), effect_index: nCol(r, "effect_index"), effect_json: sCol(r, "effect_json"),
    status: st as EffectStatus, attempts: nCol(r, "attempts"), outcome_event_json: osCol(r, "outcome_event_json"),
    usage: uRaw === null ? null : (JSON.parse(uRaw) as BudgetUsage), error_text: osCol(r, "error_text"),
    applied_seq: onCol(r, "applied_seq"), cancelled_at_seq: onCol(r, "cancelled_at_seq"), updated_at_ms: nCol(r, "updated_at_ms"),
  };
}

function verifyChain(entries: readonly JournalEntry[], genesisPrev: string | null): void {
  const first = entries[0];
  if (!first) throw new TamperDetectedError("empty history");
  if (genesisPrev !== null && (first.seq !== 0 || first.prev_hash !== genesisPrev)) {
    throw new TamperDetectedError("invalid genesis or run header mismatch");
  }
  for (let i = 0; i < entries.length; i++) {
    const e = entries[i]!;
    if (i > 0 && (e.seq !== entries[i - 1]!.seq + 1 || e.prev_hash !== entries[i - 1]!.entry_hash)) {
      throw new TamperDetectedError(`chain break at seq ${e.seq}`);
    }
    if (hashEffectsRawJson(e.effects_json) !== e.effects_hash || hashEntry(e) !== e.entry_hash) {
      throw new TamperDetectedError(`entry integrity mismatch at seq ${e.seq}`);
    }
  }
}

export function foldEntries<P extends string, S extends { readonly phase: P }, Ev, Ef>(
  wf: Workflow<P, S, Ev, Ef>, startState: S, entries: readonly JournalEntry[],
): { tip: JournalEntry; state: S } {
  const runVer = ENTRY_SCHEMA_VER.get(entries);
  if (runVer !== undefined && runVer !== wf.stateSchemaVersion) {
    throw new Error(`state_schema_version mismatch: workflow expects ${wf.stateSchemaVersion}, run is ${runVer}`);
  }
  let state = startState;
  for (let i = 1; i < entries.length; i++) {
    const e = entries[i]!;
    const out = executePureStep(wf, state, JSON.parse(e.event_json) as Ev);
    if (hashState(out.state) !== e.state_hash || hashEffects(out.effects) !== e.effects_hash || out.state.phase !== e.phase) {
      throw new ReplayDivergenceError(e.seq, "reducer drift");
    }
    state = out.state;
  }
  const tip = entries[entries.length - 1];
  if (!tip) throw new TamperDetectedError("empty history");
  return { tip, state };
}

export class Journal {
  private readonly db: DatabaseSync;

  private constructor(db: DatabaseSync) {
    this.db = db;
    this.db.exec("PRAGMA busy_timeout = 5000; PRAGMA trusted_schema = OFF; PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;");
    const ver = this.detectSchemaVersion();
    if (ver === "1") return;
    if (ver === "2") {
      if (V2_ADDITIVE_TABLES.some((t) => !this.tableExists(t))) {
        this.withImmediateTransaction(() => { this.db.exec(SCHEMA_V2_ADDITIVE_SQL); });
      }
      return;
    }
    if (ver !== null) throw new Error(`Unsupported schema_version '${ver}'`);
    this.withImmediateTransaction(() => { this.initFreshOrRecover(); });
  }

  private tableExists(name: string): boolean {
    const r = this.db.prepare("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?) AS e").get(name) as SqlRow | undefined;
    return r !== undefined && Number(r["e"]) !== 0;
  }

  private detectSchemaVersion(): string | null {
    if (!this.tableExists("schema_meta")) return null;
    const v = this.db.prepare("SELECT value FROM schema_meta WHERE key = 'schema_version'").get() as SqlRow | undefined;
    return v ? sCol(v, "value") : null;
  }

  private initFreshOrRecover(): void {
    const ver = this.detectSchemaVersion();
    if (ver === "1") return;
    if (ver === "2") {
      if (V2_ADDITIVE_TABLES.some((t) => !this.tableExists(t))) this.db.exec(SCHEMA_V2_ADDITIVE_SQL);
      return;
    }
    if (ver !== null) throw new Error(`Unsupported schema_version '${ver}'`);
    const existing = (this.db.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").all() as SqlRow[]).map((r) => sCol(r, "name"));
    let alterRuns = false;
    for (const name of existing) {
      const specs = KERNEL_COLS[name];
      if (!specs) throw new Error(`refusing to initialize non-kernel database containing table '${name}'`);
      const hasRow = this.db.prepare(`SELECT EXISTS(SELECT 1 FROM "${name}") AS e`).get() as SqlRow | undefined;
      if (hasRow && Number(hasRow["e"]) !== 0) {
        throw new TamperDetectedError("corrupt schema_meta: missing schema_version on non-empty database");
      }
      const cols = (this.db.prepare(`PRAGMA table_info("${name}")`).all() as SqlRow[]).map(
        (c) => `${String(c["name"])}:${String(c["type"]).toUpperCase()}:${Number(c["notnull"])}:${Number(c["pk"])}`,
      );
      const matched = specs.some((s) => s.length === cols.length && s.every((v, i) => v === cols[i]));
      if (!matched) throw new Error(`existing empty table '${name}' does not match checkpoint-fsm schema`);
      if (name === "runs" && cols.length === 6) alterRuns = true;
    }
    if (alterRuns) this.db.exec("ALTER TABLE runs ADD COLUMN state_schema_version INTEGER NOT NULL DEFAULT 1;");
    this.db.exec(SCHEMA_V2_CORE_SQL);
    this.db.exec(SCHEMA_V2_ADDITIVE_SQL);
    this.db.prepare("INSERT INTO schema_meta(key, value) VALUES ('schema_version', ?)").run(SCHEMA_VERSION);
  }

  readSchemaVersion(): number {
    const v = this.detectSchemaVersion();
    if (v === "1") return 1;
    if (v === "2") return 2;
    if (v === null) throw new TamperDetectedError("missing schema_version in schema_meta");
    throw new Error(`Unsupported schema_version '${v}'`);
  }

  requireSchemaV2(): void {
    if (this.readSchemaVersion() < 2) {
      throw new Error("database is schema v1; run migrate_to_latest() / 'checkpoint-fsm migrate' first");
    }
  }

  static open(dbPath: string): Journal { return new Journal(new DatabaseSync(dbPath)); }
  static openInMemory(): Journal { return new Journal(new DatabaseSync(":memory:")); }
  close(): void { this.db.close(); }
  rawDb(): DatabaseSync { return this.db; }

  withImmediateTransaction<T>(fn: () => T): T {
    this.db.exec("BEGIN IMMEDIATE;");
    try {
      const res = fn();
      this.db.exec("COMMIT;");
      return res;
    } catch (err) {
      try { this.db.exec("ROLLBACK;"); } catch { /* already rolled back */ }
      throw err;
    }
  }

  verifyIntegrity(): void {
    const row = this.db.prepare("PRAGMA integrity_check").get() as SqlRow | undefined;
    if (!row || Object.values(row)[0] !== "ok") throw new TamperDetectedError("integrity_check failed");
  }

  private verifyAllBranches(): [string, string, number, string][] {
    for (const r of this.db.prepare("SELECT run_id FROM runs ORDER BY run_id").all() as SqlRow[]) {
      this.runHeaderHash(sCol(r, "run_id"));
    }
    const pairs = this.db.prepare("SELECT run_id, branch_id FROM branches ORDER BY run_id, branch_id").all() as SqlRow[];
    const tips: [string, string, number, string][] = [];
    for (const p of pairs) {
      const [rid, bid] = [sCol(p, "run_id"), sCol(p, "branch_id")];
      const hist = this.resolveHistory(rid, bid, null);
      const tip = hist[hist.length - 1]!;
      tips.push([rid, bid, tip.seq, tip.entry_hash]);
    }
    return tips;
  }

  migrateToLatest(nowMs: number): MigrationReport {
    validateSafeInt(nowMs, "now_ms");
    this.verifyIntegrity();
    const preTips = this.verifyAllBranches();
    const preDigest = hashMigrationDigest(preTips);
    if (this.readSchemaVersion() === 2) {
      return {
        from_version: "2", to_version: "2", migrated: false, branches_verified: preTips.length,
        pre_digest: preDigest, post_digest: preDigest, migrated_at_ms: nowMs,
      };
    }
    return this.withImmediateTransaction(() => {
      const curVer = this.readSchemaVersion();
      const lockedTips = this.verifyAllBranches();
      const lockedPre = hashMigrationDigest(lockedTips);
      if (curVer === 2) {
        return {
          from_version: "2", to_version: "2", migrated: false, branches_verified: lockedTips.length,
          pre_digest: lockedPre, post_digest: lockedPre, migrated_at_ms: nowMs,
        };
      }
      this.db.exec("ALTER TABLE runs ADD COLUMN state_schema_version INTEGER NOT NULL DEFAULT 1;");
      this.db.exec(SCHEMA_V2_ADDITIVE_SQL);
      this.db.prepare("UPDATE schema_meta SET value = ? WHERE key = 'schema_version'").run(SCHEMA_VERSION);
      const postTips = this.verifyAllBranches();
      const postDigest = hashMigrationDigest(postTips);
      if (postDigest !== lockedPre) throw new TamperDetectedError("migration post_digest mismatch");
      this.db.prepare("INSERT INTO schema_migrations(from_version,to_version,pre_digest,post_digest,branches_verified,migrated_at_ms) VALUES('1','2',?,?,?,?)").run(lockedPre, postDigest, postTips.length, nowMs);
      return {
        from_version: "1", to_version: "2", migrated: true, branches_verified: postTips.length,
        pre_digest: lockedPre, post_digest: postDigest, migrated_at_ms: nowMs,
      };
    });
  }

  createRun<P extends string, S extends { readonly phase: P }, Ev, Ef>(
    wf: Workflow<P, S, Ev, Ef>, runId: string, limit: BudgetLimit, interval: number, nowMs: number,
  ): JournalEntry {
    if (!runId || interval < 1) throw new Error("invalid runId or interval");
    validateGraph(wf);
    validateSafeInt(interval, "checkpoint_interval");
    validateSafeInt(nowMs, "now_ms");
    const sver = wf.stateSchemaVersion;
    const init = wf.initialState();
    const inv = wf.checkInvariants(init);
    if (inv !== null) throw new Error(`invariant violation: ${inv}`);
    const initJ = canonicalJson(init);
    const limJ = canonicalJson(limit.toJSON());
    const rh = hashRunHeaderVersioned(runId, wf.name, limit.toJSON(), interval, sver);
    const stH = hashState(init);
    const fxH = hashEffects([]);
    const spJ = canonicalJson(ZERO_SPENT);
    const entryHash = hashEntry({
      run_id: runId, branch_id: "main", seq: 0, prev_hash: rh, phase: init.phase,
      event_json: "null", state_hash: stH, effects_hash: fxH, budget_spent: ZERO_SPENT,
    });
    this.withImmediateTransaction(() => {
      const dbVer = this.readSchemaVersion();
      if (sver > 1 && dbVer < 2) this.requireSchemaV2();
      if (dbVer === 1) {
        this.db.prepare("INSERT INTO runs(run_id,workflow_name,initial_state_json,budget_limit_json,checkpoint_interval,created_at_ms) VALUES(?,?,?,?,?,?)").run(runId, wf.name, initJ, limJ, interval, nowMs);
      } else {
        this.db.prepare("INSERT INTO runs(run_id,workflow_name,initial_state_json,budget_limit_json,checkpoint_interval,created_at_ms,state_schema_version) VALUES(?,?,?,?,?,?,?)").run(runId, wf.name, initJ, limJ, interval, nowMs, sver);
      }
      this.db.prepare("INSERT INTO branches VALUES(?,'main',NULL,0,?,'active',NULL,?)").run(runId, rh, nowMs);
      this.db.prepare("INSERT INTO journal_entries VALUES(?,'main',0,?,?,?,'null',?,'[]',?,?,?)").run(runId, rh, entryHash, init.phase, stH, fxH, spJ, nowMs);
      this.db.prepare("INSERT INTO snapshots VALUES(?,'main',0,?,?)").run(runId, initJ, stH);
    });
    return {
      run_id: runId, branch_id: "main", seq: 0, prev_hash: rh, entry_hash: entryHash,
      phase: init.phase, event_json: "null", state_hash: stH, effects_json: "[]",
      effects_hash: fxH, budget_spent: ZERO_SPENT, recorded_at_ms: nowMs,
    };
  }

  getRun(runId: string): RunRecord {
    const base = this.readSchemaVersion() === 1 ? Q_RUN_V1 : Q_RUN_V2;
    const r = this.db.prepare(`${base} WHERE run_id = ?`).get(runId) as SqlRow | undefined;
    if (!r) throw new Error(`Run not found: ${runId}`);
    const interval = nCol(r, "checkpoint_interval");
    if (interval < 1) throw new TamperDetectedError("checkpoint_interval must be >= 1");
    const sver = nCol(r, "state_schema_version");
    if (sver < 1 || sver > 0xffffffff) throw new TamperDetectedError(`invalid state_schema_version ${sver}`);
    return {
      run_id: sCol(r, "run_id"), workflow_name: sCol(r, "workflow_name"), initial_state_json: sCol(r, "initial_state_json"),
      budget_limit: new BudgetLimit(JSON.parse(sCol(r, "budget_limit_json")) as BudgetLimitSpec),
      checkpoint_interval: interval, created_at_ms: nCol(r, "created_at_ms"), state_schema_version: sver,
    };
  }

  getBranch(runId: string, branchId: string): BranchRecord {
    const r = this.db.prepare("SELECT * FROM branches WHERE run_id = ? AND branch_id = ?").get(runId, branchId) as SqlRow | undefined;
    if (!r) throw new Error(`Branch not found: ${runId}/${branchId}`);
    const st = sCol(r, "status");
    if (!VALID_BR.has(st)) throw new TamperDetectedError(`branch status '${st}'`);
    return {
      run_id: sCol(r, "run_id"), branch_id: sCol(r, "branch_id"), parent_branch_id: osCol(r, "parent_branch_id"),
      fork_seq: nCol(r, "fork_seq"), fork_hash: sCol(r, "fork_hash"), status: st as BranchStatus,
      halt_reason: osCol(r, "halt_reason"), created_at_ms: nCol(r, "created_at_ms"),
    };
  }

  listBranches(runId: string): BranchRecord[] {
    const rows = this.db.prepare("SELECT branch_id FROM branches WHERE run_id = ? ORDER BY created_at_ms, branch_id").all(runId) as SqlRow[];
    return rows.map((r) => this.getBranch(runId, sCol(r, "branch_id")));
  }

  listEffects(runId: string, branchId: string): EffectRecord[] {
    const rows = this.db.prepare("SELECT * FROM effect_ledger WHERE run_id = ? AND branch_id = ? ORDER BY seq, effect_index").all(runId, branchId) as SqlRow[];
    return rows.map(parseEffectRow);
  }

  resolveSegments(runId: string, branchId: string, upTo: number | null): HistorySegment[] {
    const chain: BranchRecord[] = [];
    const seen = new Set<string>();
    let cur: string | null = branchId;
    while (cur !== null) {
      if (chain.length >= MAX_ANCESTRY_DEPTH || seen.has(cur)) throw new TamperDetectedError("cyclic or deep ancestry");
      seen.add(cur);
      const b = this.getBranch(runId, cur);
      chain.push(b);
      cur = b.parent_branch_id;
    }
    let upper = upTo;
    const out: HistorySegment[] = [];
    const maxStmt = this.db.prepare("SELECT MAX(seq) AS m FROM journal_entries WHERE run_id = ? AND branch_id = ?");
    for (const b of chain) {
      const row = maxStmt.get(runId, b.branch_id) as SqlRow | undefined;
      const maxS = row ? onCol(row, "m") : null;
      const isFork = b.parent_branch_id !== null;
      const low = isFork ? b.fork_seq + 1 : 0;
      const cand = maxS === null ? null : upper === null ? maxS : Math.min(maxS, upper);
      const high = cand !== null && cand >= low ? cand : null;
      if (isFork) upper = upper === null ? b.fork_seq : Math.min(upper, b.fork_seq);
      out.push({ branch: b, low_seq: low, high_seq: high });
    }
    return out.reverse();
  }

  private runHeaderHash(runId: string): string {
    const r = this.getRun(runId);
    return hashRunHeaderVersioned(r.run_id, r.workflow_name, r.budget_limit.toJSON(), r.checkpoint_interval, r.state_schema_version);
  }

  private loadEntriesFrom(runId: string, runHash: string, segs: readonly HistorySegment[], minSeq: number): JournalEntry[] {
    const entries: JournalEntry[] = [];
    const entStmt = this.db.prepare("SELECT * FROM journal_entries WHERE run_id = ? AND branch_id = ? AND seq >= ? AND seq <= ? ORDER BY seq");
    const hashStmt = this.db.prepare("SELECT entry_hash FROM journal_entries WHERE run_id = ? AND branch_id = ? AND seq = ?");
    for (let i = 0; i < segs.length; i++) {
      const seg = segs[i]!;
      if (seg.branch.parent_branch_id !== null) {
        const target = seg.branch.fork_seq;
        let found: string | null = null;
        for (let j = i - 1; j >= 0; j--) {
          const anc = segs[j]!;
          if (target >= anc.low_seq) {
            const hr = hashStmt.get(runId, anc.branch.branch_id, target) as SqlRow | undefined;
            if (hr) found = sCol(hr, "entry_hash");
            break;
          }
        }
        if (found !== seg.branch.fork_hash) throw new TamperDetectedError(`fork_hash mismatch on '${seg.branch.branch_id}'`);
      } else if (seg.branch.fork_hash !== runHash) {
        throw new TamperDetectedError("root branch fork_hash / run header mismatch");
      }
      if (seg.high_seq !== null && seg.high_seq >= minSeq) {
        for (const r of entStmt.all(runId, seg.branch.branch_id, Math.max(seg.low_seq, minSeq), seg.high_seq) as SqlRow[]) {
          entries.push(parseEntryRow(r));
        }
      }
    }
    return entries;
  }

  resolveHistory(runId: string, branchId: string, upTo: number | null = null): JournalEntry[] {
    const run = this.getRun(runId);
    const rh = hashRunHeaderVersioned(run.run_id, run.workflow_name, run.budget_limit.toJSON(), run.checkpoint_interval, run.state_schema_version);
    const entries = this.loadEntriesFrom(runId, rh, this.resolveSegments(runId, branchId, upTo), 0);
    verifyChain(entries, rh);
    ENTRY_SCHEMA_VER.set(entries, run.state_schema_version);
    return entries;
  }

  loadSnapshotTail<S>(runId: string, branchId: string, upTo: number | null = null): { snapshotSeq: number; snapshotState: S; tailEntries: JournalEntry[] } {
    const run = this.getRun(runId);
    const rh = hashRunHeaderVersioned(run.run_id, run.workflow_name, run.budget_limit.toJSON(), run.checkpoint_interval, run.state_schema_version);
    const segs = this.resolveSegments(runId, branchId, upTo);
    const snapStmt = this.db.prepare("SELECT seq, state_json, state_hash FROM snapshots WHERE run_id = ? AND branch_id = ? AND seq >= ? AND seq <= ? ORDER BY seq DESC LIMIT 1");
    let found: { seq: number; sj: string; sh: string } | null = null;
    for (let i = segs.length - 1; i >= 0; i--) {
      const seg = segs[i]!;
      if (seg.high_seq === null) continue;
      const r = snapStmt.get(runId, seg.branch.branch_id, seg.low_seq, seg.high_seq) as SqlRow | undefined;
      if (r) { found = { seq: nCol(r, "seq"), sj: sCol(r, "state_json"), sh: sCol(r, "state_hash") }; break; }
    }
    if (!found) {
      found = { seq: 0, sj: run.initial_state_json, sh: hashStateRawJson(run.initial_state_json) };
    }
    const tail = this.loadEntriesFrom(runId, rh, segs, found.seq);
    verifyChain(tail, found.seq === 0 ? rh : null);
    const h = hashStateRawJson(found.sj);
    if (tail[0]!.seq !== found.seq || h !== found.sh || h !== tail[0]!.state_hash) {
      throw new TamperDetectedError(`snapshot tamper at seq ${found.seq}`);
    }
    ENTRY_SCHEMA_VER.set(tail, run.state_schema_version);
    return { snapshotSeq: found.seq, snapshotState: JSON.parse(found.sj) as S, tailEntries: tail };
  }

  forkBranch(runId: string, from: string, atSeq: number, newBr: string, mode: ForkMode, nowMs: number): BranchRecord {
    if (!newBr) throw new Error("empty newBranch");
    validateSafeInt(atSeq, "at_seq");
    validateSafeInt(nowMs, "now_ms");
    return this.withImmediateTransaction(() => {
      const rh = this.runHeaderHash(runId);
      const segs = this.resolveSegments(runId, from, atSeq);
      const hist = this.loadEntriesFrom(runId, rh, segs, atSeq);
      const fe = hist[hist.length - 1];
      if (!fe || fe.seq !== atSeq) throw new Error(`seq ${atSeq} not found`);
      verifyChain(hist, atSeq === 0 ? rh : null);
      this.db.prepare("INSERT INTO branches VALUES(?,?,?,?,?,'active',NULL,?)").run(runId, newBr, from, atSeq, fe.entry_hash, nowMs);
      if (mode === "requeue_unapplied") {
        const req = this.db.prepare("SELECT seq, effect_index, effect_json FROM effect_ledger WHERE run_id = ? AND branch_id = ? AND seq >= ? AND seq <= ? AND (applied_seq IS NULL OR applied_seq > ?) AND (cancelled_at_seq IS NULL OR cancelled_at_seq > ?) ORDER BY seq, effect_index");
        const ins = this.db.prepare("INSERT INTO effect_ledger(idempotency_key,run_id,branch_id,seq,effect_index,effect_json,status,attempts,cancelled_at_seq,updated_at_ms) VALUES(?,?,?,?,?,?,'pending',0,NULL,?)");
        for (const seg of segs) {
          if (seg.high_seq === null) continue;
          for (const r of req.all(runId, seg.branch.branch_id, seg.low_seq, seg.high_seq, atSeq, atSeq) as SqlRow[]) {
            const [ss, idx, ej] = [nCol(r, "seq"), nCol(r, "effect_index"), sCol(r, "effect_json")];
            ins.run(effectIdempotencyKey(runId, newBr, ss, idx, JSON.parse(ej)), runId, newBr, ss, idx, ej, nowMs);
          }
        }
      }
      return this.getBranch(runId, newBr);
    });
  }

  cancelPendingEffectsInTx(runId: string, br: string, atSeq: number, nowMs: number): void {
    this.db.prepare("UPDATE effect_ledger SET status='cancelled', cancelled_at_seq=?, updated_at_ms=? WHERE run_id=? AND branch_id=? AND status='pending' AND applied_seq IS NULL").run(atSeq, nowMs, runId, br);
  }

  appendStepInTx<P extends string, S extends { readonly phase: P }, Ev, Ef>(
    wf: Workflow<P, S, Ev, Ef>, runId: string, brId: string, event: Ev, usage: BudgetUsage, nowMs: number, appliedKey: string | null,
  ): AppendOutcome<S, Ef> {
    validateSafeInt(nowMs, "now_ms");
    validateUsage(usage);
    const run = this.getRun(runId);
    if (run.workflow_name !== wf.name) throw new Error(`workflow mismatch: ${run.workflow_name}`);
    if (run.state_schema_version !== wf.stateSchemaVersion) {
      throw new Error(`state_schema_version mismatch: workflow expects ${wf.stateSchemaVersion}, run is ${run.state_schema_version}`);
    }
    const br = this.getBranch(runId, brId);
    if (br.status !== "active") throw new Error(`branch '${brId}' halted (${br.status})`);

    const tail = this.loadSnapshotTail<S>(runId, brId, null);
    const { tip, state: curState } = foldEntries(wf, tail.snapshotState, tail.tailEntries);
    if (appliedKey === null) {
      const pre = run.budget_limit.checkPreDispatch(tip.budget_spent, ZERO_USAGE);
      if (pre !== null) throw new Error(`budget exceeded on ${pre.dimension}`);
    }
    const out = executePureStep(wf, curState, event);
    const newSeq = validateSafeInt(tip.seq + 1, "seq");
    const nextSpent = applyBudgetStep(tip.budget_spent, usage);
    const evJ = canonicalJson(event);
    const stJ = canonicalJson(out.state);
    const stH = hashState(out.state);
    const fxJ = canonicalJson(out.effects);
    const fxH = hashEffects(out.effects);
    const spJ = canonicalJson(nextSpent);
    const entryHash = hashEntry({
      run_id: runId, branch_id: brId, seq: newSeq, prev_hash: tip.entry_hash,
      phase: out.state.phase, event_json: evJ, state_hash: stH, effects_hash: fxH, budget_spent: nextSpent,
    });
    this.db.prepare("INSERT INTO journal_entries VALUES(?,?,?,?,?,?,?,?,?,?,?,?)").run(
      runId, brId, newSeq, tip.entry_hash, entryHash, out.state.phase, evJ, stH, fxJ, fxH, spJ, nowMs,
    );
    if (appliedKey !== null) {
      const info = this.db.prepare("UPDATE effect_ledger SET applied_seq=?, updated_at_ms=? WHERE idempotency_key=? AND applied_seq IS NULL").run(newSeq, nowMs, appliedKey);
      if (Number(info.changes) !== 1) throw new Error(`effect '${appliedKey}' already applied`);
    }
    const viol = run.budget_limit.checkPostStep(nextSpent);
    const term = wf.isTerminal(out.state.phase);
    const cancelled = viol !== null || term;
    const est: EffectStatus = cancelled ? "cancelled" : "pending";
    const cseq = cancelled ? newSeq : null;
    const insEff = this.db.prepare("INSERT INTO effect_ledger(idempotency_key,run_id,branch_id,seq,effect_index,effect_json,status,attempts,cancelled_at_seq,updated_at_ms) VALUES(?,?,?,?,?,?,?,0,?,?)");
    for (let i = 0; i < out.effects.length; i++) {
      const eff = out.effects[i]!;
      insEff.run(effectIdempotencyKey(runId, brId, newSeq, i, eff), runId, brId, newSeq, i, canonicalJson(eff), est, cseq, nowMs);
    }
    if (viol !== null) {
      this.cancelPendingEffectsInTx(runId, brId, newSeq, nowMs);
      this.db.prepare("UPDATE branches SET status='halted_budget', halt_reason=? WHERE run_id=? AND branch_id=?").run(canonicalJson(viol), runId, brId);
    } else if (term) {
      this.cancelPendingEffectsInTx(runId, brId, newSeq, nowMs);
      this.db.prepare("UPDATE branches SET status='completed' WHERE run_id=? AND branch_id=?").run(runId, brId);
    }
    if (newSeq % run.checkpoint_interval === 0 || term || viol !== null) {
      this.db.prepare("INSERT INTO snapshots(run_id,branch_id,seq,state_json,state_hash) VALUES(?,?,?,?,?)").run(runId, brId, newSeq, stJ, stH);
    }
    return {
      entry: {
        run_id: runId, branch_id: brId, seq: newSeq, prev_hash: tip.entry_hash, entry_hash: entryHash,
        phase: out.state.phase, event_json: evJ, state_hash: stH, effects_json: fxJ, effects_hash: fxH,
        budget_spent: nextSpent, recorded_at_ms: nowMs,
      },
      state: out.state, effects: out.effects, budget_violation: viol,
    };
  }

  appendStep<P extends string, S extends { readonly phase: P }, Ev, Ef>(
    wf: Workflow<P, S, Ev, Ef>, runId: string, brId: string, ev: Ev, usage: BudgetUsage, nowMs: number,
  ): AppendOutcome<S, Ef> {
    return this.withImmediateTransaction(() => this.appendStepInTx(wf, runId, brId, ev, usage, nowMs, null));
  }
}
