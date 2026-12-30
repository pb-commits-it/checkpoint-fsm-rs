use crate::budget::{BudgetLimit, BudgetSpent, BudgetUsage, BudgetViolation};
use crate::canonical::*;
use crate::error::KernelError;
use crate::fsm::{PhaseEnum, Workflow, execute_pure_step, validate_graph};
use crate::replay::fold_entries;
use rusqlite::{Connection, OptionalExtension, Params, Row, params};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::Path;

pub const SCHEMA_VERSION: &str = "1";
pub const MAX_ANCESTRY_DEPTH: usize = 256;
pub const DEFAULT_CHECKPOINT_INTERVAL: u64 = 16;

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS runs (run_id TEXT PRIMARY KEY, workflow_name TEXT NOT NULL, initial_state_json TEXT NOT NULL, budget_limit_json TEXT NOT NULL, checkpoint_interval INTEGER NOT NULL, created_at_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS branches (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, parent_branch_id TEXT, fork_seq INTEGER NOT NULL, fork_hash TEXT NOT NULL, status TEXT NOT NULL, halt_reason TEXT, created_at_ms INTEGER NOT NULL, PRIMARY KEY (run_id, branch_id), FOREIGN KEY (run_id) REFERENCES runs(run_id));
CREATE TABLE IF NOT EXISTS journal_entries (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, prev_hash TEXT NOT NULL, entry_hash TEXT NOT NULL, phase TEXT NOT NULL, event_json TEXT NOT NULL, state_hash TEXT NOT NULL, effects_json TEXT NOT NULL, effects_hash TEXT NOT NULL, budget_spent_json TEXT NOT NULL, recorded_at_ms INTEGER NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id) REFERENCES branches(run_id, branch_id));
CREATE TABLE IF NOT EXISTS snapshots (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, state_json TEXT NOT NULL, state_hash TEXT NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id, seq) REFERENCES journal_entries(run_id, branch_id, seq));
CREATE TABLE IF NOT EXISTS effect_ledger (idempotency_key TEXT PRIMARY KEY, run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, effect_index INTEGER NOT NULL, effect_json TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, outcome_event_json TEXT, usage_json TEXT, error_text TEXT, applied_seq INTEGER, cancelled_at_seq INTEGER, updated_at_ms INTEGER NOT NULL, UNIQUE (run_id, branch_id, seq, effect_index), FOREIGN KEY (run_id, branch_id) REFERENCES branches(run_id, branch_id));
CREATE INDEX IF NOT EXISTS idx_effect_ledger_branch_queue ON effect_ledger(run_id, branch_id, applied_seq, seq, effect_index);";

const Q_INS_EFF: &str = "INSERT INTO effect_ledger(idempotency_key,run_id,branch_id,seq,effect_index,effect_json,status,attempts,cancelled_at_seq,updated_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,0,?8,?9)";

pub(crate) type BRef<'a> = (&'a Connection, &'a str, &'a str);
pub(crate) type Segment = (BranchRecord, u64, Option<u64>);
pub(crate) type Tail<S> = (u64, S, Vec<JournalEntry>);
type KRes<T> = Result<T, KernelError>;

macro_rules! status_enum {
    ($name:ident, [ $( $v:ident => $s:literal ),+ ]) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name { $( $v ),+ }
        impl $name {
            pub fn as_str(self) -> &'static str { match self { $( Self::$v => $s ),+ } }
            pub fn parse(s: &str) -> KRes<Self> { parse_json(&format!("\"{s}\"")) }
        }
    };
}
status_enum!(BranchStatus, [Active => "active", Completed => "completed", HaltedBudget => "halted_budget", HaltedAmbiguous => "halted_ambiguous", HaltedError => "halted_error"]);
status_enum!(EffectStatus, [Pending => "pending", Dispatched => "dispatched", Completed => "completed", Failed => "failed", Cancelled => "cancelled"]);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkMode {
    RequeueUnapplied,
    CleanEventFork,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRecord {
    pub run_id: String,
    pub workflow_name: String,
    pub initial_state_json: String,
    pub budget_limit: BudgetLimit,
    pub checkpoint_interval: u64,
    pub created_at_ms: u64,
}
impl RunRecord {
    pub(crate) fn header_hash(&self) -> KRes<String> {
        let (r, w, l, ci) = (
            &self.run_id,
            &self.workflow_name,
            &self.budget_limit,
            self.checkpoint_interval,
        );
        hash_run_header(r, w, l, ci).map_err(tamper)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchRecord {
    pub run_id: String,
    pub branch_id: String,
    pub parent_branch_id: Option<String>,
    pub fork_seq: u64,
    pub fork_hash: String,
    pub status: BranchStatus,
    pub halt_reason: Option<String>,
    pub created_at_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalEntry {
    pub run_id: String,
    pub branch_id: String,
    pub seq: u64,
    pub prev_hash: String,
    pub entry_hash: String,
    pub phase: String,
    pub event_json: String,
    pub state_hash: String,
    pub effects_json: String,
    pub effects_hash: String,
    pub budget_spent: BudgetSpent,
    pub recorded_at_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectRecord {
    pub idempotency_key: String,
    pub run_id: String,
    pub branch_id: String,
    pub seq: u64,
    pub effect_index: u64,
    pub effect_json: String,
    pub status: EffectStatus,
    pub attempts: u64,
    pub outcome_event_json: Option<String>,
    pub usage: Option<BudgetUsage>,
    pub error_text: Option<String>,
    pub applied_seq: Option<u64>,
    pub cancelled_at_seq: Option<u64>,
    pub updated_at_ms: u64,
}
#[derive(Debug, Clone)]
pub struct AppendOutcome<S, E> {
    pub entry: JournalEntry,
    pub state: S,
    pub effects: Vec<E>,
    pub budget_violation: Option<BudgetViolation>,
}

fn tamper(e: impl std::fmt::Display) -> KernelError {
    KernelError::TamperDetected(e.to_string())
}
fn parse_json<T: DeserializeOwned>(s: &str) -> KRes<T> {
    serde_json::from_str(s).map_err(tamper)
}

struct TxGuard<'a>(&'a Connection, bool);
impl Drop for TxGuard<'_> {
    fn drop(&mut self) {
        if !self.1 {
            let _ = self.0.execute_batch("ROLLBACK;");
        }
    }
}

impl JournalEntry {
    fn compute_hash(&self) -> KRes<String> {
        let e = self;
        let inp = EntryHashInput {
            run_id: &e.run_id,
            branch_id: &e.branch_id,
            seq: e.seq,
            prev_hash: &e.prev_hash,
            phase: &e.phase,
            event_json: &e.event_json,
            state_hash: &e.state_hash,
            effects_hash: &e.effects_hash,
            budget_spent: &e.budget_spent,
        };
        hash_entry(&inp).map_err(tamper)
    }

    fn create_and_persist<S: Serialize, E: Serialize>(
        (c, run, br): BRef<'_>,
        (seq, prev, phase, ev_j): (u64, String, &str, String),
        (st, st_j, fx): (&S, &str, &[E]),
        (spent, now, snap): (BudgetSpent, u64, bool),
    ) -> KRes<Self> {
        let mut e = Self {
            run_id: run.into(),
            branch_id: br.into(),
            seq,
            prev_hash: prev,
            entry_hash: String::new(),
            phase: phase.into(),
            event_json: ev_j,
            state_hash: hash_state(st)?,
            effects_json: canonical_json_string(fx)?,
            effects_hash: hash_effects(fx)?,
            budget_spent: spent,
            recorded_at_ms: now,
        };
        e.entry_hash = e.compute_hash()?;
        let (sp, s, t) = (canonical_json_string(&spent)?, seq as i64, now as i64);
        let (a, b, p, h) = (&e.run_id, &e.branch_id, &e.prev_hash, &e.entry_hash);
        let (ph, ev, sh) = (&e.phase, &e.event_json, &e.state_hash);
        let (ej, eh) = (&e.effects_json, &e.effects_hash);
        let iq = "INSERT INTO journal_entries VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)";
        c.execute(iq, params![a, b, s, p, h, ph, ev, sh, ej, eh, &sp, t])?;
        if snap {
            let sq = "INSERT OR REPLACE INTO snapshots VALUES(?1,?2,?3,?4,?5)";
            c.execute(sq, params![a, b, s, st_j, sh])?;
        }
        Ok(e)
    }
}

pub struct Journal {
    conn: Connection,
}

impl Journal {
    pub fn open(path: impl AsRef<Path>) -> KRes<Self> {
        Self::init(Connection::open(path)?)
    }
    pub fn open_in_memory() -> KRes<Self> {
        Self::init(Connection::open_in_memory()?)
    }
    fn init(conn: Connection) -> KRes<Self> {
        let p = "PRAGMA busy_timeout=5000; PRAGMA trusted_schema=OFF; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;";
        conn.execute_batch(p)?;
        conn.execute_batch(SCHEMA_SQL)?;
        let q = "SELECT value FROM schema_meta WHERE key='schema_version'";
        let ver: Option<String> = conn.query_row(q, [], |r| r.get(0)).optional()?;
        match ver.as_deref() {
            None => {
                let ins = "INSERT INTO schema_meta VALUES('schema_version',?1)";
                conn.execute(ins, [SCHEMA_VERSION])?;
            }
            Some(SCHEMA_VERSION) => {}
            Some(v) => return Err(KernelError::InvalidInput(format!("bad schema '{v}'"))),
        }
        Ok(Self { conn })
    }
    /// Opt-in weaker durability (`PRAGMA synchronous = NORMAL`) for throughput benchmarking only.
    pub fn set_synchronous_normal(&self) -> KRes<()> {
        self.conn.execute_batch("PRAGMA synchronous=NORMAL;")?;
        Ok(())
    }
    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }
    pub(crate) fn with_immediate_tx<T>(&self, f: impl FnOnce(&Connection) -> KRes<T>) -> KRes<T> {
        self.conn.execute_batch("BEGIN IMMEDIATE;")?;
        let mut guard = TxGuard(&self.conn, false);
        let v = f(&self.conn)?;
        self.conn.execute_batch("COMMIT;")?;
        guard.1 = true;
        Ok(v)
    }
    pub fn verify_integrity(&self) -> KRes<()> {
        let q = "PRAGMA integrity_check";
        let res: String = self.conn.query_row(q, [], |r| r.get(0))?;
        if res != "ok" {
            return Err(tamper(format!("integrity_check: {res}")));
        }
        Ok(())
    }

    pub fn create_run<W: Workflow>(
        &self,
        wf: &W,
        run: &str,
        lim: BudgetLimit,
        interval: u64,
        now: u64,
    ) -> KRes<JournalEntry> {
        if run.is_empty() || interval == 0 {
            return Err(KernelError::InvalidInput("bad run_id or interval".into()));
        }
        validate_graph(wf)?;
        lim.validate()?;
        validate_safe_u64(interval)?;
        validate_safe_u64(now)?;
        let init = wf.initial_state();
        wf.check_invariants(&init)
            .map_err(KernelError::InvariantViolation)?;
        let (init_j, lim_j) = (canonical_json_string(&init)?, canonical_json_string(&lim)?);
        let rh = hash_run_header(run, wf.name(), &lim, interval)?;
        let (ci, t, ph) = (interval as i64, now as i64, W::phase(&init).as_str());
        let fx: &[W::Effect] = &[];
        let m = (0, rh, ph, "null".into());
        let d = (&init, init_j.as_str(), fx);
        self.with_immediate_tx(|c| {
            let r1 = "INSERT INTO runs VALUES(?1,?2,?3,?4,?5,?6)";
            let r2 = "INSERT INTO branches VALUES(?1,'main',NULL,0,?2,'active',NULL,?3)";
            c.execute(r1, params![run, wf.name(), &init_j, &lim_j, ci, t])?;
            c.execute(r2, params![run, &m.1, t])?;
            JournalEntry::create_and_persist((c, run, "main"), m, d, (BudgetSpent::ZERO, now, true))
        })
    }

    pub fn get_run(&self, id: &str) -> KRes<RunRecord> {
        query_run(&self.conn, id)
    }
    pub fn get_branch(&self, run: &str, br: &str) -> KRes<BranchRecord> {
        query_branch((&self.conn, run, br))
    }
    pub fn list_runs(&self) -> KRes<Vec<RunRecord>> {
        let q = "SELECT * FROM runs ORDER BY created_at_ms, run_id";
        query_all(&self.conn, q, [], row_run)
    }
    pub fn list_branches(&self, id: &str) -> KRes<Vec<BranchRecord>> {
        let q = "SELECT * FROM branches WHERE run_id=?1 ORDER BY created_at_ms, branch_id";
        query_all(&self.conn, q, [id], row_branch)
    }
    pub fn list_effects(&self, id: &str, br: &str) -> KRes<Vec<EffectRecord>> {
        let q = "SELECT * FROM effect_ledger WHERE run_id=?1 AND branch_id=?2 ORDER BY seq, effect_index";
        query_all(&self.conn, q, params![id, br], row_effect)
    }
    pub fn resolve_history(
        &self,
        run: &str,
        br: &str,
        up_to: Option<u64>,
    ) -> KRes<Vec<JournalEntry>> {
        let rh = query_run(&self.conn, run)?.header_hash()?;
        let segs = resolve_segments_on((&self.conn, run, br), up_to)?;
        let es = load_entries_from(&self.conn, run, &rh, &segs, 0)?;
        verify_chain(&es, Some(&rh))?;
        Ok(es)
    }

    pub fn fork_branch(
        &self,
        run: &str,
        from: &str,
        at: u64,
        new_br: &str,
        mode: ForkMode,
        now: u64,
    ) -> KRes<BranchRecord> {
        if new_br.is_empty() {
            return Err(KernelError::InvalidInput("empty new_branch".into()));
        }
        validate_safe_u64(at)?;
        validate_safe_u64(now)?;
        self.with_immediate_tx(|c| {
            let rh = query_run(c, run)?.header_hash()?;
            let segs = resolve_segments_on((c, run, from), Some(at))?;
            let hist = load_entries_from(c, run, &rh, &segs, at)?;
            let fe = hist.last().filter(|e| e.seq == at).ok_or_else(|| KernelError::NotFound(format!("seq {at}")))?;
            verify_chain(&hist, (at == 0).then_some(rh.as_str()))?;
            let (aseq, t) = (at as i64, now as i64);
            let bq = "INSERT INTO branches VALUES(?1,?2,?3,?4,?5,'active',NULL,?6)";
            c.execute(bq, params![run, new_br, from, aseq, &fe.entry_hash, t])?;
            if mode == ForkMode::RequeueUnapplied {
                let rq = "SELECT seq,effect_index,effect_json FROM effect_ledger WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4 AND (applied_seq IS NULL OR applied_seq>?5) AND (cancelled_at_seq IS NULL OR cancelled_at_seq>?5) ORDER BY seq,effect_index";
                for (br, lo, hi_opt) in &segs {
                    let Some(hi) = hi_opt else { continue };
                    let p = params![run, &br.branch_id, *lo as i64, *hi as i64, aseq];
                    let rows = query_all(c, rq, p, |r| Ok((u64_col(r, 0)?, u64_col(r, 1)?, r.get::<_, String>(2)?)))?;
                    for (ss, idx, ej) in rows {
                        let k = effect_idempotency_key_value(run, new_br, ss, idx, &parse_json(&ej)?)?;
                        let (s, i, nc) = (ss as i64, idx as i64, None::<i64>);
                        c.execute(Q_INS_EFF, params![&k, run, new_br, s, i, &ej, "pending", nc, t])?;
                    }
                }
            }
            query_branch((c, run, new_br))
        })
    }

    pub fn append_step<W: Workflow>(
        &self,
        wf: &W,
        run: &str,
        br: &str,
        ev: &W::Event,
        u: BudgetUsage,
        now: u64,
    ) -> KRes<AppendOutcome<W::State, W::Effect>> {
        self.with_immediate_tx(|c| append_step_in_tx((c, run, br), wf, ev, u, now, None))
    }
}

pub(crate) fn append_step_in_tx<W: Workflow>(
    (c, run_id, br_id): BRef<'_>,
    wf: &W,
    ev: &W::Event,
    u: BudgetUsage,
    now: u64,
    applied_key: Option<&str>,
) -> KRes<AppendOutcome<W::State, W::Effect>> {
    validate_safe_u64(now)?;
    u.validate()?;
    let run = query_run(c, run_id)?;
    if run.workflow_name != wf.name() {
        return Err(KernelError::InvalidInput("workflow mismatch".into()));
    }
    let br = query_branch((c, run_id, br_id))?;
    if br.status != BranchStatus::Active {
        let status = br.status.as_str().into();
        let reason = br.halt_reason.unwrap_or_default();
        return Err(KernelError::BranchHalted {
            branch_id: br_id.into(),
            status,
            reason,
        });
    }
    let (_, snap_st, tail) = load_snapshot_tail_on((c, run_id, br_id), wf, None)?;
    let (tip, cur_state) = fold_entries(wf, snap_st, &tail)?;
    if applied_key.is_none() {
        run.budget_limit
            .check_pre_dispatch(&tip.budget_spent, &BudgetUsage::ZERO)?;
    }
    let out = execute_pure_step(wf, &cur_state, ev)?;
    let seq = validate_safe_u64(tip.seq.saturating_add(1))?;
    let spent = tip.budget_spent.apply_step(&u)?;
    let ph = W::phase(&out.state);
    let viol = run.budget_limit.check_post_step(&spent).err();
    let term = W::is_terminal(ph);
    let snap = seq % run.checkpoint_interval == 0 || term || viol.is_some();
    let (ev_j, st_j) = (
        canonical_json_string(ev)?,
        canonical_json_string(&out.state)?,
    );
    let m = (seq, tip.entry_hash, ph.as_str(), ev_j);
    let d = (&out.state, st_j.as_str(), out.effects.as_slice());
    let entry = JournalEntry::create_and_persist((c, run_id, br_id), m, d, (spent, now, snap))?;

    let (ns, t) = (seq as i64, now as i64);
    let aq = "UPDATE effect_ledger SET applied_seq=?1, updated_at_ms=?2 WHERE idempotency_key=?3 AND applied_seq IS NULL";
    if let Some(key) = applied_key
        && c.execute(aq, params![ns, t, key])? != 1
    {
        return Err(KernelError::InvalidInput("effect already applied".into()));
    }
    let (est, cseq) = if viol.is_some() || term {
        ("cancelled", Some(ns))
    } else {
        ("pending", None)
    };
    for (idx, eff) in out.effects.iter().enumerate() {
        let k = effect_idempotency_key(run_id, br_id, seq, idx as u64, eff)?;
        let ej = canonical_json_string(eff)?;
        c.execute(
            Q_INS_EFF,
            params![&k, run_id, br_id, ns, idx as i64, &ej, est, cseq, t],
        )?;
    }
    if viol.is_some() || term {
        cancel_pending_on((c, run_id, br_id), seq, now)?;
        if let Some(v) = viol {
            let rj = canonical_json_string(&v)?;
            let bq = "UPDATE branches SET status='halted_budget', halt_reason=?1 WHERE run_id=?2 AND branch_id=?3";
            c.execute(bq, params![&rj, run_id, br_id])?;
        } else {
            let bq = "UPDATE branches SET status='completed' WHERE run_id=?1 AND branch_id=?2";
            c.execute(bq, params![run_id, br_id])?;
        }
    }
    Ok(AppendOutcome {
        entry,
        state: out.state,
        effects: out.effects,
        budget_violation: viol,
    })
}

pub(crate) fn cancel_pending_on((c, run, br): BRef<'_>, at: u64, now: u64) -> KRes<()> {
    let q = "UPDATE effect_ledger SET status='cancelled', cancelled_at_seq=?1, updated_at_ms=?2 WHERE run_id=?3 AND branch_id=?4 AND status='pending' AND applied_seq IS NULL";
    c.execute(q, params![at as i64, now as i64, run, br])?;
    Ok(())
}

fn verify_chain(es: &[JournalEntry], genesis_prev: Option<&str>) -> KRes<()> {
    let first = es.first().ok_or_else(|| tamper("empty history"))?;
    if let Some(gp) = genesis_prev
        && (first.seq != 0 || first.prev_hash != gp)
    {
        return Err(tamper("invalid genesis entry or run header mismatch"));
    }
    for (i, e) in es.iter().enumerate() {
        if i > 0 && (e.seq != es[i - 1].seq + 1 || e.prev_hash != es[i - 1].entry_hash) {
            return Err(tamper(format!("chain break at seq {}", e.seq)));
        }
        let bad_fx = hash_effects_raw_json(&e.effects_json).map_err(tamper)? != e.effects_hash;
        if bad_fx || e.compute_hash()? != e.entry_hash {
            return Err(tamper(format!("integrity mismatch at seq {}", e.seq)));
        }
    }
    Ok(())
}

fn load_entries_from(
    c: &Connection,
    run: &str,
    rh: &str,
    segs: &[Segment],
    min: u64,
) -> KRes<Vec<JournalEntry>> {
    let hq = "SELECT entry_hash FROM journal_entries WHERE run_id=?1 AND branch_id=?2 AND seq=?3";
    let eq = "SELECT * FROM journal_entries WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4 ORDER BY seq";
    let mut entries = Vec::new();
    for (i, (br, lo, hi_opt)) in segs.iter().enumerate() {
        if br.parent_branch_id.is_some() {
            let t = br.fork_seq;
            let owner = segs[..i].iter().rev().find(|(_, alo, _)| t >= *alo);
            let found = owner.and_then(|(a, _, _)| {
                let p = params![run, &a.branch_id, t as i64];
                c.query_row(hq, p, |r| r.get::<_, String>(0)).ok()
            });
            if found.as_deref() != Some(br.fork_hash.as_str()) {
                return Err(tamper(format!("fork_hash mismatch on '{}'", br.branch_id)));
            }
        } else if br.fork_hash != rh {
            return Err(tamper("root branch fork_hash / run header mismatch"));
        }
        if let Some(hi) = hi_opt
            && *hi >= min
        {
            let p = params![run, &br.branch_id, (*lo).max(min) as i64, *hi as i64];
            entries.extend(query_all(c, eq, p, row_entry)?);
        }
    }
    Ok(entries)
}

pub(crate) fn resolve_segments_on(
    (c, run, br): BRef<'_>,
    up_to: Option<u64>,
) -> KRes<Vec<Segment>> {
    let (mut chain, mut seen, mut cur) = (Vec::new(), HashSet::new(), br.to_string());
    loop {
        if chain.len() >= MAX_ANCESTRY_DEPTH || !seen.insert(cur.clone()) {
            return Err(tamper("cyclic or over-deep ancestry"));
        }
        let rec = query_branch((c, run, &cur))?;
        let next = rec.parent_branch_id.clone();
        chain.push(rec);
        let Some(p) = next else { break };
        cur = p;
    }
    let (mut upper, mut out) = (up_to, Vec::with_capacity(chain.len()));
    let q = "SELECT MAX(seq) FROM journal_entries WHERE run_id=?1 AND branch_id=?2";
    for rec in chain {
        let raw_max: Option<i64> = c.query_row(q, params![run, &rec.branch_id], |r| r.get(0))?;
        let max_s = raw_max.map(checked_u64).transpose()?;
        let is_fork = rec.parent_branch_id.is_some();
        let low = if is_fork { rec.fork_seq + 1 } else { 0 };
        let high = max_s.and_then(|m| {
            let h = upper.map_or(m, |u| m.min(u));
            (h >= low).then_some(h)
        });
        if is_fork {
            upper = Some(upper.map_or(rec.fork_seq, |u| u.min(rec.fork_seq)));
        }
        out.push((rec, low, high));
    }
    out.reverse();
    Ok(out)
}

pub(crate) fn load_snapshot_tail_on<W: Workflow>(
    (c, run, br): BRef<'_>,
    _wf: &W,
    up_to: Option<u64>,
) -> KRes<Tail<W::State>> {
    let sq = "SELECT seq,state_json,state_hash FROM snapshots WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4 ORDER BY seq DESC LIMIT 1";
    let run_rec = query_run(c, run)?;
    let rh = run_rec.header_hash()?;
    let segs = resolve_segments_on((c, run, br), up_to)?;
    let found: Option<(i64, String, String)> = segs.iter().rev().find_map(|(b, lo, hi_opt)| {
        let p = params![run, &b.branch_id, *lo as i64, (*hi_opt)? as i64];
        c.query_row(sq, p, |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .ok()
    });
    let (snap_seq, snap_j, snap_h) = match found {
        Some((s, j, h)) => (checked_u64(s)?, j, h),
        None => (
            0,
            run_rec.initial_state_json.clone(),
            hash_state_raw_json(&run_rec.initial_state_json).map_err(tamper)?,
        ),
    };
    let tail = load_entries_from(c, run, &rh, &segs, snap_seq)?;
    verify_chain(&tail, (snap_seq == 0).then_some(rh.as_str()))?;
    let h = hash_state_raw_json(&snap_j).map_err(tamper)?;
    if tail[0].seq != snap_seq || h != snap_h || h != tail[0].state_hash {
        return Err(tamper(format!("snapshot tamper at seq {snap_seq}")));
    }
    Ok((snap_seq, parse_json(&snap_j)?, tail))
}

fn checked_u64(v: i64) -> KRes<u64> {
    let u = u64::try_from(v).map_err(|_| tamper(format!("negative sqlite int {v}")))?;
    validate_safe_u64(u).map_err(tamper)
}
fn u64_col(r: &Row<'_>, i: usize) -> KRes<u64> {
    checked_u64(r.get::<_, i64>(i)?)
}
fn opt_u64_col(r: &Row<'_>, i: usize) -> KRes<Option<u64>> {
    r.get::<_, Option<i64>>(i)?.map(checked_u64).transpose()
}
fn query_all<T, P: Params>(
    c: &Connection,
    sql: &str,
    p: P,
    mut f: impl FnMut(&Row<'_>) -> KRes<T>,
) -> KRes<Vec<T>> {
    let mut st = c.prepare(sql)?;
    let rows = st.query_map(p, |r| Ok(f(r)))?;
    rows.map(|r| r?).collect()
}
fn query_one<T, P: Params>(
    c: &Connection,
    sql: &str,
    p: P,
    f: fn(&Row<'_>) -> KRes<T>,
    msg: String,
) -> KRes<T> {
    c.query_row(sql, p, |r| Ok(f(r)))
        .optional()?
        .ok_or(KernelError::NotFound(msg))?
}
pub(crate) fn query_run(c: &Connection, id: &str) -> KRes<RunRecord> {
    let q = "SELECT * FROM runs WHERE run_id=?1";
    query_one(c, q, [id], row_run, format!("run '{id}'"))
}
pub(crate) fn query_branch((c, run, br): BRef<'_>) -> KRes<BranchRecord> {
    let q = "SELECT * FROM branches WHERE run_id=?1 AND branch_id=?2";
    query_one(c, q, params![run, br], row_branch, format!("branch '{br}'"))
}

fn row_run(r: &Row<'_>) -> KRes<RunRecord> {
    let budget_limit: BudgetLimit = parse_json(&r.get::<_, String>(3)?)?;
    budget_limit.validate().map_err(tamper)?;
    let checkpoint_interval = u64_col(r, 4)?;
    if checkpoint_interval == 0 {
        return Err(tamper("checkpoint_interval must be >= 1"));
    }
    Ok(RunRecord {
        run_id: r.get(0)?,
        workflow_name: r.get(1)?,
        initial_state_json: r.get(2)?,
        budget_limit,
        checkpoint_interval,
        created_at_ms: u64_col(r, 5)?,
    })
}
fn row_branch(r: &Row<'_>) -> KRes<BranchRecord> {
    Ok(BranchRecord {
        run_id: r.get(0)?,
        branch_id: r.get(1)?,
        parent_branch_id: r.get(2)?,
        fork_seq: u64_col(r, 3)?,
        fork_hash: r.get(4)?,
        status: BranchStatus::parse(&r.get::<_, String>(5)?)?,
        halt_reason: r.get(6)?,
        created_at_ms: u64_col(r, 7)?,
    })
}
fn row_entry(r: &Row<'_>) -> KRes<JournalEntry> {
    let sj: String = r.get(10)?;
    let budget_spent: BudgetSpent = parse_json(&sj)?;
    budget_spent.validate().map_err(tamper)?;
    if sj != canonical_json_string(&budget_spent).map_err(tamper)? {
        return Err(tamper("non-canonical budget_spent_json"));
    }
    Ok(JournalEntry {
        run_id: r.get(0)?,
        branch_id: r.get(1)?,
        seq: u64_col(r, 2)?,
        prev_hash: r.get(3)?,
        entry_hash: r.get(4)?,
        phase: r.get(5)?,
        event_json: r.get(6)?,
        state_hash: r.get(7)?,
        effects_json: r.get(8)?,
        effects_hash: r.get(9)?,
        budget_spent,
        recorded_at_ms: u64_col(r, 11)?,
    })
}
pub(crate) fn row_effect(r: &Row<'_>) -> KRes<EffectRecord> {
    let u_raw: Option<String> = r.get(9)?;
    Ok(EffectRecord {
        idempotency_key: r.get(0)?,
        run_id: r.get(1)?,
        branch_id: r.get(2)?,
        seq: u64_col(r, 3)?,
        effect_index: u64_col(r, 4)?,
        effect_json: r.get(5)?,
        status: EffectStatus::parse(&r.get::<_, String>(6)?)?,
        attempts: u64_col(r, 7)?,
        outcome_event_json: r.get(8)?,
        usage: u_raw.as_deref().map(parse_json).transpose()?,
        error_text: r.get(10)?,
        applied_seq: opt_u64_col(r, 11)?,
        cancelled_at_seq: opt_u64_col(r, 12)?,
        updated_at_ms: u64_col(r, 13)?,
    })
}
