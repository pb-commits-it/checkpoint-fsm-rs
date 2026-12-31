use crate::budget::{BudgetLimit, BudgetSpent, BudgetUsage, BudgetViolation};
use crate::canonical::*;
use crate::compaction::*;
use crate::error::KernelError;
use crate::fsm::{PhaseEnum, Workflow, execute_pure_step, validate_graph};
use crate::migration::{MigrationReport, SchemaMigrationRecord};
use crate::replay::fold_entries;
use crate::saga::{RollbackInspection, RollbackOrigin};
use rusqlite::{Connection, OptionalExtension, Params, Row, params};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

pub const MIN_SUPPORTED_SCHEMA_VERSION: &str = "1";
pub const SCHEMA_VERSION: &str = "2";
pub const MAX_ANCESTRY_DEPTH: usize = 256;
pub const DEFAULT_CHECKPOINT_INTERVAL: u64 = 16;

const SCHEMA_V2_CORE_SQL: &str = "
CREATE TABLE IF NOT EXISTS schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS runs (run_id TEXT PRIMARY KEY, workflow_name TEXT NOT NULL, initial_state_json TEXT NOT NULL, budget_limit_json TEXT NOT NULL, checkpoint_interval INTEGER NOT NULL, created_at_ms INTEGER NOT NULL, state_schema_version INTEGER NOT NULL DEFAULT 1);
CREATE TABLE IF NOT EXISTS branches (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, parent_branch_id TEXT, fork_seq INTEGER NOT NULL, fork_hash TEXT NOT NULL, status TEXT NOT NULL, halt_reason TEXT, created_at_ms INTEGER NOT NULL, PRIMARY KEY (run_id, branch_id), FOREIGN KEY (run_id) REFERENCES runs(run_id));
CREATE TABLE IF NOT EXISTS journal_entries (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, prev_hash TEXT NOT NULL, entry_hash TEXT NOT NULL, phase TEXT NOT NULL, event_json TEXT NOT NULL, state_hash TEXT NOT NULL, effects_json TEXT NOT NULL, effects_hash TEXT NOT NULL, budget_spent_json TEXT NOT NULL, recorded_at_ms INTEGER NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id) REFERENCES branches(run_id, branch_id));
CREATE TABLE IF NOT EXISTS snapshots (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, state_json TEXT NOT NULL, state_hash TEXT NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id, seq) REFERENCES journal_entries(run_id, branch_id, seq));
CREATE TABLE IF NOT EXISTS effect_ledger (idempotency_key TEXT PRIMARY KEY, run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, effect_index INTEGER NOT NULL, effect_json TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, outcome_event_json TEXT, usage_json TEXT, error_text TEXT, applied_seq INTEGER, cancelled_at_seq INTEGER, updated_at_ms INTEGER NOT NULL, UNIQUE (run_id, branch_id, seq, effect_index), FOREIGN KEY (run_id, branch_id) REFERENCES branches(run_id, branch_id));
CREATE INDEX IF NOT EXISTS idx_effect_ledger_branch_queue ON effect_ledger(run_id, branch_id, applied_seq, seq, effect_index);";

const SCHEMA_V2_ADDITIVE_SQL: &str = "
CREATE TABLE IF NOT EXISTS schema_migrations (id INTEGER PRIMARY KEY AUTOINCREMENT, from_version TEXT NOT NULL, to_version TEXT NOT NULL, pre_digest TEXT NOT NULL, post_digest TEXT NOT NULL, branches_verified INTEGER NOT NULL, migrated_at_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS snapshot_deltas (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, base_branch_id TEXT NOT NULL, base_seq INTEGER NOT NULL, delta_json TEXT NOT NULL, delta_hash TEXT NOT NULL, state_hash TEXT NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id, seq) REFERENCES journal_entries(run_id, branch_id, seq), FOREIGN KEY (run_id, base_branch_id, base_seq) REFERENCES snapshots(run_id, branch_id, seq) ON DELETE RESTRICT);
CREATE INDEX IF NOT EXISTS idx_snapshot_deltas_base ON snapshot_deltas(run_id, base_branch_id, base_seq);
CREATE TABLE IF NOT EXISTS compaction_log (id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, branch_id TEXT NOT NULL, pruned_snapshots INTEGER NOT NULL, deltas_created INTEGER NOT NULL, retained_full_snapshots INTEGER NOT NULL, min_retained_seq INTEGER NOT NULL, compacted_at_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS compensation_claims (compensation_key TEXT PRIMARY KEY, origin_effect_key TEXT NOT NULL UNIQUE, run_id TEXT NOT NULL, claimed_by_branch TEXT NOT NULL, claimed_at_seq INTEGER NOT NULL, status TEXT NOT NULL, updated_at_ms INTEGER NOT NULL, FOREIGN KEY (run_id) REFERENCES runs(run_id));";

const KERNEL_SCHEMAS: &str = "\
schema_meta=key:TEXT:0:1,value:TEXT:1:0
runs=run_id:TEXT:0:1,workflow_name:TEXT:1:0,initial_state_json:TEXT:1:0,budget_limit_json:TEXT:1:0,checkpoint_interval:INTEGER:1:0,created_at_ms:INTEGER:1:0
runs=run_id:TEXT:0:1,workflow_name:TEXT:1:0,initial_state_json:TEXT:1:0,budget_limit_json:TEXT:1:0,checkpoint_interval:INTEGER:1:0,created_at_ms:INTEGER:1:0,state_schema_version:INTEGER:1:0
branches=run_id:TEXT:1:1,branch_id:TEXT:1:2,parent_branch_id:TEXT:0:0,fork_seq:INTEGER:1:0,fork_hash:TEXT:1:0,status:TEXT:1:0,halt_reason:TEXT:0:0,created_at_ms:INTEGER:1:0
journal_entries=run_id:TEXT:1:1,branch_id:TEXT:1:2,seq:INTEGER:1:3,prev_hash:TEXT:1:0,entry_hash:TEXT:1:0,phase:TEXT:1:0,event_json:TEXT:1:0,state_hash:TEXT:1:0,effects_json:TEXT:1:0,effects_hash:TEXT:1:0,budget_spent_json:TEXT:1:0,recorded_at_ms:INTEGER:1:0
snapshots=run_id:TEXT:1:1,branch_id:TEXT:1:2,seq:INTEGER:1:3,state_json:TEXT:1:0,state_hash:TEXT:1:0
effect_ledger=idempotency_key:TEXT:0:1,run_id:TEXT:1:0,branch_id:TEXT:1:0,seq:INTEGER:1:0,effect_index:INTEGER:1:0,effect_json:TEXT:1:0,status:TEXT:1:0,attempts:INTEGER:1:0,outcome_event_json:TEXT:0:0,usage_json:TEXT:0:0,error_text:TEXT:0:0,applied_seq:INTEGER:0:0,cancelled_at_seq:INTEGER:0:0,updated_at_ms:INTEGER:1:0
schema_migrations=id:INTEGER:0:1,from_version:TEXT:1:0,to_version:TEXT:1:0,pre_digest:TEXT:1:0,post_digest:TEXT:1:0,branches_verified:INTEGER:1:0,migrated_at_ms:INTEGER:1:0
snapshot_deltas=run_id:TEXT:1:1,branch_id:TEXT:1:2,seq:INTEGER:1:3,base_branch_id:TEXT:1:0,base_seq:INTEGER:1:0,delta_json:TEXT:1:0,delta_hash:TEXT:1:0,state_hash:TEXT:1:0
compaction_log=id:INTEGER:0:1,run_id:TEXT:1:0,branch_id:TEXT:1:0,pruned_snapshots:INTEGER:1:0,deltas_created:INTEGER:1:0,retained_full_snapshots:INTEGER:1:0,min_retained_seq:INTEGER:1:0,compacted_at_ms:INTEGER:1:0
compensation_claims=compensation_key:TEXT:0:1,origin_effect_key:TEXT:1:0,run_id:TEXT:1:0,claimed_by_branch:TEXT:1:0,claimed_at_seq:INTEGER:1:0,status:TEXT:1:0,updated_at_ms:INTEGER:1:0";

const V2_TABS: &[&str] = &[
    "schema_migrations",
    "snapshot_deltas",
    "compaction_log",
    "compensation_claims",
];
const Q_INS_EFF: &str = "INSERT INTO effect_ledger(idempotency_key,run_id,branch_id,seq,effect_index,effect_json,status,attempts,cancelled_at_seq,updated_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,0,?8,?9)";
const Q_RUN_V1: &str = "SELECT run_id,workflow_name,initial_state_json,budget_limit_json,checkpoint_interval,created_at_ms,1 AS state_schema_version FROM runs";
const Q_RUN_V2: &str = "SELECT run_id,workflow_name,initial_state_json,budget_limit_json,checkpoint_interval,created_at_ms,state_schema_version FROM runs";
const Q_INS_R1: &str = "INSERT INTO runs(run_id,workflow_name,initial_state_json,budget_limit_json,checkpoint_interval,created_at_ms) VALUES(?1,?2,?3,?4,?5,?6)";
const Q_INS_R2: &str = "INSERT INTO runs(run_id,workflow_name,initial_state_json,budget_limit_json,checkpoint_interval,created_at_ms,state_schema_version) VALUES(?1,?2,?3,?4,?5,?6,?7)";
const Q_INS_BR: &str = "INSERT INTO branches VALUES(?1,?2,?3,?4,?5,'active',NULL,?6)";
const Q_INS_MIG: &str = "INSERT INTO schema_migrations(from_version,to_version,pre_digest,post_digest,branches_verified,migrated_at_ms) VALUES('1','2',?1,?2,?3,?4)";
const Q_INS_CLOG: &str = "INSERT INTO compaction_log(run_id,branch_id,pruned_snapshots,deltas_created,retained_full_snapshots,min_retained_seq,compacted_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7)";
const Q_SNAP_ONE: &str = "SELECT seq,state_json,state_hash FROM snapshots WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4 ORDER BY seq DESC LIMIT 1";
const Q_DELTA_ONE: &str = "SELECT seq,base_branch_id,base_seq,delta_json,delta_hash,state_hash FROM snapshot_deltas WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4 ORDER BY seq DESC LIMIT 1";
const Q_DELTA_DEP: &str = "SELECT seq,delta_json,delta_hash,state_hash FROM snapshot_deltas WHERE run_id=?1 AND branch_id=?2 AND base_branch_id=?2 AND base_seq=?3 ORDER BY seq";
const Q_REQUEUE: &str = "SELECT seq,effect_index,effect_json FROM effect_ledger WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4 AND (applied_seq IS NULL OR applied_seq>?5) AND (cancelled_at_seq IS NULL OR cancelled_at_seq>?5) ORDER BY seq,effect_index";
const Q_CANCEL_P: &str = "UPDATE effect_ledger SET status='cancelled',cancelled_at_seq=?1,updated_at_ms=?2 WHERE run_id=?3 AND branch_id=?4 AND status='pending' AND applied_seq IS NULL";
const Q_MARK_COMP: &str = "UPDATE effect_ledger SET applied_seq=?1,updated_at_ms=?2 WHERE run_id=?3 AND branch_id=?4 AND status='completed' AND applied_seq IS NULL";
const Q_RB_LOC: &str = "SELECT idempotency_key,branch_id,seq,effect_index,effect_json,status FROM effect_ledger WHERE run_id=?1 AND branch_id=?2 AND status IN ('completed','dispatched')";
const Q_RB_ANC: &str = "SELECT idempotency_key,branch_id,seq,effect_index,effect_json FROM effect_ledger WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4 AND status='completed' AND applied_seq IS NOT NULL AND applied_seq<=?5";
const Q_INS_D: &str = "INSERT INTO snapshot_deltas(run_id,branch_id,seq,base_branch_id,base_seq,delta_json,delta_hash,state_hash) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)";
const Q_REP_D: &str = "INSERT OR REPLACE INTO snapshot_deltas(run_id,branch_id,seq,base_branch_id,base_seq,delta_json,delta_hash,state_hash) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)";

pub(crate) type BRef<'a> = (&'a Connection, &'a str, &'a str);
pub(crate) type Segment = (BranchRecord, u64, Option<u64>);
pub(crate) type Tail<S> = (u64, S, Vec<JournalEntry>);
pub(crate) type RawTail = (u64, String, Vec<JournalEntry>);
type KRes<T> = Result<T, KernelError>;
type SnapRow = (u64, String, String);
type RbFork<S, E> = (BranchRecord, RollbackInspection, AppendOutcome<S, E>);
type RbOut<W> = AppendOutcome<<W as Workflow>::State, <W as Workflow>::Effect>;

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
dto! {
    pub struct RunRecord { pub run_id: String, pub workflow_name: String, pub initial_state_json: String, pub budget_limit: BudgetLimit, pub checkpoint_interval: u64, pub created_at_ms: u64, pub state_schema_version: u32 }
    pub struct BranchRecord { pub run_id: String, pub branch_id: String, pub parent_branch_id: Option<String>, pub fork_seq: u64, pub fork_hash: String, pub status: BranchStatus, pub halt_reason: Option<String>, pub created_at_ms: u64 }
    pub struct JournalEntry { pub run_id: String, pub branch_id: String, pub seq: u64, pub prev_hash: String, pub entry_hash: String, pub phase: String, pub event_json: String, pub state_hash: String, pub effects_json: String, pub effects_hash: String, pub budget_spent: BudgetSpent, pub recorded_at_ms: u64 }
    pub struct EffectRecord { pub idempotency_key: String, pub run_id: String, pub branch_id: String, pub seq: u64, pub effect_index: u64, pub effect_json: String, pub status: EffectStatus, pub attempts: u64, pub outcome_event_json: Option<String>, pub usage: Option<BudgetUsage>, pub error_text: Option<String>, pub applied_seq: Option<u64>, pub cancelled_at_seq: Option<u64>, pub updated_at_ms: u64 }
}
impl RunRecord {
    pub(crate) fn header_hash(&self) -> KRes<String> {
        let (r, w, l) = (&self.run_id, &self.workflow_name, &self.budget_limit);
        hash_run_header_versioned(r, w, l, self.checkpoint_interval, self.state_schema_version)
            .map_err(tamper)
    }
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
fn inv(m: impl Into<String>) -> KernelError {
    KernelError::InvalidInput(m.into())
}
fn req(ok: bool, msg: &str) -> KRes<()> {
    if ok { Ok(()) } else { Err(inv(msg)) }
}
fn req_t(ok: bool, msg: &str) -> KRes<()> {
    if ok { Ok(()) } else { Err(tamper(msg)) }
}
fn parse_json<T: DeserializeOwned>(s: &str) -> KRes<T> {
    serde_json::from_str(s).map_err(tamper)
}
pub(crate) fn check_workflow_match<W: Workflow>(run: &RunRecord, wf: &W) -> KRes<()> {
    req(run.workflow_name == wf.name(), "workflow mismatch")?;
    let (e, g) = (W::STATE_SCHEMA_VERSION, run.state_schema_version);
    let m = format!("state_schema_version mismatch: workflow expects {e}, run is {g}");
    req(g == e, &m)
}

struct TxGuard<'a>(&'a Connection, bool);
impl Drop for TxGuard<'_> {
    fn drop(&mut self) {
        if !self.1 {
            let _ = self.0.execute_batch("ROLLBACK;");
        }
    }
}
fn with_tx<T>(c: &Connection, f: impl FnOnce(&Connection) -> KRes<T>) -> KRes<T> {
    c.execute_batch("BEGIN IMMEDIATE;")?;
    let mut g = TxGuard(c, false);
    let v = f(c)?;
    c.execute_batch("COMMIT;")?;
    g.1 = true;
    Ok(v)
}

pub(crate) fn table_exists(c: &Connection, name: &str) -> KRes<bool> {
    let q = "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)";
    Ok(c.query_row(q, [name], |r| r.get::<_, i64>(0))? != 0)
}
fn detect_ver(c: &Connection) -> KRes<Option<String>> {
    if !table_exists(c, "schema_meta")? {
        return Ok(None);
    }
    let q = "SELECT value FROM schema_meta WHERE key='schema_version'";
    Ok(c.query_row(q, [], |r| r.get(0)).optional()?)
}
pub(crate) fn read_schema_version(c: &Connection) -> KRes<u32> {
    match detect_ver(c)?.as_deref() {
        Some("1") => Ok(1),
        Some("2") => Ok(2),
        Some(v) => Err(inv(format!("unsupported schema_version '{v}'"))),
        None => Err(tamper("missing schema_version in schema_meta")),
    }
}
pub(crate) fn require_schema_v2(c: &Connection) -> KRes<()> {
    let m = "database is schema v1; run migrate_to_latest() / 'checkpoint-fsm migrate' first";
    req(read_schema_version(c)? >= 2, m)
}
fn ensure_v2_additive(c: &Connection) -> KRes<()> {
    for &t in V2_TABS {
        if !table_exists(c, t)? {
            c.execute_batch(SCHEMA_V2_ADDITIVE_SQL)?;
            break;
        }
    }
    Ok(())
}

fn init_fresh_or_recover_in_tx(c: &Connection) -> KRes<()> {
    match detect_ver(c)?.as_deref() {
        Some("1") => return Ok(()),
        Some("2") => return ensure_v2_additive(c),
        Some(v) => return Err(inv(format!("unsupported schema_version '{v}'"))),
        None => {}
    }
    let qt = "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name";
    let mut alter_runs = false;
    for name in query_all(c, qt, [], |r| Ok(r.get::<_, String>(0)?))? {
        let mut specs = Vec::new();
        for l in KERNEL_SCHEMAS.lines() {
            if let Some((t, s)) = l.split_once('=')
                && t == name
            {
                specs.push(s);
            }
        }
        req(
            !specs.is_empty(),
            &format!("refusing non-kernel table '{name}'"),
        )?;
        let qn = format!("SELECT EXISTS(SELECT 1 FROM \"{name}\")");
        req_t(
            c.query_row(&qn, [], |r| r.get::<_, i64>(0))? == 0,
            "missing schema_version",
        )?;
        let qi = format!("PRAGMA table_info(\"{name}\")");
        let cols = query_all(c, &qi, [], |r| {
            let (cn, ct): (String, String) = (r.get(1)?, r.get(2)?);
            let (nn, pk): (i64, i64) = (r.get(3)?, r.get(5)?);
            Ok(format!("{cn}:{}:{nn}:{pk}", ct.to_uppercase()))
        })?;
        let sig = cols.join(",");
        req(
            specs.contains(&sig.as_str()),
            &format!("table '{name}' schema mismatch"),
        )?;
        alter_runs |= name == "runs" && cols.len() == 6;
    }
    if alter_runs {
        let q = "ALTER TABLE runs ADD COLUMN state_schema_version INTEGER NOT NULL DEFAULT 1;";
        c.execute_batch(q)?;
    }
    c.execute_batch(SCHEMA_V2_CORE_SQL)?;
    c.execute_batch(SCHEMA_V2_ADDITIVE_SQL)?;
    let ins = "INSERT INTO schema_meta(key,value) VALUES('schema_version',?1)";
    c.execute(ins, [SCHEMA_VERSION])?;
    Ok(())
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
            let sq = "INSERT INTO snapshots(run_id,branch_id,seq,state_json,state_hash) VALUES(?1,?2,?3,?4,?5)";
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
        conn.execute_batch("PRAGMA busy_timeout=5000; PRAGMA trusted_schema=OFF;")?;
        let p = "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;";
        let mut tries = 0u32;
        loop {
            let res = (|| -> KRes<()> {
                conn.execute_batch(p)?;
                match detect_ver(&conn)?.as_deref() {
                    Some("1") => Ok(()),
                    Some("2") => {
                        let mut missing = false;
                        for &t in V2_TABS {
                            missing |= !table_exists(&conn, t)?;
                        }
                        if missing {
                            with_tx(&conn, ensure_v2_additive)?;
                        }
                        Ok(())
                    }
                    Some(v) => Err(inv(format!("unsupported schema_version '{v}'"))),
                    None => with_tx(&conn, init_fresh_or_recover_in_tx),
                }
            })();
            match res {
                Ok(()) => return Ok(Self { conn }),
                Err(KernelError::Sqlite(rusqlite::Error::SqliteFailure(e, _)))
                    if tries < 25
                        && matches!(
                            e.code,
                            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                        ) =>
                {
                    tries += 1;
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Err(e) => return Err(e),
            }
        }
    }
    pub fn schema_version(&self) -> KRes<String> {
        Ok(read_schema_version(&self.conn)?.to_string())
    }
    pub fn set_synchronous_normal(&self) -> KRes<()> {
        self.pragma("PRAGMA synchronous=NORMAL;")
    }
    pub fn set_cache_size_pages(&self, n: i64) -> KRes<()> {
        self.pragma(&format!("PRAGMA cache_size={n};"))
    }
    pub fn set_wal_autocheckpoint(&self, n: u32) -> KRes<()> {
        self.pragma(&format!("PRAGMA wal_autocheckpoint={n};"))
    }
    fn pragma(&self, sql: &str) -> KRes<()> {
        self.conn.execute_batch(sql)?;
        Ok(())
    }
    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }
    pub(crate) fn with_immediate_tx<T>(&self, f: impl FnOnce(&Connection) -> KRes<T>) -> KRes<T> {
        with_tx(&self.conn, f)
    }
    pub fn verify_integrity(&self) -> KRes<()> {
        let q = "PRAGMA integrity_check";
        let res: String = self.conn.query_row(q, [], |r| r.get(0))?;
        req_t(res == "ok", &format!("integrity_check: {res}"))
    }
    pub fn list_schema_migrations(&self) -> KRes<Vec<SchemaMigrationRecord>> {
        if !table_exists(&self.conn, "schema_migrations")? {
            return Ok(vec![]);
        }
        let q = "SELECT id,from_version,to_version,pre_digest,post_digest,branches_verified,migrated_at_ms FROM schema_migrations ORDER BY id";
        query_all(&self.conn, q, [], |r| {
            Ok(SchemaMigrationRecord {
                id: u64_col(r, 0)?,
                from_version: r.get(1)?,
                to_version: r.get(2)?,
                pre_digest: r.get(3)?,
                post_digest: r.get(4)?,
                branches_verified: u64_col(r, 5)?,
                migrated_at_ms: u64_col(r, 6)?,
            })
        })
    }

    pub fn migrate_to_latest(&self, now_ms: u64) -> KRes<MigrationReport> {
        validate_safe_u64(now_ms)?;
        self.verify_integrity()?;
        let (from, migrated, n, pre, post) = if read_schema_version(&self.conn)? == 2 {
            let tips = verify_all_branches_on(&self.conn)?;
            let d = hash_migration_digest(&tips)?;
            ("2", false, tips.len(), d.clone(), d)
        } else {
            self.with_immediate_tx(|c| {
                let (ver, tips_b) = (read_schema_version(c)?, verify_all_branches_on(c)?);
                let pre = hash_migration_digest(&tips_b)?;
                if ver == 2 {
                    return Ok(("2", false, tips_b.len(), pre.clone(), pre));
                }
                let q =
                    "ALTER TABLE runs ADD COLUMN state_schema_version INTEGER NOT NULL DEFAULT 1;";
                c.execute_batch(q)?;
                c.execute_batch(SCHEMA_V2_ADDITIVE_SQL)?;
                let uq = "UPDATE schema_meta SET value=?1 WHERE key='schema_version'";
                c.execute(uq, [SCHEMA_VERSION])?;
                let tips_a = verify_all_branches_on(c)?;
                let post = hash_migration_digest(&tips_a)?;
                req_t(post == pre, "migration post_digest mismatch")?;
                let p = params![&pre, &post, tips_a.len() as i64, now_ms as i64];
                c.execute(Q_INS_MIG, p)?;
                Ok(("1", true, tips_a.len(), pre, post))
            })?
        };
        Ok(MigrationReport {
            from_version: from.into(),
            to_version: "2".into(),
            migrated,
            branches_verified: n,
            pre_digest: pre,
            post_digest: post,
            migrated_at_ms: now_ms,
        })
    }

    pub fn create_run<W: Workflow>(
        &self,
        wf: &W,
        run: &str,
        lim: BudgetLimit,
        ci: u64,
        now: u64,
    ) -> KRes<JournalEntry> {
        req(!run.is_empty() && ci > 0, "bad run_id or interval")?;
        validate_graph(wf)?;
        lim.validate()?;
        validate_safe_u64(ci)?;
        validate_safe_u64(now)?;
        let (sv, init) = (W::STATE_SCHEMA_VERSION, wf.initial_state());
        wf.check_invariants(&init)
            .map_err(KernelError::InvariantViolation)?;
        let (ij, lj) = (canonical_json_string(&init)?, canonical_json_string(&lim)?);
        let rh = hash_run_header_versioned(run, wf.name(), &lim, ci, sv)?;
        let (cii, t, ph) = (ci as i64, now as i64, W::phase(&init).as_str());
        let fx: &[W::Effect] = &[];
        let (m, d) = ((0, rh, ph, "null".into()), (&init, ij.as_str(), fx));
        self.with_immediate_tx(|c| {
            let dv = read_schema_version(c)?;
            if sv > 1 && dv < 2 {
                require_schema_v2(c)?;
            }
            let wn = wf.name();
            if dv == 1 {
                c.execute(Q_INS_R1, params![run, wn, &ij, &lj, cii, t])?;
            } else {
                let s = i64::from(sv);
                c.execute(Q_INS_R2, params![run, wn, &ij, &lj, cii, t, s])?;
            }
            let bq = "INSERT INTO branches VALUES(?1,'main',NULL,0,?2,'active',NULL,?3)";
            c.execute(bq, params![run, &m.1, t])?;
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
        let q = format!("{} ORDER BY created_at_ms, run_id", run_sql(&self.conn)?);
        query_all(&self.conn, &q, [], row_run)
    }
    pub fn list_branches(&self, id: &str) -> KRes<Vec<BranchRecord>> {
        let q = "SELECT * FROM branches WHERE run_id=?1 ORDER BY created_at_ms, branch_id";
        query_all(&self.conn, q, [id], row_branch)
    }
    pub fn list_effects(&self, id: &str, br: &str) -> KRes<Vec<EffectRecord>> {
        let q = "SELECT * FROM effect_ledger WHERE run_id=?1 AND branch_id=?2 ORDER BY seq, effect_index";
        query_all(&self.conn, q, params![id, br], row_effect)
    }
    pub fn resolve_history(&self, r: &str, b: &str, up: Option<u64>) -> KRes<Vec<JournalEntry>> {
        resolve_history_on((&self.conn, r, b), up)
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
        req(!new_br.is_empty(), "empty new_branch")?;
        validate_safe_u64(at)?;
        validate_safe_u64(now)?;
        self.with_immediate_tx(|c| {
            let rh = query_run(c, run)?.header_hash()?;
            let segs = resolve_segments_on((c, run, from), Some(at))?;
            let hist = load_entries_from(c, run, &rh, &segs, at)?;
            let fe = hist.last().filter(|e| e.seq == at);
            let fe = fe.ok_or_else(|| KernelError::NotFound(format!("seq {at}")))?;
            verify_chain(&hist, (at == 0).then_some(rh.as_str()))?;
            let (aseq, t) = (at as i64, now as i64);
            let bp = params![run, new_br, from, aseq, &fe.entry_hash, t];
            c.execute(Q_INS_BR, bp)?;
            if mode == ForkMode::RequeueUnapplied {
                let row_rq =
                    |r: &Row<'_>| Ok((u64_col(r, 0)?, u64_col(r, 1)?, r.get::<_, String>(2)?));
                for (br, lo, hi_opt) in &segs {
                    let Some(hi) = hi_opt else { continue };
                    let p = params![run, &br.branch_id, *lo as i64, *hi as i64, aseq];
                    for (ss, idx, ej) in query_all(c, Q_REQUEUE, p, row_rq)? {
                        let ev = parse_json(&ej)?;
                        let k = effect_idempotency_key_value(run, new_br, ss, idx, &ev)?;
                        let (s, i, nc) = (ss as i64, idx as i64, None::<i64>);
                        let ep = params![&k, run, new_br, s, i, &ej, "pending", nc, t];
                        c.execute(Q_INS_EFF, ep)?;
                    }
                }
            }
            query_branch((c, run, new_br))
        })
    }

    pub fn append_step<W: Workflow>(
        &self,
        wf: &W,
        r: &str,
        b: &str,
        ev: &W::Event,
        u: BudgetUsage,
        now: u64,
    ) -> KRes<RbOut<W>> {
        self.with_immediate_tx(|c| append_step_in_tx((c, r, b), wf, ev, u, now, None))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn append_step_with_delta<W: Workflow>(
        &self,
        wf: &W,
        r: &str,
        b: &str,
        ev: &W::Event,
        u: BudgetUsage,
        now: u64,
        d_int: u64,
    ) -> KRes<RbOut<W>> {
        req(d_int > 0, "delta_interval >= 1")?;
        validate_safe_u64(d_int)?;
        self.with_immediate_tx(|c| {
            require_schema_v2(c)?;
            let rr = query_run(c, r)?;
            let out = append_step_in_tx((c, r, b), wf, ev, u, now, None)?;
            let seq = out.entry.seq;
            let full = seq % rr.checkpoint_interval == 0
                || W::is_terminal(W::phase(&out.state))
                || out.budget_violation.is_some();
            if !full && seq % d_int == 0 {
                let segs = resolve_segments_on((c, r, b), Some(seq.saturating_sub(1)))?;
                if let Some((b_br, bs, bj, bh)) = latest_full_snap(c, r, &segs)? {
                    let h = hash_state_raw_json(&bj).map_err(tamper)?;
                    req_t(h == bh, &format!("base snap tamper {bs}"))?;
                    let tj = canonical_json_string(&out.state)?;
                    let src = (b_br.as_str(), bs, bj.as_str());
                    let dst = (tj.as_str(), out.entry.state_hash.as_str());
                    write_delta((c, r, b), seq, src, dst, false)?;
                }
            }
            Ok(out)
        })
    }

    pub fn compact_snapshots(
        &self,
        r: &str,
        b: &str,
        p: CompactionPolicy,
        now: u64,
    ) -> KRes<CompactionReport> {
        let mut noop = |_: CompactionCrashPoint| Ok(());
        self.compact_snapshots_with_hook(r, b, p, now, &mut noop)
    }

    pub fn compact_snapshots_with_hook(
        &self,
        r: &str,
        b: &str,
        p: CompactionPolicy,
        now: u64,
        hook: &mut dyn FnMut(CompactionCrashPoint) -> KRes<()>,
    ) -> KRes<CompactionReport> {
        req(p.max_full_snapshots >= 2, "max_full_snapshots >= 2")?;
        validate_safe_u64(now)?;
        let rep = self.with_immediate_tx(|c| compact_in_tx((c, r, b), p, now, hook))?;
        hook(CompactionCrashPoint::PostCommit)?;
        Ok(rep)
    }

    pub fn inspect_rollback_origins(
        &self,
        r: &str,
        b: &str,
        anc: bool,
    ) -> KRes<RollbackInspection> {
        inspect_rb_on((&self.conn, r, b), anc, 0)
    }

    pub fn begin_saga_rollback<W: Workflow>(
        &self,
        wf: &W,
        r: &str,
        b: &str,
        anc: bool,
        now: u64,
        mk: impl FnOnce(&RollbackInspection) -> KRes<W::Event>,
    ) -> KRes<(RollbackInspection, RbOut<W>)> {
        let (_, i, o) =
            self.with_immediate_tx(|c| start_rb_tx((c, r, b), wf, None, anc, now, mk))?;
        Ok((i, o))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn fork_for_rollback<W: Workflow>(
        &self,
        wf: &W,
        r: &str,
        halted: &str,
        rb: &str,
        anc: bool,
        now: u64,
        mk: impl FnOnce(&RollbackInspection) -> KRes<W::Event>,
    ) -> KRes<RbFork<W::State, W::Effect>> {
        req(!rb.is_empty(), "empty rollback_branch")?;
        self.with_immediate_tx(|c| start_rb_tx((c, r, halted), wf, Some(rb), anc, now, mk))
    }
}

fn start_rb_tx<W: Workflow>(
    (c, r, src): BRef<'_>,
    wf: &W,
    rb: Option<&str>,
    anc: bool,
    now: u64,
    mk: impl FnOnce(&RollbackInspection) -> KRes<W::Event>,
) -> KRes<RbFork<W::State, W::Effect>> {
    validate_safe_u64(now)?;
    require_schema_v2(c)?;
    check_workflow_match(&query_run(c, r)?, wf)?;
    let st = query_branch((c, r, src))?.status;
    req(
        st != BranchStatus::Completed,
        "cannot roll back completed branch",
    )?;
    let hist = resolve_history_on((c, r, src), None)?;
    let tip = hist.last().ok_or_else(|| tamper("empty history"))?;
    let nt = now as i64;
    let (tseq, dst, cancelled) = match rb {
        None => {
            req(
                st == BranchStatus::Active,
                "halted branch; use fork_for_rollback",
            )?;
            let bseq = validate_safe_u64(tip.seq.saturating_add(1))? as i64;
            (bseq, src, c.execute(Q_CANCEL_P, params![bseq, nt, r, src])?)
        }
        Some(nb) => {
            req(
                st != BranchStatus::Active,
                "active branch; use begin_saga_rollback",
            )?;
            req(
                st != BranchStatus::HaltedBudget,
                "cannot rollback halted_budget",
            )?;
            let ts = tip.seq as i64;
            c.execute(Q_INS_BR, params![r, nb, src, ts, &tip.entry_hash, nt])?;
            (ts, nb, 0)
        }
    };
    let insp = inspect_rb_on((c, r, src), anc, cancelled)?;
    if rb.is_none() {
        c.execute(Q_MARK_COMP, params![tseq, nt, r, src])?;
    }
    let out = append_step_in_tx((c, r, dst), wf, &mk(&insp)?, BudgetUsage::ZERO, now, None)?;
    Ok((query_branch((c, r, dst))?, insp, out))
}

fn compact_in_tx(
    (c, r, b): BRef<'_>,
    pol: CompactionPolicy,
    now: u64,
    hook: &mut dyn FnMut(CompactionCrashPoint) -> KRes<()>,
) -> KRes<CompactionReport> {
    require_schema_v2(c)?;
    let (_, br_rec) = (query_run(c, r)?, query_branch((c, r, b))?);
    let qs = "SELECT seq,state_json,state_hash FROM snapshots WHERE run_id=?1 AND branch_id=?2 ORDER BY seq ASC";
    let snaps: Vec<SnapRow> = query_all(c, qs, params![r, b], |x| {
        Ok((u64_col(x, 0)?, x.get(1)?, x.get(2)?))
    })?;
    let bytes_before = snap_bytes(c, r, b)?;
    let mut smap = BTreeMap::new();
    for (s, j, h) in &snaps {
        let ch = hash_state_raw_json(j).map_err(tamper)?;
        req_t(ch == *h, &format!("snap tamper {s}"))?;
        smap.insert(*s, (j.as_str(), h.as_str()));
    }
    let mut ret = compute_pinned((c, r, b), &br_rec, &smap, pol.preserve_fork_anchors)?;
    if ret.len() < pol.max_full_snapshots {
        let cands: Vec<u64> = smap.keys().copied().filter(|s| !ret.contains(s)).collect();
        let slots = pol.max_full_snapshots - ret.len();
        if cands.len() <= slots {
            ret.extend(cands);
        } else {
            for k in 0..slots {
                ret.insert(cands[(k + 1) * cands.len() / (slots + 1)]);
            }
        }
    }
    let prev_ret = |s: u64| {
        ret.range(..s)
            .next_back()
            .copied()
            .ok_or_else(|| tamper("no base"))
    };
    let prune: Vec<_> = smap
        .iter()
        .filter(|(s, _)| !ret.contains(s))
        .map(|(&s, &(j, h))| (s, j, h))
        .collect();
    let mut dc = 0usize;
    let row_d = |x: &Row<'_>| -> KRes<(u64, String, String, String)> {
        Ok((u64_col(x, 0)?, x.get(1)?, x.get(2)?, x.get(3)?))
    };
    for &(ps, _, _) in &prune {
        for (ds, dj, dh, dsh) in query_all(c, Q_DELTA_DEP, params![r, b, ps as i64], row_d)? {
            let rec = reconstruct_verified_delta_on(c, r, b, ps, &dj, &dh, &dsh)?;
            let nb = prev_ret(ds)?;
            write_delta((c, r, b), ds, (b, nb, smap[&nb].0), (&rec, &dsh), true)?;
        }
    }
    if pol.convert_pruned_to_delta {
        for &(ps, tj, th) in &prune {
            let bs = prev_ret(ps)?;
            write_delta((c, r, b), ps, (b, bs, smap[&bs].0), (tj, th), true)?;
            dc += 1;
        }
    }
    hook(CompactionCrashPoint::AfterDeltaInsertBeforeDelete)?;
    let qd = "DELETE FROM snapshots WHERE run_id=?1 AND branch_id=?2 AND seq=?3";
    for &(ps, _, _) in &prune {
        c.execute(qd, params![r, b, ps as i64])?;
    }
    let min_ret = ret.iter().next().copied().unwrap_or(0);
    let bytes_after = snap_bytes(c, r, b)?;
    let (pl, dci, rl) = (prune.len() as i64, dc as i64, ret.len() as i64);
    c.execute(
        Q_INS_CLOG,
        params![r, b, pl, dci, rl, min_ret as i64, now as i64],
    )?;
    hook(CompactionCrashPoint::AfterDeleteBeforeCommit)?;
    Ok(CompactionReport {
        run_id: r.into(),
        branch_id: b.into(),
        pruned_snapshots: prune.len(),
        deltas_created: dc,
        retained_full_snapshots: ret.len(),
        min_retained_seq: min_ret,
        bytes_before,
        bytes_after,
        compacted_at_ms: now,
    })
}

fn inspect_rb_on((c, r, b): BRef<'_>, anc: bool, cancelled: usize) -> KRes<RollbackInspection> {
    let segs = resolve_segments_on((c, r, b), None)?;
    let (mut completed, mut ambiguous) = (Vec::new(), Vec::new());
    let mk = |x: &Row<'_>| -> KRes<RollbackOrigin> {
        Ok(RollbackOrigin {
            origin_effect_key: x.get(0)?,
            source_branch: x.get(1)?,
            source_seq: u64_col(x, 2)?,
            source_effect_index: u64_col(x, 3)?,
            effect_json: x.get(4)?,
        })
    };
    let loc = query_all(c, Q_RB_LOC, params![r, b], |x| {
        Ok((mk(x)?, x.get::<_, String>(5)?))
    })?;
    for (o, st) in loc {
        if st == "completed" {
            completed.push(o);
        } else {
            ambiguous.push(o);
        }
    }
    if anc && segs.len() > 1 {
        for i in 0..(segs.len() - 1) {
            let Some(hi) = segs[i].2 else { continue };
            let (ab, lo) = (&segs[i].0.branch_id, segs[i].1 as i64);
            let fs = segs[i + 1].0.fork_seq.min(hi) as i64;
            let p = params![r, ab, lo, hi as i64, fs];
            completed.extend(query_all(c, Q_RB_ANC, p, mk)?);
        }
    }
    let lifo = |a: &RollbackOrigin, x: &RollbackOrigin| {
        let s = x.source_seq.cmp(&a.source_seq);
        let i = x.source_effect_index.cmp(&a.source_effect_index);
        s.then(i)
            .then_with(|| cmp_utf16(&a.origin_effect_key, &x.origin_effect_key))
    };
    completed.sort_by(lifo);
    ambiguous.sort_by(lifo);
    Ok(RollbackInspection {
        completed_origins: completed,
        ambiguous_origins: ambiguous,
        cancelled_pending_count: cancelled,
    })
}

fn compute_pinned(
    (c, r, b): BRef<'_>,
    br: &BranchRecord,
    smap: &BTreeMap<u64, (&str, &str)>,
    preserve: bool,
) -> KRes<BTreeSet<u64>> {
    let mut pinned = BTreeSet::new();
    if let Some(&first) = smap.keys().next() {
        let root0 = br.parent_branch_id.is_none() && smap.contains_key(&0);
        pinned.insert(if root0 { 0 } else { first });
    }
    if let Some(&last) = smap.keys().next_back() {
        pinned.insert(last);
    }
    if preserve {
        let qb = "SELECT branch_id FROM branches WHERE run_id=?1 ORDER BY branch_id";
        for other in query_all(c, qb, [r], |x| Ok(x.get::<_, String>(0)?))? {
            if other == b {
                continue;
            }
            let segs = resolve_segments_on((c, r, &other), None)?;
            if let Some(i) = segs.iter().position(|(x, _, _)| x.branch_id == b)
                && i + 1 < segs.len()
            {
                let ef = segs[i].2.unwrap_or(segs[i + 1].0.fork_seq);
                if let Some((&anc, _)) = smap.range(..=ef).next_back() {
                    pinned.insert(anc);
                }
            }
        }
    }
    let qr = "SELECT DISTINCT base_seq FROM snapshot_deltas WHERE run_id=?1 AND base_branch_id=?2 AND branch_id!=?2";
    for s in query_all(c, qr, params![r, b], |x| u64_col(x, 0))? {
        if smap.contains_key(&s) {
            pinned.insert(s);
        }
    }
    Ok(pinned)
}

fn write_delta(
    (c, r, b): BRef<'_>,
    seq: u64,
    (bb, bs, bj): (&str, u64, &str),
    (tj, th): (&str, &str),
    rep: bool,
) -> KRes<()> {
    let bv: Value = parse_json(&canonicalize_raw_json(bj).map_err(tamper)?)?;
    let tv: Value = parse_json(&canonicalize_raw_json(tj).map_err(tamper)?)?;
    let ops = compute_state_delta(&bv, &tv)?;
    let ch = hash_state(&apply_state_delta(&bv, &ops)?)?;
    req_t(ch == th, &format!("delta mismatch at {seq}"))?;
    let (dj, q) = (
        canonical_json_string(&ops)?,
        if rep { Q_REP_D } else { Q_INS_D },
    );
    let (dh, s, bsi) = (hash_delta_raw_json(&dj)?, seq as i64, bs as i64);
    c.execute(q, params![r, b, s, bb, bsi, &dj, &dh, th])?;
    Ok(())
}

fn latest_full_snap(
    c: &Connection,
    r: &str,
    segs: &[Segment],
) -> KRes<Option<(String, u64, String, String)>> {
    for (b, lo, hi_opt) in segs.iter().rev() {
        let Some(hi) = hi_opt else { continue };
        let p = params![r, &b.branch_id, *lo as i64, *hi as i64];
        let row: Option<(i64, String, String)> = c
            .query_row(Q_SNAP_ONE, p, |x| Ok((x.get(0)?, x.get(1)?, x.get(2)?)))
            .ok();
        if let Some((s, j, h)) = row {
            return Ok(Some((b.branch_id.clone(), checked_u64(s)?, j, h)));
        }
    }
    Ok(None)
}

fn snap_bytes(c: &Connection, r: &str, b: &str) -> KRes<u64> {
    let q1 = "SELECT COALESCE(SUM(LENGTH(CAST(state_json AS BLOB))),0) FROM snapshots WHERE run_id=?1 AND branch_id=?2";
    let q2 = "SELECT COALESCE(SUM(LENGTH(CAST(delta_json AS BLOB))),0) FROM snapshot_deltas WHERE run_id=?1 AND branch_id=?2";
    let sb: i64 = c.query_row(q1, params![r, b], |x| x.get(0))?;
    let db: i64 = if table_exists(c, "snapshot_deltas")? {
        c.query_row(q2, params![r, b], |x| x.get(0))?
    } else {
        0
    };
    Ok(checked_u64(sb)?.saturating_add(checked_u64(db)?))
}

pub(crate) fn reconstruct_verified_delta_on(
    c: &Connection,
    r: &str,
    bb: &str,
    bs: u64,
    dj: &str,
    dh: &str,
    sh: &str,
) -> KRes<String> {
    let cdh = hash_delta_raw_json(dj).map_err(tamper)?;
    req_t(cdh == dh, "delta_hash mismatch")?;
    let bsi = bs as i64;
    let bq =
        "SELECT state_json,state_hash FROM snapshots WHERE run_id=?1 AND branch_id=?2 AND seq=?3";
    let base: Option<(String, String)> = c
        .query_row(bq, params![r, bb, bsi], |x| Ok((x.get(0)?, x.get(1)?)))
        .optional()?;
    let (bj, bh) = base.ok_or_else(|| tamper(format!("orphaned delta ({bb}@{bs})")))?;
    let cbh = hash_state_raw_json(&bj).map_err(tamper)?;
    req_t(cbh == bh, &format!("delta base tamper ({bb}@{bs})"))?;
    let eq = "SELECT state_hash FROM journal_entries WHERE run_id=?1 AND branch_id=?2 AND seq=?3";
    let eh: Option<String> = c
        .query_row(eq, params![r, bb, bsi], |x| x.get(0))
        .optional()?;
    req_t(eh.as_deref() == Some(bh.as_str()), "delta base mismatch")?;
    let bv: Value = parse_json(&canonicalize_raw_json(&bj).map_err(tamper)?)?;
    let ops: Vec<DeltaOp> = parse_json(&canonicalize_raw_json(dj).map_err(tamper)?)?;
    let rj = canonical_json_value(&apply_state_delta(&bv, &ops)?).map_err(tamper)?;
    let rsh = hash_state_raw_json(&rj).map_err(tamper)?;
    req_t(rsh == sh, "delta state_hash mismatch")?;
    Ok(rj)
}

pub(crate) fn resolve_history_on((c, r, b): BRef<'_>, up: Option<u64>) -> KRes<Vec<JournalEntry>> {
    let rh = query_run(c, r)?.header_hash()?;
    let es = load_entries_from(c, r, &rh, &resolve_segments_on((c, r, b), up)?, 0)?;
    verify_chain(&es, Some(&rh))?;
    Ok(es)
}

fn verify_all_branches_on(c: &Connection) -> KRes<Vec<(String, String, u64, String)>> {
    let qr = "SELECT run_id FROM runs ORDER BY run_id";
    for rid in query_all(c, qr, [], |x| Ok(x.get::<_, String>(0)?))? {
        let _ = query_run(c, &rid)?.header_hash()?;
    }
    let qb = "SELECT run_id, branch_id FROM branches ORDER BY run_id, branch_id";
    let pairs = query_all(c, qb, [], |x| {
        Ok((x.get::<_, String>(0)?, x.get::<_, String>(1)?))
    })?;
    let mut tips = Vec::with_capacity(pairs.len());
    for (rid, bid) in pairs {
        let hist = resolve_history_on((c, &rid, &bid), None)?;
        let tip = hist.last().ok_or_else(|| tamper("empty branch history"))?;
        tips.push((rid, bid, tip.seq, tip.entry_hash.clone()));
    }
    Ok(tips)
}

pub(crate) fn append_step_in_tx<W: Workflow>(
    (c, r, b): BRef<'_>,
    wf: &W,
    ev: &W::Event,
    u: BudgetUsage,
    now: u64,
    applied_key: Option<&str>,
) -> KRes<RbOut<W>> {
    validate_safe_u64(now)?;
    u.validate()?;
    let run = query_run(c, r)?;
    check_workflow_match(&run, wf)?;
    let br = query_branch((c, r, b))?;
    if br.status != BranchStatus::Active {
        let (status, reason) = (
            br.status.as_str().into(),
            br.halt_reason.unwrap_or_default(),
        );
        return Err(KernelError::BranchHalted {
            branch_id: b.into(),
            status,
            reason,
        });
    }
    let (_, snap_st, tail) = load_snapshot_tail_on((c, r, b), wf, None)?;
    let (tip, cur_state) = fold_entries(wf, snap_st, &tail)?;
    if applied_key.is_none() {
        run.budget_limit
            .check_pre_dispatch(&tip.budget_spent, &BudgetUsage::ZERO)?;
    }
    let out = execute_pure_step(wf, &cur_state, ev)?;
    let seq = validate_safe_u64(tip.seq.saturating_add(1))?;
    let spent = tip.budget_spent.apply_step(&u)?;
    let ph = W::phase(&out.state);
    let (viol, term) = (
        run.budget_limit.check_post_step(&spent).err(),
        W::is_terminal(ph),
    );
    let snap = seq % run.checkpoint_interval == 0 || term || viol.is_some();
    let (ev_j, st_j) = (
        canonical_json_string(ev)?,
        canonical_json_string(&out.state)?,
    );
    let m = (seq, tip.entry_hash, ph.as_str(), ev_j);
    let d = (&out.state, st_j.as_str(), out.effects.as_slice());
    let entry = JournalEntry::create_and_persist((c, r, b), m, d, (spent, now, snap))?;
    let (ns, t) = (seq as i64, now as i64);
    let aq = "UPDATE effect_ledger SET applied_seq=?1, updated_at_ms=?2 WHERE idempotency_key=?3 AND applied_seq IS NULL";
    if let Some(key) = applied_key {
        req(
            c.execute(aq, params![ns, t, key])? == 1,
            "effect already applied",
        )?;
    }
    let (est, cseq) = if viol.is_some() || term {
        ("cancelled", Some(ns))
    } else {
        ("pending", None)
    };
    for (idx, eff) in out.effects.iter().enumerate() {
        let k = effect_idempotency_key(r, b, seq, idx as u64, eff)?;
        let ej = canonical_json_string(eff)?;
        let p = params![&k, r, b, ns, idx as i64, &ej, est, cseq, t];
        c.execute(Q_INS_EFF, p)?;
    }
    if viol.is_some() || term {
        cancel_pending_on((c, r, b), seq, now)?;
        if let Some(v) = viol {
            let rj = canonical_json_string(&v)?;
            let bq = "UPDATE branches SET status='halted_budget', halt_reason=?1 WHERE run_id=?2 AND branch_id=?3";
            c.execute(bq, params![&rj, r, b])?;
        } else {
            let bq = "UPDATE branches SET status='completed' WHERE run_id=?1 AND branch_id=?2";
            c.execute(bq, params![r, b])?;
        }
    }
    Ok(AppendOutcome {
        entry,
        state: out.state,
        effects: out.effects,
        budget_violation: viol,
    })
}

pub(crate) fn cancel_pending_on((c, r, b): BRef<'_>, at: u64, now: u64) -> KRes<()> {
    c.execute(Q_CANCEL_P, params![at as i64, now as i64, r, b])?;
    Ok(())
}

fn verify_chain(es: &[JournalEntry], gp: Option<&str>) -> KRes<()> {
    let first = es.first().ok_or_else(|| tamper("empty history"))?;
    if let Some(g) = gp {
        req_t(first.seq == 0 && first.prev_hash == g, "genesis mismatch")?;
    }
    for (i, e) in es.iter().enumerate() {
        if i > 0 {
            let ok = e.seq == es[i - 1].seq + 1 && e.prev_hash == es[i - 1].entry_hash;
            req_t(ok, &format!("chain break at seq {}", e.seq))?;
        }
        let fx_ok = hash_effects_raw_json(&e.effects_json).map_err(tamper)? == e.effects_hash;
        let ok = fx_ok && e.compute_hash()? == e.entry_hash;
        req_t(ok, &format!("integrity mismatch at seq {}", e.seq))?;
    }
    Ok(())
}

fn load_entries_from(
    c: &Connection,
    r: &str,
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
                let p = params![r, &a.branch_id, t as i64];
                c.query_row(hq, p, |x| x.get::<_, String>(0)).ok()
            });
            let ok = found.as_deref() == Some(br.fork_hash.as_str());
            req_t(ok, &format!("fork_hash mismatch on '{}'", br.branch_id))?;
        } else {
            req_t(br.fork_hash == rh, "root fork_hash mismatch")?;
        }
        if let Some(hi) = hi_opt
            && *hi >= min
        {
            let p = params![r, &br.branch_id, (*lo).max(min) as i64, *hi as i64];
            entries.extend(query_all(c, eq, p, row_entry)?);
        }
    }
    Ok(entries)
}

pub(crate) fn resolve_segments_on((c, r, b): BRef<'_>, up: Option<u64>) -> KRes<Vec<Segment>> {
    let (mut chain, mut seen, mut cur) = (Vec::new(), HashSet::new(), b.to_string());
    loop {
        let ok = chain.len() < MAX_ANCESTRY_DEPTH && seen.insert(cur.clone());
        req_t(ok, "cyclic or over-deep ancestry")?;
        let rec = query_branch((c, r, &cur))?;
        let next = rec.parent_branch_id.clone();
        chain.push(rec);
        let Some(p) = next else { break };
        cur = p;
    }
    let (mut upper, mut out) = (up, Vec::with_capacity(chain.len()));
    let q = "SELECT MAX(seq) FROM journal_entries WHERE run_id=?1 AND branch_id=?2";
    for rec in chain {
        let raw_max: Option<i64> = c.query_row(q, params![r, &rec.branch_id], |x| x.get(0))?;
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

pub(crate) fn load_raw_snapshot_tail_on((c, r, b): BRef<'_>, up: Option<u64>) -> KRes<RawTail> {
    let run_rec = query_run(c, r)?;
    let (rh, segs) = (run_rec.header_hash()?, resolve_segments_on((c, r, b), up)?);
    let mut best = latest_full_snap(c, r, &segs)?.map(|(_, s, j, h)| (s, j, h));
    if read_schema_version(c)? >= 2 && table_exists(c, "snapshot_deltas")? {
        for (br, lo, hi_opt) in segs.iter().rev() {
            let Some(hi) = hi_opt else { continue };
            let p = params![r, &br.branch_id, *lo as i64, *hi as i64];
            let got = c.query_row(Q_DELTA_ONE, p, |x| {
                let (s, bb, bs): (i64, String, i64) = (x.get(0)?, x.get(1)?, x.get(2)?);
                let (dj, dh, sh): (String, String, String) = (x.get(3)?, x.get(4)?, x.get(5)?);
                Ok(((s, bb, bs), (dj, dh, sh)))
            });
            if let Ok(((ds, bb, bs), (dj, dh, dsh))) = got {
                let d_seq = checked_u64(ds)?;
                if best.as_ref().is_none_or(|(fs, _, _)| d_seq > *fs) {
                    let bsu = checked_u64(bs)?;
                    let rj = reconstruct_verified_delta_on(c, r, &bb, bsu, &dj, &dh, &dsh)?;
                    best = Some((d_seq, rj, dsh));
                }
                break;
            }
        }
    }
    let (snap_seq, snap_j, snap_h) = match best {
        Some(t) => t,
        None => {
            let j = run_rec.initial_state_json.clone();
            let h = hash_state_raw_json(&j).map_err(tamper)?;
            (0, j, h)
        }
    };
    let tail = load_entries_from(c, r, &rh, &segs, snap_seq)?;
    verify_chain(&tail, (snap_seq == 0).then_some(rh.as_str()))?;
    let h = hash_state_raw_json(&snap_j).map_err(tamper)?;
    let ok = tail[0].seq == snap_seq && h == snap_h && h == tail[0].state_hash;
    req_t(ok, &format!("snapshot tamper at seq {snap_seq}"))?;
    Ok((snap_seq, snap_j, tail))
}

pub(crate) fn load_snapshot_tail_on<W: Workflow>(
    (c, r, b): BRef<'_>,
    wf: &W,
    up: Option<u64>,
) -> KRes<Tail<W::State>> {
    check_workflow_match(&query_run(c, r)?, wf)?;
    let (s, j, t) = load_raw_snapshot_tail_on((c, r, b), up)?;
    Ok((s, parse_json(&j)?, t))
}

fn checked_u64(v: i64) -> KRes<u64> {
    let u = u64::try_from(v).map_err(|_| tamper(format!("negative int {v}")))?;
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
    let opt = c.query_row(sql, p, |r| Ok(f(r))).optional()?;
    opt.ok_or(KernelError::NotFound(msg))?
}
fn run_sql(c: &Connection) -> KRes<&'static str> {
    Ok(if read_schema_version(c)? == 1 {
        Q_RUN_V1
    } else {
        Q_RUN_V2
    })
}
pub(crate) fn query_run(c: &Connection, id: &str) -> KRes<RunRecord> {
    let q = format!("{} WHERE run_id=?1", run_sql(c)?);
    query_one(c, &q, [id], row_run, format!("run '{id}'"))
}
pub(crate) fn query_branch((c, run, br): BRef<'_>) -> KRes<BranchRecord> {
    let q = "SELECT * FROM branches WHERE run_id=?1 AND branch_id=?2";
    query_one(c, q, params![run, br], row_branch, format!("branch '{br}'"))
}

fn row_run(r: &Row<'_>) -> KRes<RunRecord> {
    let budget_limit: BudgetLimit = parse_json(&r.get::<_, String>(3)?)?;
    budget_limit.validate().map_err(tamper)?;
    let checkpoint_interval = u64_col(r, 4)?;
    req_t(checkpoint_interval > 0, "checkpoint_interval must be >= 1")?;
    let sv = u64_col(r, 6)?;
    let sv_opt = u32::try_from(sv).ok().filter(|&v| v >= 1);
    let state_schema_version = sv_opt.ok_or_else(|| tamper(format!("bad version {sv}")))?;
    Ok(RunRecord {
        run_id: r.get(0)?,
        workflow_name: r.get(1)?,
        initial_state_json: r.get(2)?,
        budget_limit,
        checkpoint_interval,
        created_at_ms: u64_col(r, 5)?,
        state_schema_version,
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
    let ok = sj == canonical_json_string(&budget_spent).map_err(tamper)?;
    req_t(ok, "non-canonical budget_spent_json")?;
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
