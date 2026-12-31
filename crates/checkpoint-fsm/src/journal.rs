use crate::budget::{BudgetLimit, BudgetSpent, BudgetUsage, BudgetViolation};
use crate::canonical::*;
use crate::compaction::{
    CompactionCrashPoint, CompactionPolicy, CompactionReport, DeltaOp, apply_state_delta,
    compute_state_delta,
};
use crate::error::KernelError;
use crate::fsm::{PhaseEnum, Workflow, execute_pure_step, validate_graph};
use crate::migration::{MigrationReport, SchemaMigrationRecord};
use crate::replay::fold_entries;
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

const SCHEMA_V2_ADDITIVE_TABLES_SQL: &str = "
CREATE TABLE IF NOT EXISTS schema_migrations (id INTEGER PRIMARY KEY AUTOINCREMENT, from_version TEXT NOT NULL, to_version TEXT NOT NULL, pre_digest TEXT NOT NULL, post_digest TEXT NOT NULL, branches_verified INTEGER NOT NULL, migrated_at_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS snapshot_deltas (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, base_branch_id TEXT NOT NULL, base_seq INTEGER NOT NULL, delta_json TEXT NOT NULL, delta_hash TEXT NOT NULL, state_hash TEXT NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id, seq) REFERENCES journal_entries(run_id, branch_id, seq), FOREIGN KEY (run_id, base_branch_id, base_seq) REFERENCES snapshots(run_id, branch_id, seq) ON DELETE RESTRICT);
CREATE INDEX IF NOT EXISTS idx_snapshot_deltas_base ON snapshot_deltas(run_id, base_branch_id, base_seq);
CREATE TABLE IF NOT EXISTS compaction_log (id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, branch_id TEXT NOT NULL, pruned_snapshots INTEGER NOT NULL, deltas_created INTEGER NOT NULL, retained_full_snapshots INTEGER NOT NULL, min_retained_seq INTEGER NOT NULL, compacted_at_ms INTEGER NOT NULL);";

const V2_ADDITIVE_TABLE_NAMES: &[&str] =
    &["schema_migrations", "snapshot_deltas", "compaction_log"];

const Q_INS_EFF: &str = "INSERT INTO effect_ledger(idempotency_key,run_id,branch_id,seq,effect_index,effect_json,status,attempts,cancelled_at_seq,updated_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,0,?8,?9)";
const Q_RUN_V1: &str = "SELECT run_id,workflow_name,initial_state_json,budget_limit_json,checkpoint_interval,created_at_ms,1 AS state_schema_version FROM runs";
const Q_RUN_V2: &str = "SELECT run_id,workflow_name,initial_state_json,budget_limit_json,checkpoint_interval,created_at_ms,state_schema_version FROM runs";

pub(crate) type BRef<'a> = (&'a Connection, &'a str, &'a str);
pub(crate) type Segment = (BranchRecord, u64, Option<u64>);
pub(crate) type Tail<S> = (u64, S, Vec<JournalEntry>);
pub(crate) type RawTail = (u64, String, Vec<JournalEntry>);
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
    pub state_schema_version: u32,
}
impl RunRecord {
    pub(crate) fn header_hash(&self) -> KRes<String> {
        hash_run_header_versioned(
            &self.run_id,
            &self.workflow_name,
            &self.budget_limit,
            self.checkpoint_interval,
            self.state_schema_version,
        )
        .map_err(tamper)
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

pub(crate) fn check_workflow_match<W: Workflow>(run: &RunRecord, wf: &W) -> KRes<()> {
    if run.workflow_name != wf.name() {
        return Err(KernelError::InvalidInput("workflow mismatch".into()));
    }
    if run.state_schema_version != W::STATE_SCHEMA_VERSION {
        return Err(KernelError::InvalidInput(format!(
            "state_schema_version mismatch: workflow expects {}, run is {}",
            W::STATE_SCHEMA_VERSION,
            run.state_schema_version
        )));
    }
    Ok(())
}

struct TxGuard<'a>(&'a Connection, bool);
impl Drop for TxGuard<'_> {
    fn drop(&mut self) {
        if !self.1 {
            let _ = self.0.execute_batch("ROLLBACK;");
        }
    }
}

fn with_immediate_tx_conn<T>(conn: &Connection, f: impl FnOnce(&Connection) -> KRes<T>) -> KRes<T> {
    conn.execute_batch("BEGIN IMMEDIATE;")?;
    let mut guard = TxGuard(conn, false);
    let v = f(conn)?;
    conn.execute_batch("COMMIT;")?;
    guard.1 = true;
    Ok(v)
}

pub(crate) fn table_exists(conn: &Connection, name: &str) -> KRes<bool> {
    let q = "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)";
    let exists: i64 = conn.query_row(q, [name], |r| r.get(0))?;
    Ok(exists != 0)
}

fn detect_schema_version(conn: &Connection) -> KRes<Option<String>> {
    if !table_exists(conn, "schema_meta")? {
        return Ok(None);
    }
    let q = "SELECT value FROM schema_meta WHERE key='schema_version'";
    Ok(conn.query_row(q, [], |r| r.get(0)).optional()?)
}

pub(crate) fn read_schema_version(conn: &Connection) -> KRes<u32> {
    match detect_schema_version(conn)?.as_deref() {
        Some("1") => Ok(1),
        Some("2") => Ok(2),
        Some(other) => Err(KernelError::InvalidInput(format!(
            "unsupported schema_version '{other}'"
        ))),
        None => Err(tamper("missing schema_version in schema_meta")),
    }
}

pub(crate) fn require_schema_v2(conn: &Connection) -> KRes<()> {
    if read_schema_version(conn)? < 2 {
        return Err(KernelError::InvalidInput(
            "database is schema v1; run migrate_to_latest() / 'checkpoint-fsm migrate' first"
                .into(),
        ));
    }
    Ok(())
}

fn expected_kernel_cols(table: &str) -> Option<&'static [&'static str]> {
    match table {
        "schema_meta" => Some(&["key:TEXT:0:1,value:TEXT:1:0"]),
        "runs" => Some(&[
            "run_id:TEXT:0:1,workflow_name:TEXT:1:0,initial_state_json:TEXT:1:0,budget_limit_json:TEXT:1:0,checkpoint_interval:INTEGER:1:0,created_at_ms:INTEGER:1:0",
            "run_id:TEXT:0:1,workflow_name:TEXT:1:0,initial_state_json:TEXT:1:0,budget_limit_json:TEXT:1:0,checkpoint_interval:INTEGER:1:0,created_at_ms:INTEGER:1:0,state_schema_version:INTEGER:1:0",
        ]),
        "branches" => Some(&[
            "run_id:TEXT:1:1,branch_id:TEXT:1:2,parent_branch_id:TEXT:0:0,fork_seq:INTEGER:1:0,fork_hash:TEXT:1:0,status:TEXT:1:0,halt_reason:TEXT:0:0,created_at_ms:INTEGER:1:0",
        ]),
        "journal_entries" => Some(&[
            "run_id:TEXT:1:1,branch_id:TEXT:1:2,seq:INTEGER:1:3,prev_hash:TEXT:1:0,entry_hash:TEXT:1:0,phase:TEXT:1:0,event_json:TEXT:1:0,state_hash:TEXT:1:0,effects_json:TEXT:1:0,effects_hash:TEXT:1:0,budget_spent_json:TEXT:1:0,recorded_at_ms:INTEGER:1:0",
        ]),
        "snapshots" => Some(&[
            "run_id:TEXT:1:1,branch_id:TEXT:1:2,seq:INTEGER:1:3,state_json:TEXT:1:0,state_hash:TEXT:1:0",
        ]),
        "effect_ledger" => Some(&[
            "idempotency_key:TEXT:0:1,run_id:TEXT:1:0,branch_id:TEXT:1:0,seq:INTEGER:1:0,effect_index:INTEGER:1:0,effect_json:TEXT:1:0,status:TEXT:1:0,attempts:INTEGER:1:0,outcome_event_json:TEXT:0:0,usage_json:TEXT:0:0,error_text:TEXT:0:0,applied_seq:INTEGER:0:0,cancelled_at_seq:INTEGER:0:0,updated_at_ms:INTEGER:1:0",
        ]),
        "schema_migrations" => Some(&[
            "id:INTEGER:0:1,from_version:TEXT:1:0,to_version:TEXT:1:0,pre_digest:TEXT:1:0,post_digest:TEXT:1:0,branches_verified:INTEGER:1:0,migrated_at_ms:INTEGER:1:0",
        ]),
        "snapshot_deltas" => Some(&[
            "run_id:TEXT:1:1,branch_id:TEXT:1:2,seq:INTEGER:1:3,base_branch_id:TEXT:1:0,base_seq:INTEGER:1:0,delta_json:TEXT:1:0,delta_hash:TEXT:1:0,state_hash:TEXT:1:0",
        ]),
        "compaction_log" => Some(&[
            "id:INTEGER:0:1,run_id:TEXT:1:0,branch_id:TEXT:1:0,pruned_snapshots:INTEGER:1:0,deltas_created:INTEGER:1:0,retained_full_snapshots:INTEGER:1:0,min_retained_seq:INTEGER:1:0,compacted_at_ms:INTEGER:1:0",
        ]),
        _ => None,
    }
}

fn read_table_sig(conn: &Connection, table: &str) -> KRes<(String, usize)> {
    let cols = query_all(conn, &format!("PRAGMA table_info(\"{table}\")"), [], |r| {
        Ok(format!(
            "{}:{}:{}:{}",
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?.to_uppercase(),
            r.get::<_, i64>(3)?,
            r.get::<_, i64>(5)?,
        ))
    })?;
    let n = cols.len();
    Ok((cols.join(","), n))
}

fn ensure_v2_additive_tables(conn: &Connection) -> KRes<()> {
    let mut missing = false;
    for &t in V2_ADDITIVE_TABLE_NAMES {
        if !table_exists(conn, t)? {
            missing = true;
            break;
        }
    }
    if missing {
        conn.execute_batch(SCHEMA_V2_ADDITIVE_TABLES_SQL)?;
    }
    Ok(())
}

fn init_fresh_or_recover_in_tx(conn: &Connection) -> KRes<()> {
    match detect_schema_version(conn)?.as_deref() {
        Some("1") => return Ok(()),
        Some("2") => {
            ensure_v2_additive_tables(conn)?;
            return Ok(());
        }
        Some(other) => {
            return Err(KernelError::InvalidInput(format!(
                "unsupported schema_version '{other}'"
            )));
        }
        None => {}
    }
    let existing: Vec<String> = query_all(
        conn,
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        [],
        |r| Ok(r.get::<_, String>(0)?),
    )?;
    let mut needs_runs_col_alter = false;
    for name in &existing {
        let Some(allowed_specs) = expected_kernel_cols(name) else {
            return Err(KernelError::InvalidInput(format!(
                "refusing to initialize non-kernel database containing table '{name}'"
            )));
        };
        let has_rows: i64 = conn.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM \"{name}\")"),
            [],
            |r| r.get(0),
        )?;
        if has_rows != 0 {
            return Err(tamper(
                "corrupt schema_meta: missing schema_version on non-empty database",
            ));
        }
        let (sig, col_count) = read_table_sig(conn, name)?;
        if !allowed_specs.iter().any(|&spec| spec == sig) {
            return Err(KernelError::InvalidInput(format!(
                "existing empty table '{name}' does not match checkpoint-fsm schema"
            )));
        }
        if name == "runs" && col_count == 6 {
            needs_runs_col_alter = true;
        }
    }
    if needs_runs_col_alter {
        conn.execute_batch(
            "ALTER TABLE runs ADD COLUMN state_schema_version INTEGER NOT NULL DEFAULT 1;",
        )?;
    }
    conn.execute_batch(SCHEMA_V2_CORE_SQL)?;
    conn.execute_batch(SCHEMA_V2_ADDITIVE_TABLES_SQL)?;
    conn.execute(
        "INSERT INTO schema_meta(key,value) VALUES('schema_version',?1)",
        [SCHEMA_VERSION],
    )?;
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
        use rusqlite::ErrorCode as EC;
        conn.execute_batch("PRAGMA busy_timeout=5000; PRAGMA trusted_schema=OFF;")?;
        let p = "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;";
        for tries in 0..101u32 {
            let res = (|| -> KRes<()> {
                conn.execute_batch(p)?;
                match detect_schema_version(&conn)?.as_deref() {
                    Some("1") => Ok(()),
                    Some("2") => {
                        let mut missing = false;
                        for &t in V2_ADDITIVE_TABLE_NAMES {
                            if !table_exists(&conn, t)? {
                                missing = true;
                                break;
                            }
                        }
                        if missing {
                            with_immediate_tx_conn(&conn, ensure_v2_additive_tables)?;
                        }
                        Ok(())
                    }
                    Some(v) => Err(KernelError::InvalidInput(format!(
                        "unsupported schema_version '{v}'"
                    ))),
                    None => with_immediate_tx_conn(&conn, init_fresh_or_recover_in_tx),
                }
            })();
            match res {
                Ok(()) => return Ok(Self { conn }),
                Err(KernelError::Sqlite(rusqlite::Error::SqliteFailure(e, _)))
                    if tries < 100 && matches!(e.code, EC::DatabaseBusy | EC::DatabaseLocked) =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }
    pub fn schema_version(&self) -> KRes<String> {
        Ok(read_schema_version(&self.conn)?.to_string())
    }
    /// Opt-in weaker durability (`PRAGMA synchronous = NORMAL`) for throughput benchmarking only.
    pub fn set_synchronous_normal(&self) -> KRes<()> {
        self.conn.execute_batch("PRAGMA synchronous=NORMAL;")?;
        Ok(())
    }
    /// Configure SQLite page cache size (`PRAGMA cache_size`).
    pub fn set_cache_size_pages(&self, pages: i64) -> KRes<()> {
        self.conn
            .execute_batch(&format!("PRAGMA cache_size={pages};"))?;
        Ok(())
    }
    /// Configure SQLite WAL autocheckpoint threshold (`PRAGMA wal_autocheckpoint`).
    pub fn set_wal_autocheckpoint(&self, pages: u32) -> KRes<()> {
        self.conn
            .execute_batch(&format!("PRAGMA wal_autocheckpoint={pages};"))?;
        Ok(())
    }
    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }
    pub(crate) fn with_immediate_tx<T>(&self, f: impl FnOnce(&Connection) -> KRes<T>) -> KRes<T> {
        with_immediate_tx_conn(&self.conn, f)
    }
    pub fn verify_integrity(&self) -> KRes<()> {
        let q = "PRAGMA integrity_check";
        let res: String = self.conn.query_row(q, [], |r| r.get(0))?;
        if res != "ok" {
            return Err(tamper(format!("integrity_check: {res}")));
        }
        Ok(())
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
        let pre_tips = verify_all_branches_on(&self.conn)?;
        let pre_digest = hash_migration_digest(&pre_tips)?;
        if read_schema_version(&self.conn)? == 2 {
            return Ok(MigrationReport {
                from_version: "2".into(),
                to_version: "2".into(),
                migrated: false,
                branches_verified: pre_tips.len(),
                pre_digest: pre_digest.clone(),
                post_digest: pre_digest,
                migrated_at_ms: now_ms,
            });
        }
        self.with_immediate_tx(|c| {
            let ver = read_schema_version(c)?;
            let tips_before = verify_all_branches_on(c)?;
            let locked_pre = hash_migration_digest(&tips_before)?;
            if ver == 2 {
                return Ok(MigrationReport {
                    from_version: "2".into(),
                    to_version: "2".into(),
                    migrated: false,
                    branches_verified: tips_before.len(),
                    pre_digest: locked_pre.clone(),
                    post_digest: locked_pre,
                    migrated_at_ms: now_ms,
                });
            }
            c.execute_batch(
                "ALTER TABLE runs ADD COLUMN state_schema_version INTEGER NOT NULL DEFAULT 1;",
            )?;
            c.execute_batch(SCHEMA_V2_ADDITIVE_TABLES_SQL)?;
            c.execute(
                "UPDATE schema_meta SET value=?1 WHERE key='schema_version'",
                [SCHEMA_VERSION],
            )?;
            let tips_after = verify_all_branches_on(c)?;
            let post_digest = hash_migration_digest(&tips_after)?;
            if post_digest != locked_pre {
                return Err(tamper("migration post_digest mismatch"));
            }
            c.execute(
                "INSERT INTO schema_migrations(from_version,to_version,pre_digest,post_digest,branches_verified,migrated_at_ms) VALUES('1','2',?1,?2,?3,?4)",
                params![&locked_pre, &post_digest, tips_after.len() as i64, now_ms as i64],
            )?;
            Ok(MigrationReport {
                from_version: "1".into(),
                to_version: "2".into(),
                migrated: true,
                branches_verified: tips_after.len(),
                pre_digest: locked_pre,
                post_digest,
                migrated_at_ms: now_ms,
            })
        })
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
        let sver = W::STATE_SCHEMA_VERSION;
        let init = wf.initial_state();
        wf.check_invariants(&init)
            .map_err(KernelError::InvariantViolation)?;
        let (init_j, lim_j) = (canonical_json_string(&init)?, canonical_json_string(&lim)?);
        let rh = hash_run_header_versioned(run, wf.name(), &lim, interval, sver)?;
        let (ci, t, ph) = (interval as i64, now as i64, W::phase(&init).as_str());
        let fx: &[W::Effect] = &[];
        let m = (0, rh, ph, "null".into());
        let d = (&init, init_j.as_str(), fx);
        self.with_immediate_tx(|c| {
            let db_ver = read_schema_version(c)?;
            if sver > 1 && db_ver < 2 {
                require_schema_v2(c)?;
            }
            if db_ver == 1 {
                let r1 = "INSERT INTO runs(run_id,workflow_name,initial_state_json,budget_limit_json,checkpoint_interval,created_at_ms) VALUES(?1,?2,?3,?4,?5,?6)";
                c.execute(r1, params![run, wf.name(), &init_j, &lim_j, ci, t])?;
            } else {
                let r1 = "INSERT INTO runs(run_id,workflow_name,initial_state_json,budget_limit_json,checkpoint_interval,created_at_ms,state_schema_version) VALUES(?1,?2,?3,?4,?5,?6,?7)";
                c.execute(r1, params![run, wf.name(), &init_j, &lim_j, ci, t, i64::from(sver)])?;
            }
            let r2 = "INSERT INTO branches VALUES(?1,'main',NULL,0,?2,'active',NULL,?3)";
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
        let base = if read_schema_version(&self.conn)? == 1 {
            Q_RUN_V1
        } else {
            Q_RUN_V2
        };
        let q = format!("{base} ORDER BY created_at_ms, run_id");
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
    pub fn resolve_history(
        &self,
        run: &str,
        br: &str,
        up_to: Option<u64>,
    ) -> KRes<Vec<JournalEntry>> {
        resolve_history_on((&self.conn, run, br), up_to)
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
            let fe = hist
                .last()
                .filter(|e| e.seq == at)
                .ok_or_else(|| KernelError::NotFound(format!("seq {at}")))?;
            verify_chain(&hist, (at == 0).then_some(rh.as_str()))?;
            let (aseq, t) = (at as i64, now as i64);
            let bq = "INSERT INTO branches VALUES(?1,?2,?3,?4,?5,'active',NULL,?6)";
            c.execute(bq, params![run, new_br, from, aseq, &fe.entry_hash, t])?;
            if mode == ForkMode::RequeueUnapplied {
                let rq = "SELECT seq,effect_index,effect_json FROM effect_ledger WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4 AND (applied_seq IS NULL OR applied_seq>?5) AND (cancelled_at_seq IS NULL OR cancelled_at_seq>?5) ORDER BY seq,effect_index";
                for (br, lo, hi_opt) in &segs {
                    let Some(hi) = hi_opt else { continue };
                    let p = params![run, &br.branch_id, *lo as i64, *hi as i64, aseq];
                    let rows = query_all(c, rq, p, |r| {
                        Ok((u64_col(r, 0)?, u64_col(r, 1)?, r.get::<_, String>(2)?))
                    })?;
                    for (ss, idx, ej) in rows {
                        let k =
                            effect_idempotency_key_value(run, new_br, ss, idx, &parse_json(&ej)?)?;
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

    #[allow(clippy::too_many_arguments)]
    pub fn append_step_with_delta<W: Workflow>(
        &self,
        wf: &W,
        run: &str,
        br: &str,
        ev: &W::Event,
        u: BudgetUsage,
        now: u64,
        delta_interval: u64,
    ) -> KRes<AppendOutcome<W::State, W::Effect>> {
        if delta_interval == 0 {
            return Err(KernelError::InvalidInput("delta_interval >= 1".into()));
        }
        validate_safe_u64(delta_interval)?;
        self.with_immediate_tx(|c| {
            require_schema_v2(c)?;
            let rr = query_run(c, run)?;
            let out = append_step_in_tx((c, run, br), wf, ev, u, now, None)?;
            let seq = out.entry.seq;
            let full = seq % rr.checkpoint_interval == 0
                || W::is_terminal(W::phase(&out.state))
                || out.budget_violation.is_some();
            if !full && seq % delta_interval == 0 {
                let segs = resolve_segments_on((c, run, br), Some(seq.saturating_sub(1)))?;
                if let Some((b_br, b_seq, bj, bh)) = latest_full_snap(c, run, &segs)? {
                    if hash_state_raw_json(&bj).map_err(tamper)? != bh {
                        return Err(tamper(format!("base snapshot tamper at seq {b_seq}")));
                    }
                    let tj = canonical_json_string(&out.state)?;
                    write_delta_row(
                        c,
                        (run, br, seq),
                        (&b_br, b_seq, &bj),
                        (&tj, &out.entry.state_hash),
                        false,
                    )?;
                }
            }
            Ok(out)
        })
    }

    pub fn compact_snapshots(
        &self,
        run: &str,
        br: &str,
        policy: CompactionPolicy,
        now_ms: u64,
    ) -> KRes<CompactionReport> {
        let mut noop = |_: CompactionCrashPoint| Ok(());
        self.compact_snapshots_with_hook(run, br, policy, now_ms, &mut noop)
    }

    pub fn compact_snapshots_with_hook(
        &self,
        run: &str,
        br: &str,
        policy: CompactionPolicy,
        now_ms: u64,
        hook: &mut dyn FnMut(CompactionCrashPoint) -> KRes<()>,
    ) -> KRes<CompactionReport> {
        if policy.max_full_snapshots < 2 {
            return Err(KernelError::InvalidInput("max_full_snapshots >= 2".into()));
        }
        validate_safe_u64(now_ms)?;
        let report = self.with_immediate_tx(|c| {
            require_schema_v2(c)?;
            let _ = query_run(c, run)?;
            let br_rec = query_branch((c, run, br))?;
            let q = "SELECT seq,state_json,state_hash FROM snapshots WHERE run_id=?1 AND branch_id=?2 ORDER BY seq ASC";
            let snaps: Vec<(u64, String, String)> = query_all(c, q, params![run, br], |r| Ok((u64_col(r, 0)?, r.get(1)?, r.get(2)?)))?;
            let bytes_before = snapshot_storage_bytes(c, run, br)?;
            let smap: BTreeMap<u64, (&str, &str)> = snaps.iter().map(|(s, j, h)| (*s, (j.as_str(), h.as_str()))).collect();
            for (&s, &(sj, sh)) in &smap {
                if hash_state_raw_json(sj).map_err(tamper)? != sh {
                    return Err(tamper(format!("snapshot tamper at seq {s}")));
                }
            }
            let mut ret = compute_pinned_seqs(c, run, &br_rec, &snaps, &smap, policy.preserve_fork_anchors)?;
            if ret.len() < policy.max_full_snapshots {
                let cands: Vec<u64> = snaps.iter().map(|(s, _, _)| *s).filter(|s| !ret.contains(s)).collect();
                let slots = policy.max_full_snapshots - ret.len();
                if cands.len() <= slots {
                    ret.extend(cands);
                } else {
                    for k in 0..slots {
                        ret.insert(cands[(k + 1) * cands.len() / (slots + 1)]);
                    }
                }
            }
            let prune: Vec<(u64, &str, &str)> = snaps.iter().filter(|(s, _, _)| !ret.contains(s)).map(|(s, j, h)| (*s, j.as_str(), h.as_str())).collect();
            let mut deltas_created = 0usize;
            let dep_q = "SELECT seq,delta_json,delta_hash,state_hash FROM snapshot_deltas WHERE run_id=?1 AND branch_id=?2 AND base_branch_id=?2 AND base_seq=?3 ORDER BY seq";
            for &(pseq, _, _) in &prune {
                for (ds, dj, dh, dsh) in query_all(c, dep_q, params![run, br, pseq as i64], |r| Ok((u64_col(r, 0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?)))? {
                    let recon = reconstruct_verified_delta_on(c, run, br, pseq, &dj, &dh, &dsh)?;
                    let nb = *ret.range(..ds).next_back().ok_or_else(|| tamper("missing rebase base"))?;
                    write_delta_row(c, (run, br, ds), (br, nb, smap[&nb].0), (&recon, &dsh), true)?;
                }
            }
            if policy.convert_pruned_to_delta {
                for &(pseq, tj, th) in &prune {
                    let bseq = *ret.range(..pseq).next_back().ok_or_else(|| tamper("missing base"))?;
                    write_delta_row(c, (run, br, pseq), (br, bseq, smap[&bseq].0), (tj, th), true)?;
                    deltas_created += 1;
                }
            }
            hook(CompactionCrashPoint::AfterDeltaInsertBeforeDelete)?;
            for &(pseq, _, _) in &prune {
                c.execute("DELETE FROM snapshots WHERE run_id=?1 AND branch_id=?2 AND seq=?3", params![run, br, pseq as i64])?;
            }
            let min_ret = ret.iter().next().copied().unwrap_or(0);
            let bytes_after = snapshot_storage_bytes(c, run, br)?;
            let lq = "INSERT INTO compaction_log(run_id,branch_id,pruned_snapshots,deltas_created,retained_full_snapshots,min_retained_seq,compacted_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7)";
            c.execute(lq, params![run, br, prune.len() as i64, deltas_created as i64, ret.len() as i64, min_ret as i64, now_ms as i64])?;
            hook(CompactionCrashPoint::AfterDeleteBeforeCommit)?;
            Ok(CompactionReport {
                run_id: run.into(), branch_id: br.into(), pruned_snapshots: prune.len(), deltas_created,
                retained_full_snapshots: ret.len(), min_retained_seq: min_ret, bytes_before, bytes_after, compacted_at_ms: now_ms,
            })
        })?;
        hook(CompactionCrashPoint::PostCommit)?;
        Ok(report)
    }
}

fn compute_pinned_seqs(
    c: &Connection,
    run: &str,
    br: &BranchRecord,
    snaps: &[(u64, String, String)],
    smap: &BTreeMap<u64, (&str, &str)>,
    preserve: bool,
) -> KRes<BTreeSet<u64>> {
    let mut pinned = BTreeSet::new();
    if let Some(&(first, _, _)) = snaps.first() {
        pinned.insert(if br.parent_branch_id.is_none() && smap.contains_key(&0) {
            0
        } else {
            first
        });
    }
    if let Some(&(last, _, _)) = snaps.last() {
        pinned.insert(last);
    }
    if preserve {
        let brs = query_all(
            c,
            "SELECT branch_id FROM branches WHERE run_id=?1 ORDER BY branch_id",
            [run],
            |r| Ok(r.get::<_, String>(0)?),
        )?;
        for other in brs.into_iter().filter(|o| o != &br.branch_id) {
            let segs = resolve_segments_on((c, run, &other), None)?;
            if let Some(pos) = segs
                .iter()
                .position(|(b, _, _)| b.branch_id == br.branch_id)
                && pos + 1 < segs.len()
                && let Some((&anc, _)) = smap
                    .range(..=segs[pos].2.unwrap_or(segs[pos + 1].0.fork_seq))
                    .next_back()
            {
                pinned.insert(anc);
            }
        }
    }
    let q = "SELECT DISTINCT base_seq FROM snapshot_deltas WHERE run_id=?1 AND base_branch_id=?2 AND branch_id!=?2";
    pinned.extend(
        query_all(c, q, params![run, &br.branch_id], |r| u64_col(r, 0))?
            .into_iter()
            .filter(|s| smap.contains_key(s)),
    );
    Ok(pinned)
}

fn write_delta_row(
    c: &Connection,
    (run, br, seq): (&str, &str, u64),
    (b_br, b_seq, bj): (&str, u64, &str),
    (tj, th): (&str, &str),
    replace: bool,
) -> KRes<()> {
    let bv: Value = parse_json(&canonicalize_raw_json(bj).map_err(tamper)?)?;
    let tv: Value = parse_json(&canonicalize_raw_json(tj).map_err(tamper)?)?;
    let ops = compute_state_delta(&bv, &tv)?;
    if hash_state(&apply_state_delta(&bv, &ops)?)? != th {
        return Err(tamper(format!("delta round-trip failed at seq {seq}")));
    }
    let dj = canonical_json_string(&ops)?;
    let dh = hash_delta_raw_json(&dj)?;
    let verb = if replace {
        "INSERT OR REPLACE"
    } else {
        "INSERT"
    };
    let q = format!(
        "{verb} INTO snapshot_deltas(run_id,branch_id,seq,base_branch_id,base_seq,delta_json,delta_hash,state_hash) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)"
    );
    c.execute(
        &q,
        params![run, br, seq as i64, b_br, b_seq as i64, &dj, &dh, th],
    )?;
    Ok(())
}

fn latest_full_snap(
    c: &Connection,
    run: &str,
    segs: &[Segment],
) -> KRes<Option<(String, u64, String, String)>> {
    let sq = "SELECT seq,state_json,state_hash FROM snapshots WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4 ORDER BY seq DESC LIMIT 1";
    for (b, lo, hi_opt) in segs.iter().rev() {
        let Some(hi) = hi_opt else { continue };
        let row: Option<(i64, String, String)> = c
            .query_row(
                sq,
                params![run, &b.branch_id, *lo as i64, *hi as i64],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .ok();
        if let Some((s, j, h)) = row {
            return Ok(Some((b.branch_id.clone(), checked_u64(s)?, j, h)));
        }
    }
    Ok(None)
}

fn snapshot_storage_bytes(c: &Connection, run: &str, br: &str) -> KRes<u64> {
    let q1 = "SELECT COALESCE(SUM(LENGTH(CAST(state_json AS BLOB))),0) FROM snapshots WHERE run_id=?1 AND branch_id=?2";
    let q2 = "SELECT COALESCE(SUM(LENGTH(CAST(delta_json AS BLOB))),0) FROM snapshot_deltas WHERE run_id=?1 AND branch_id=?2";
    let sb: i64 = c.query_row(q1, params![run, br], |r| r.get(0))?;
    let db: i64 = if table_exists(c, "snapshot_deltas")? {
        c.query_row(q2, params![run, br], |r| r.get(0))?
    } else {
        0
    };
    Ok(checked_u64(sb)?.saturating_add(checked_u64(db)?))
}

pub(crate) fn reconstruct_verified_delta_on(
    c: &Connection,
    run: &str,
    base_br: &str,
    base_seq: u64,
    delta_json: &str,
    delta_hash: &str,
    expected_sh: &str,
) -> KRes<String> {
    if hash_delta_raw_json(delta_json).map_err(tamper)? != delta_hash {
        return Err(tamper("snapshot delta_hash mismatch"));
    }
    let bq =
        "SELECT state_json,state_hash FROM snapshots WHERE run_id=?1 AND branch_id=?2 AND seq=?3";
    let (bj, bh): (String, String) = c
        .query_row(bq, params![run, base_br, base_seq as i64], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?
        .ok_or_else(|| {
            tamper(format!(
                "orphaned delta: missing base ({base_br}@{base_seq})"
            ))
        })?;
    if hash_state_raw_json(&bj).map_err(tamper)? != bh {
        return Err(tamper(format!("delta base tamper ({base_br}@{base_seq})")));
    }
    let eq = "SELECT state_hash FROM journal_entries WHERE run_id=?1 AND branch_id=?2 AND seq=?3";
    let eh: Option<String> = c
        .query_row(eq, params![run, base_br, base_seq as i64], |r| r.get(0))
        .optional()?;
    if eh.as_deref() != Some(bh.as_str()) {
        return Err(tamper(format!(
            "delta base journal mismatch ({base_br}@{base_seq})"
        )));
    }
    let bv: Value = parse_json(&canonicalize_raw_json(&bj).map_err(tamper)?)?;
    let ops: Vec<DeltaOp> = parse_json(&canonicalize_raw_json(delta_json).map_err(tamper)?)?;
    let rj = canonical_json_value(&apply_state_delta(&bv, &ops)?).map_err(tamper)?;
    if hash_state_raw_json(&rj).map_err(tamper)? != expected_sh {
        return Err(tamper("reconstructed delta state_hash mismatch"));
    }
    Ok(rj)
}

pub(crate) fn resolve_history_on(
    (c, run, br): BRef<'_>,
    up_to: Option<u64>,
) -> KRes<Vec<JournalEntry>> {
    let rh = query_run(c, run)?.header_hash()?;
    let segs = resolve_segments_on((c, run, br), up_to)?;
    let es = load_entries_from(c, run, &rh, &segs, 0)?;
    verify_chain(&es, Some(&rh))?;
    Ok(es)
}

fn verify_all_branches_on(c: &Connection) -> KRes<Vec<(String, String, u64, String)>> {
    let run_ids: Vec<String> = query_all(c, "SELECT run_id FROM runs ORDER BY run_id", [], |r| {
        Ok(r.get::<_, String>(0)?)
    })?;
    for rid in &run_ids {
        let _ = query_run(c, rid)?.header_hash()?;
    }
    let pairs: Vec<(String, String)> = query_all(
        c,
        "SELECT run_id, branch_id FROM branches ORDER BY run_id, branch_id",
        [],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
    )?;
    let mut tips = Vec::with_capacity(pairs.len());
    for (rid, bid) in pairs {
        let hist = resolve_history_on((c, &rid, &bid), None)?;
        let tip = hist.last().ok_or_else(|| tamper("empty branch history"))?;
        tips.push((rid, bid, tip.seq, tip.entry_hash.clone()));
    }
    Ok(tips)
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
    check_workflow_match(&run, wf)?;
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

pub(crate) fn load_raw_snapshot_tail_on(
    (c, run, br): BRef<'_>,
    up_to: Option<u64>,
) -> KRes<RawTail> {
    let dq = "SELECT seq,base_branch_id,base_seq,delta_json,delta_hash,state_hash FROM snapshot_deltas WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4 ORDER BY seq DESC LIMIT 1";
    let run_rec = query_run(c, run)?;
    let rh = run_rec.header_hash()?;
    let segs = resolve_segments_on((c, run, br), up_to)?;
    let mut best = latest_full_snap(c, run, &segs)?.map(|(_, s, j, h)| (s, j, h));
    if read_schema_version(c)? >= 2 && table_exists(c, "snapshot_deltas")? {
        for (b, lo, hi_opt) in segs.iter().rev() {
            let Some(hi) = hi_opt else { continue };
            let row: Option<(i64, String, i64, String, String, String)> = c
                .query_row(
                    dq,
                    params![run, &b.branch_id, *lo as i64, *hi as i64],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                        ))
                    },
                )
                .ok();
            if let Some((ds, b_br, bs, dj, dh, dsh)) = row {
                let d_seq = checked_u64(ds)?;
                if best.as_ref().is_none_or(|(fs, _, _)| d_seq > *fs) {
                    let rj = reconstruct_verified_delta_on(
                        c,
                        run,
                        &b_br,
                        checked_u64(bs)?,
                        &dj,
                        &dh,
                        &dsh,
                    )?;
                    best = Some((d_seq, rj, dsh));
                }
                break;
            }
        }
    }
    let (snap_seq, snap_j, snap_h) = match best {
        Some(triple) => triple,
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
    Ok((snap_seq, snap_j, tail))
}

pub(crate) fn load_snapshot_tail_on<W: Workflow>(
    (c, run, br): BRef<'_>,
    wf: &W,
    up_to: Option<u64>,
) -> KRes<Tail<W::State>> {
    let run_rec = query_run(c, run)?;
    check_workflow_match(&run_rec, wf)?;
    let (snap_seq, snap_j, tail) = load_raw_snapshot_tail_on((c, run, br), up_to)?;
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
    let base = if read_schema_version(c)? == 1 {
        Q_RUN_V1
    } else {
        Q_RUN_V2
    };
    let q = format!("{base} WHERE run_id=?1");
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
    if checkpoint_interval == 0 {
        return Err(tamper("checkpoint_interval must be >= 1"));
    }
    let sv_u64 = u64_col(r, 6)?;
    let state_schema_version = u32::try_from(sv_u64)
        .ok()
        .filter(|&v| v >= 1)
        .ok_or_else(|| tamper(format!("invalid state_schema_version {sv_u64}")))?;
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
