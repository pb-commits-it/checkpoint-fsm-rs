use crate::canonical::{canonical_json_value, canonicalize_raw_json, hash_upcast_state_raw_json};
use crate::error::KernelError;
use crate::replay::ReplayReport;
use serde_json::Value;
use std::collections::BTreeMap;

type KRes<T> = Result<T, KernelError>;
fn inv(m: impl Into<String>) -> KernelError {
    KernelError::InvalidInput(m.into())
}
fn parse_canon(s: &str) -> KRes<Value> {
    serde_json::from_str(s).map_err(|e| KernelError::TamperDetected(e.to_string()))
}

dto! {
    pub struct MigrationReport { pub from_version: String, pub to_version: String, pub migrated: bool, pub branches_verified: usize, pub pre_digest: String, pub post_digest: String, pub migrated_at_ms: u64 }
    pub struct SchemaMigrationRecord { pub id: u64, pub from_version: String, pub to_version: String, pub pre_digest: String, pub post_digest: String, pub branches_verified: u64, pub migrated_at_ms: u64 }
    pub struct UpcastReplayReport<S> { pub report: ReplayReport<S>, pub source_state_schema_version: u32, pub target_state_schema_version: u32, pub upcast_state_hash: String, pub snapshots_checked: usize }
}

pub trait PayloadUpcaster {
    #[allow(clippy::wrong_self_convention)]
    fn from_version(&self) -> u32;
    fn to_version(&self) -> u32;
    fn upcast_state(&self, state: Value) -> KRes<Value>;
    fn upcast_event(&self, event: Value) -> KRes<Value>;
}

#[derive(Default)]
pub struct UpcasterRegistry {
    upcasters: BTreeMap<u32, Box<dyn PayloadUpcaster>>,
}

impl UpcasterRegistry {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register(&mut self, up: Box<dyn PayloadUpcaster>) -> KRes<()> {
        let (f, t) = (up.from_version(), up.to_version());
        if f < 1 {
            return Err(inv(format!("from_version must be >= 1, got {f}")));
        }
        if t != f.saturating_add(1) {
            return Err(inv(format!("upcaster must step by 1 (got {f}->{t})")));
        }
        if self.upcasters.contains_key(&f) {
            return Err(inv(format!("duplicate upcaster for v{f}")));
        }
        self.upcasters.insert(f, up);
        Ok(())
    }
    pub fn can_upcast(&self, f: u32, t: u32) -> bool {
        f >= 1 && f <= t && (f..t).all(|v| self.upcasters.contains_key(&v))
    }
    fn run(&self, val: Value, f: u32, t: u32, is_st: bool) -> KRes<(Value, String)> {
        if f < 1 || t < 1 {
            return Err(inv("schema versions must be >= 1"));
        }
        if f > t {
            return Err(inv(format!("cannot downgrade v{f} to v{t}")));
        }
        if !self.can_upcast(f, t) {
            return Err(inv(format!("incomplete upcaster chain v{f} -> v{t}")));
        }
        let mut canon = canonical_json_value(&val)?;
        let mut cur = parse_canon(&canon)?;
        for v in f..t {
            let u = self
                .upcasters
                .get(&v)
                .ok_or_else(|| inv(format!("missing v{v}")))?;
            let next = if is_st {
                u.upcast_state(cur)?
            } else {
                u.upcast_event(cur)?
            };
            canon = canonical_json_value(&next)?;
            cur = parse_canon(&canon)?;
        }
        Ok((cur, canon))
    }
    pub fn upcast_state_value(&self, st: Value, f: u32, t: u32) -> KRes<(Value, String)> {
        let (v, canon) = self.run(st, f, t, true)?;
        Ok((v, hash_upcast_state_raw_json(&canon)?))
    }
    pub fn upcast_state_raw_json(&self, raw: &str, f: u32, t: u32) -> KRes<(String, String)> {
        let (_, c) = self.run(parse_canon(&canonicalize_raw_json(raw)?)?, f, t, true)?;
        Ok((c.clone(), hash_upcast_state_raw_json(&c)?))
    }
    pub fn upcast_event_value(&self, ev: Value, f: u32, t: u32) -> KRes<Value> {
        Ok(self.run(ev, f, t, false)?.0)
    }
    pub fn upcast_event_raw_json(&self, raw: &str, f: u32, t: u32) -> KRes<String> {
        Ok(self
            .run(parse_canon(&canonicalize_raw_json(raw)?)?, f, t, false)?
            .1)
    }
}
