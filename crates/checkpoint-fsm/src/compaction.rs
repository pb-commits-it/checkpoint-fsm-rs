use crate::canonical::{MAX_JSON_DEPTH, MAX_PAYLOAD_BYTES, canonical_json_value, cmp_utf16};
use crate::error::{CanonicalError as CE, KernelError as KE};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cmp::Ordering;

type KRes<T> = Result<T, KE>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeltaSegment {
    #[serde(rename = "k")]
    Key(String),
    #[serde(rename = "i")]
    Index(usize),
}
impl DeltaSegment {
    fn cmp_seg(&self, o: &Self) -> Ordering {
        match (self, o) {
            (Self::Key(a), Self::Key(b)) => cmp_utf16(a, b),
            (Self::Key(_), Self::Index(_)) => Ordering::Less,
            (Self::Index(_), Self::Key(_)) => Ordering::Greater,
            (Self::Index(a), Self::Index(b)) => a.cmp(b),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DeltaOp {
    TruncateArray {
        path: Vec<DeltaSegment>,
        len: usize,
    },
    Remove {
        path: Vec<DeltaSegment>,
    },
    Set {
        path: Vec<DeltaSegment>,
        value: Value,
    },
}
impl DeltaOp {
    fn rank(&self) -> u8 {
        match self {
            Self::TruncateArray { .. } => 0,
            Self::Remove { .. } => 1,
            Self::Set { .. } => 2,
        }
    }
    fn path(&self) -> &[DeltaSegment] {
        match self {
            Self::TruncateArray { path, .. } | Self::Remove { path } | Self::Set { path, .. } => {
                path
            }
        }
    }
    fn cmp_op(&self, o: &Self) -> Ordering {
        self.rank().cmp(&o.rank()).then_with(|| {
            for (a, b) in self.path().iter().zip(o.path()) {
                let ord = a.cmp_seg(b);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            self.path().len().cmp(&o.path().len())
        })
    }
}
dto! {
    #[derive(Copy)]
    pub struct CompactionPolicy { pub max_full_snapshots: usize, pub preserve_fork_anchors: bool, pub convert_pruned_to_delta: bool }
    pub struct CompactionReport { pub run_id: String, pub branch_id: String, pub pruned_snapshots: usize, pub deltas_created: usize, pub retained_full_snapshots: usize, pub min_retained_seq: u64, pub bytes_before: u64, pub bytes_after: u64, pub compacted_at_ms: u64 }
}
impl Default for CompactionPolicy {
    fn default() -> Self {
        Self {
            max_full_snapshots: 4,
            preserve_fork_anchors: true,
            convert_pruned_to_delta: true,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionCrashPoint {
    AfterDeltaInsertBeforeDelete,
    AfterDeleteBeforeCommit,
    PostCommit,
}

fn tamper(msg: impl Into<String>) -> KE {
    KE::TamperDetected(msg.into())
}
fn check_depth(val: &Value, d: usize) -> Result<(), CE> {
    if d > MAX_JSON_DEPTH {
        return Err(CE::MaxDepthExceeded(d));
    }
    match val {
        Value::Array(a) => a.iter().try_for_each(|x| check_depth(x, d + 1)),
        Value::Object(m) => m.values().try_for_each(|x| check_depth(x, d + 1)),
        _ => Ok(()),
    }
}

pub fn compute_state_delta(base: &Value, target: &Value) -> KRes<Vec<DeltaOp>> {
    check_depth(base, 0)?;
    check_depth(target, 0)?;
    let _ = (canonical_json_value(base)?, canonical_json_value(target)?);
    let (mut ops, mut path) = (Vec::new(), Vec::new());
    diff_vals(base, target, &mut path, 0, &mut ops)?;
    ops.sort_by(DeltaOp::cmp_op);
    Ok(ops)
}

fn diff_vals(
    b: &Value,
    t: &Value,
    p: &mut Vec<DeltaSegment>,
    d: usize,
    ops: &mut Vec<DeltaOp>,
) -> KRes<()> {
    if d > MAX_JSON_DEPTH {
        return Err(CE::MaxDepthExceeded(d).into());
    }
    if b == t {
        return Ok(());
    }
    match (b, t) {
        (Value::Object(bm), Value::Object(tm)) => {
            for k in bm.keys().filter(|k| !tm.contains_key(*k)) {
                p.push(DeltaSegment::Key(k.clone()));
                ops.push(DeltaOp::Remove { path: p.clone() });
                p.pop();
            }
            for (k, tv) in tm {
                p.push(DeltaSegment::Key(k.clone()));
                match bm.get(k) {
                    Some(bv) => diff_vals(bv, tv, p, d + 1, ops)?,
                    None => ops.push(set_op(p, tv)),
                }
                p.pop();
            }
        }
        (Value::Array(ba), Value::Array(ta)) => {
            if ta.len() < ba.len() {
                let (path, len) = (p.clone(), ta.len());
                ops.push(DeltaOp::TruncateArray { path, len });
            }
            let c = ba.len().min(ta.len());
            for i in 0..c {
                p.push(DeltaSegment::Index(i));
                diff_vals(&ba[i], &ta[i], p, d + 1, ops)?;
                p.pop();
            }
            for (i, item) in ta.iter().enumerate().skip(c) {
                p.push(DeltaSegment::Index(i));
                ops.push(set_op(p, item));
                p.pop();
            }
        }
        _ => ops.push(set_op(p, t)),
    }
    Ok(())
}
fn set_op(p: &[DeltaSegment], v: &Value) -> DeltaOp {
    DeltaOp::Set {
        path: p.to_vec(),
        value: v.clone(),
    }
}

fn nav_mut<'a>(root: &'a mut Value, path: &[DeltaSegment]) -> KRes<&'a mut Value> {
    if path.len() > MAX_JSON_DEPTH {
        return Err(tamper("delta path depth exceeded"));
    }
    let mut cur = root;
    for seg in path {
        cur = match (seg, cur) {
            (DeltaSegment::Key(k), Value::Object(m)) => m
                .get_mut(k)
                .ok_or_else(|| tamper(format!("missing '{k}'")))?,
            (DeltaSegment::Index(i), Value::Array(a)) => {
                a.get_mut(*i).ok_or_else(|| tamper(format!("oob {i}")))?
            }
            _ => return Err(tamper("delta segment/type mismatch")),
        };
    }
    Ok(cur)
}

pub fn apply_state_delta(base: &Value, ops: &[DeltaOp]) -> KRes<Value> {
    check_depth(base, 0).map_err(|e| tamper(e.to_string()))?;
    let mut root = base.clone();
    for op in ops {
        if op.path().len() > MAX_JSON_DEPTH {
            return Err(tamper("delta path depth exceeded"));
        }
        match op {
            DeltaOp::TruncateArray { path, len } => {
                let Value::Array(a) = nav_mut(&mut root, path)? else {
                    return Err(tamper("truncate target not array"));
                };
                if *len > a.len() {
                    return Err(tamper("truncate len > array len"));
                }
                a.truncate(*len);
            }
            DeltaOp::Remove { path } => {
                let Some((DeltaSegment::Key(k), par)) = path.split_last() else {
                    return Err(tamper("remove needs object key"));
                };
                let Value::Object(m) = nav_mut(&mut root, par)? else {
                    return Err(tamper("remove parent not object"));
                };
                if m.remove(k).is_none() {
                    return Err(tamper(format!("remove key '{k}' missing")));
                }
            }
            DeltaOp::Set { path, value } => {
                check_depth(value, path.len()).map_err(|e| tamper(e.to_string()))?;
                let Some((last, par)) = path.split_last() else {
                    root = value.clone();
                    continue;
                };
                match (last, nav_mut(&mut root, par)?) {
                    (DeltaSegment::Key(k), Value::Object(m)) => {
                        m.insert(k.clone(), value.clone());
                    }
                    (DeltaSegment::Index(i), Value::Array(a)) if *i < a.len() => {
                        a[*i] = value.clone();
                    }
                    (DeltaSegment::Index(i), Value::Array(a)) if *i == a.len() => {
                        a.push(value.clone());
                    }
                    _ => return Err(tamper("set segment/type or bounds error")),
                }
            }
        }
    }
    let canon = canonical_json_value(&root).map_err(|e| tamper(e.to_string()))?;
    if canon.len() > MAX_PAYLOAD_BYTES {
        return Err(tamper("delta output exceeded payload cap"));
    }
    Ok(root)
}
