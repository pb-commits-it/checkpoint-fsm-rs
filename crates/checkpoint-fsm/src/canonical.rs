use crate::budget::{BudgetLimit, BudgetSpent};
use crate::error::CanonicalError;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub const MAX_SAFE_INT: u64 = 9_007_199_254_740_991;
pub const MAX_JSON_DEPTH: usize = 64;
pub const MAX_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;
pub const GENESIS_PREV_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

const DOM_STATE: &str = "checkpoint-fsm:v1:state";
const DOM_EFFECTS: &str = "checkpoint-fsm:v1:effects";
const DOM_RUN_V1: &str = "checkpoint-fsm:v1:run";
const DOM_RUN_V2: &str = "checkpoint-fsm:v2:run";
const DOM_MIGRATION_V2: &str = "checkpoint-fsm:v2:migration";
const DOM_UPCAST_V2: &str = "checkpoint-fsm:v2:upcast";
const DOM_DELTA_V2: &str = "checkpoint-fsm:v2:delta";

type CRes<T> = Result<T, CanonicalError>;

pub(crate) fn cmp_utf16(a: &str, b: &str) -> std::cmp::Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

pub fn validate_safe_u64(v: u64) -> CRes<u64> {
    if v > MAX_SAFE_INT {
        return Err(CanonicalError::IntegerOutOfRange(v.to_string()));
    }
    Ok(v)
}
fn se(e: impl std::fmt::Display) -> CanonicalError {
    CanonicalError::Serde(e.to_string())
}
fn check_int_tokens(raw: &str) -> CRes<()> {
    let (b, mut i) = (raw.as_bytes(), 0);
    while i < b.len() {
        match b[i] {
            b'"' => {
                i += 1;
                while i < b.len() && b[i] != b'"' {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
                i += 1;
            }
            b'-' | b'0'..=b'9' => {
                let s = i;
                while i < b.len() && matches!(b[i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    i += 1;
                }
                if raw[s..i].contains(['.', 'e', 'E']) {
                    return Err(CanonicalError::UnsupportedFloat(raw[s..i].into()));
                }
            }
            _ => i += 1,
        }
    }
    Ok(())
}
pub fn canonical_json_string<T: Serialize + ?Sized>(v: &T) -> CRes<String> {
    canonical_json_value(&serde_json::to_value(v).map_err(se)?)
}
pub fn canonicalize_raw_json(raw: &str) -> CRes<String> {
    if raw.len() > MAX_PAYLOAD_BYTES {
        return Err(CanonicalError::PayloadTooLarge(raw.len()));
    }
    check_int_tokens(raw)?;
    canonical_json_value(&serde_json::from_str(raw).map_err(se)?)
}
pub fn canonical_json_value(value: &Value) -> CRes<String> {
    let mut out = String::new();
    write_canonical(value, 0, &mut out)?;
    Ok(out)
}

fn write_canonical(val: &Value, depth: usize, out: &mut String) -> CRes<()> {
    if depth > MAX_JSON_DEPTH {
        return Err(CanonicalError::MaxDepthExceeded(depth));
    }
    match val {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                out.push_str(&validate_safe_u64(u)?.to_string());
            } else if let Some(i) = n.as_i64() {
                validate_safe_u64(i.unsigned_abs())?;
                out.push_str(&i.to_string());
            } else if let Some(f) = n.as_f64()
                && f.is_finite()
                && f.fract() == 0.0
                && f.abs() <= MAX_SAFE_INT as f64
            {
                let v = if f == 0.0 { 0 } else { f as i64 };
                out.push_str(&v.to_string());
            } else {
                return Err(CanonicalError::UnsupportedFloat(n.to_string()));
            }
        }
        Value::String(s) => write_escaped(s, out),
        Value::Array(arr) => {
            out.push('[');
            for (i, item) in arr.iter().enumerate() {
                out.push_str(if i > 0 { "," } else { "" });
                write_canonical(item, depth + 1, out)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_by(|(a, _), (b, _)| cmp_utf16(a, b));
            out.push('{');
            for (i, (k, v)) in entries.iter().enumerate() {
                out.push_str(if i > 0 { "," } else { "" });
                write_escaped(k, out);
                out.push(':');
                write_canonical(v, depth + 1, out)?;
            }
            out.push('}');
        }
    }
    if out.len() > MAX_PAYLOAD_BYTES {
        return Err(CanonicalError::PayloadTooLarge(out.len()));
    }
    Ok(())
}

fn write_escaped(s: &str, out: &mut String) {
    use std::fmt::Write as _;
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

pub fn sha256_domain_hex(domain: &str, payload: &str) -> String {
    let mut h = Sha256::new();
    h.update(domain.as_bytes());
    h.update([0u8]);
    h.update(payload.as_bytes());
    let mut out = String::with_capacity(64);
    for b in h.finalize() {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

pub fn hash_state<T: Serialize + ?Sized>(s: &T) -> CRes<String> {
    Ok(sha256_domain_hex(DOM_STATE, &canonical_json_string(s)?))
}
pub fn hash_state_raw_json(raw: &str) -> CRes<String> {
    Ok(sha256_domain_hex(DOM_STATE, &canonicalize_raw_json(raw)?))
}
pub fn hash_effects<T: Serialize>(e: &[T]) -> CRes<String> {
    Ok(sha256_domain_hex(DOM_EFFECTS, &canonical_json_string(e)?))
}
pub fn hash_effects_raw_json(raw: &str) -> CRes<String> {
    Ok(sha256_domain_hex(DOM_EFFECTS, &canonicalize_raw_json(raw)?))
}

#[derive(Debug, Clone, Copy)]
pub struct EntryHashInput<'a> {
    pub run_id: &'a str,
    pub branch_id: &'a str,
    pub seq: u64,
    pub prev_hash: &'a str,
    pub phase: &'a str,
    pub event_json: &'a str,
    pub state_hash: &'a str,
    pub effects_hash: &'a str,
    pub budget_spent: &'a BudgetSpent,
}

pub fn hash_run_header(run_id: &str, wf: &str, limit: &BudgetLimit, interval: u64) -> CRes<String> {
    hash_run_header_versioned(run_id, wf, limit, interval, 1)
}

pub fn hash_run_header_versioned(
    run_id: &str,
    wf: &str,
    limit: &BudgetLimit,
    interval: u64,
    state_schema_version: u32,
) -> CRes<String> {
    if interval == 0 {
        return Err(CanonicalError::IntegerOutOfRange("0".into()));
    }
    if state_schema_version == 0 {
        return Err(CanonicalError::IntegerOutOfRange("0".into()));
    }
    validate_safe_u64(interval)?;
    limit.validate()?;
    if state_schema_version == 1 {
        let v = json!({"run_id":run_id,"workflow_name":wf,"budget_limit":limit,"checkpoint_interval":interval});
        Ok(sha256_domain_hex(DOM_RUN_V1, &canonical_json_value(&v)?))
    } else {
        let v = json!({"run_id":run_id,"workflow_name":wf,"budget_limit":limit,"checkpoint_interval":interval,"state_schema_version":state_schema_version});
        Ok(sha256_domain_hex(DOM_RUN_V2, &canonical_json_value(&v)?))
    }
}

pub fn hash_migration_digest(tips: &[(String, String, u64, String)]) -> CRes<String> {
    let mut rows: Vec<(&str, &str, u64, &str)> = Vec::with_capacity(tips.len());
    for (run_id, branch_id, tip_seq, tip_hash) in tips {
        validate_safe_u64(*tip_seq)?;
        rows.push((
            run_id.as_str(),
            branch_id.as_str(),
            *tip_seq,
            tip_hash.as_str(),
        ));
    }
    rows.sort_by(|a, b| {
        cmp_utf16(a.0, b.0)
            .then_with(|| cmp_utf16(a.1, b.1))
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| cmp_utf16(a.3, b.3))
    });
    let payload: Vec<Value> = rows
        .into_iter()
        .map(|(r, b, s, h)| json!([r, b, s, h]))
        .collect();
    Ok(sha256_domain_hex(
        DOM_MIGRATION_V2,
        &canonical_json_value(&Value::Array(payload))?,
    ))
}

pub fn hash_upcast_state<T: Serialize + ?Sized>(s: &T) -> CRes<String> {
    Ok(sha256_domain_hex(DOM_UPCAST_V2, &canonical_json_string(s)?))
}

pub fn hash_upcast_state_raw_json(raw: &str) -> CRes<String> {
    Ok(sha256_domain_hex(
        DOM_UPCAST_V2,
        &canonicalize_raw_json(raw)?,
    ))
}

pub fn hash_delta<T: Serialize + ?Sized>(delta: &T) -> CRes<String> {
    Ok(sha256_domain_hex(
        DOM_DELTA_V2,
        &canonical_json_string(delta)?,
    ))
}

pub fn hash_delta_raw_json(raw: &str) -> CRes<String> {
    Ok(sha256_domain_hex(
        DOM_DELTA_V2,
        &canonicalize_raw_json(raw)?,
    ))
}

pub fn hash_entry(i: &EntryHashInput<'_>) -> CRes<String> {
    validate_safe_u64(i.seq)?;
    i.budget_spent.validate()?;
    if i.event_json.len() > MAX_PAYLOAD_BYTES {
        return Err(CanonicalError::PayloadTooLarge(i.event_json.len()));
    }
    check_int_tokens(i.event_json)?;
    let ev: Value = serde_json::from_str(i.event_json).map_err(se)?;
    let (r, b, s, p, ph) = (i.run_id, i.branch_id, i.seq, i.prev_hash, i.phase);
    let (sh, eh, bs) = (i.state_hash, i.effects_hash, i.budget_spent);
    let v = json!({"run_id":r,"branch_id":b,"seq":s,"prev_hash":p,"phase":ph,"event":ev,"state_hash":sh,"effects_hash":eh,"budget_spent":bs});
    Ok(sha256_domain_hex(
        "checkpoint-fsm:v1:entry",
        &canonical_json_value(&v)?,
    ))
}

pub fn effect_idempotency_key<E: Serialize>(
    r: &str,
    b: &str,
    seq: u64,
    idx: u64,
    eff: &E,
) -> CRes<String> {
    effect_idempotency_key_value(r, b, seq, idx, &serde_json::to_value(eff).map_err(se)?)
}

pub fn effect_idempotency_key_value(
    r: &str,
    b: &str,
    seq: u64,
    idx: u64,
    eff: &Value,
) -> CRes<String> {
    validate_safe_u64(seq)?;
    validate_safe_u64(idx)?;
    let v = json!({"run_id":r,"branch_id":b,"seq":seq,"effect_index":idx,"effect":eff});
    Ok(sha256_domain_hex(
        "checkpoint-fsm:v1:effect",
        &canonical_json_value(&v)?,
    ))
}
