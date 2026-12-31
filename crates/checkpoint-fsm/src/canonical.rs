use crate::budget::{BudgetLimit, BudgetSpent};
use crate::error::CanonicalError as CE;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

pub const MAX_SAFE_INT: u64 = 9_007_199_254_740_991;
pub const MAX_JSON_DEPTH: usize = 64;
pub const MAX_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;
pub const GENESIS_PREV_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

const DOM_STATE: &str = "checkpoint-fsm:v1:state";
const DOM_EFFECTS: &str = "checkpoint-fsm:v1:effects";
const DOM_RUN_V1: &str = "checkpoint-fsm:v1:run";
const DOM_RUN_V2: &str = "checkpoint-fsm:v2:run";
const DOM_MIG_V2: &str = "checkpoint-fsm:v2:migration";
const DOM_UP_V2: &str = "checkpoint-fsm:v2:upcast";
const DOM_DELTA_V2: &str = "checkpoint-fsm:v2:delta";
const DOM_COMP_V2: &str = "checkpoint-fsm:v2:compensation";

type CRes<T> = Result<T, CE>;

pub(crate) fn cmp_utf16(a: &str, b: &str) -> std::cmp::Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}
pub fn validate_safe_u64(v: u64) -> CRes<u64> {
    if v > MAX_SAFE_INT {
        return Err(CE::IntegerOutOfRange(v.to_string()));
    }
    Ok(v)
}
fn se(e: impl std::fmt::Display) -> CE {
    CE::Serde(e.to_string())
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
                    return Err(CE::UnsupportedFloat(raw[s..i].into()));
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
        return Err(CE::PayloadTooLarge(raw.len()));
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
        return Err(CE::MaxDepthExceeded(depth));
    }
    match val {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                let _ = write!(out, "{}", validate_safe_u64(u)?);
            } else if let Some(i) = n.as_i64() {
                validate_safe_u64(i.unsigned_abs())?;
                let _ = write!(out, "{i}");
            } else if let Some(f) = n.as_f64()
                && f.is_finite()
                && f.fract() == 0.0
                && f.abs() <= MAX_SAFE_INT as f64
            {
                let _ = write!(out, "{}", if f == 0.0 { 0 } else { f as i64 });
            } else {
                return Err(CE::UnsupportedFloat(n.to_string()));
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
        return Err(CE::PayloadTooLarge(out.len()));
    }
    Ok(())
}

fn write_escaped(s: &str, out: &mut String) {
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
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn h_val(d: &str, v: &Value) -> CRes<String> {
    Ok(sha256_domain_hex(d, &canonical_json_value(v)?))
}
fn h_ser<T: Serialize + ?Sized>(d: &str, v: &T) -> CRes<String> {
    Ok(sha256_domain_hex(d, &canonical_json_string(v)?))
}
fn h_raw(d: &str, raw: &str) -> CRes<String> {
    Ok(sha256_domain_hex(d, &canonicalize_raw_json(raw)?))
}

macro_rules! dom_hash_fns {
    ($( $fs:ident, $fr:ident => $d:ident );+ $(;)?) => { $(
        pub fn $fs<T: Serialize + ?Sized>(v: &T) -> CRes<String> { h_ser($d, v) }
        pub fn $fr(raw: &str) -> CRes<String> { h_raw($d, raw) }
    )+ };
}
dom_hash_fns! {
    hash_state, hash_state_raw_json => DOM_STATE;
    hash_upcast_state, hash_upcast_state_raw_json => DOM_UP_V2;
    hash_delta, hash_delta_raw_json => DOM_DELTA_V2;
}
pub fn hash_effects<T: Serialize>(e: &[T]) -> CRes<String> {
    h_ser(DOM_EFFECTS, e)
}
pub fn hash_effects_raw_json(raw: &str) -> CRes<String> {
    h_raw(DOM_EFFECTS, raw)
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

pub fn hash_run_header(r: &str, wf: &str, lim: &BudgetLimit, ci: u64) -> CRes<String> {
    hash_run_header_versioned(r, wf, lim, ci, 1)
}
pub fn hash_run_header_versioned(
    r: &str,
    w: &str,
    l: &BudgetLimit,
    ci: u64,
    sv: u32,
) -> CRes<String> {
    if ci == 0 || sv == 0 {
        return Err(CE::IntegerOutOfRange("0".into()));
    }
    validate_safe_u64(ci)?;
    l.validate()?;
    if sv == 1 {
        let j = json!({"run_id":r,"workflow_name":w,"budget_limit":l,"checkpoint_interval":ci});
        h_val(DOM_RUN_V1, &j)
    } else {
        let j = json!({"run_id":r,"workflow_name":w,"budget_limit":l,"checkpoint_interval":ci,"state_schema_version":sv});
        h_val(DOM_RUN_V2, &j)
    }
}
pub fn hash_migration_digest(tips: &[(String, String, u64, String)]) -> CRes<String> {
    let mut rows: Vec<(&str, &str, u64, &str)> = Vec::with_capacity(tips.len());
    for (r, b, s, h) in tips {
        validate_safe_u64(*s)?;
        rows.push((r, b, *s, h));
    }
    rows.sort_by(|a, b| {
        let k = cmp_utf16(a.0, b.0).then_with(|| cmp_utf16(a.1, b.1));
        k.then(a.2.cmp(&b.2)).then_with(|| cmp_utf16(a.3, b.3))
    });
    let arr: Vec<Value> = rows
        .into_iter()
        .map(|(r, b, s, h)| json!([r, b, s, h]))
        .collect();
    h_val(DOM_MIG_V2, &Value::Array(arr))
}
pub fn hash_entry(i: &EntryHashInput<'_>) -> CRes<String> {
    validate_safe_u64(i.seq)?;
    i.budget_spent.validate()?;
    if i.event_json.len() > MAX_PAYLOAD_BYTES {
        return Err(CE::PayloadTooLarge(i.event_json.len()));
    }
    check_int_tokens(i.event_json)?;
    let ev: Value = serde_json::from_str(i.event_json).map_err(se)?;
    let (r, b, s, p, ph) = (i.run_id, i.branch_id, i.seq, i.prev_hash, i.phase);
    let (sh, eh, bs) = (i.state_hash, i.effects_hash, i.budget_spent);
    let j = json!({"run_id":r,"branch_id":b,"seq":s,"prev_hash":p,"phase":ph,"event":ev,"state_hash":sh,"effects_hash":eh,"budget_spent":bs});
    h_val("checkpoint-fsm:v1:entry", &j)
}
pub fn effect_idempotency_key<E: Serialize>(
    r: &str,
    b: &str,
    s: u64,
    i: u64,
    e: &E,
) -> CRes<String> {
    effect_idempotency_key_value(r, b, s, i, &serde_json::to_value(e).map_err(se)?)
}
pub fn effect_idempotency_key_value(r: &str, b: &str, s: u64, i: u64, e: &Value) -> CRes<String> {
    validate_safe_u64(s)?;
    validate_safe_u64(i)?;
    let j = json!({"run_id":r,"branch_id":b,"seq":s,"effect_index":i,"effect":e});
    h_val("checkpoint-fsm:v1:effect", &j)
}
pub fn compensation_idempotency_key<C: Serialize>(ok: &str, comp: &C) -> CRes<String> {
    compensation_idempotency_key_value(ok, &serde_json::to_value(comp).map_err(se)?)
}
pub fn compensation_idempotency_key_value(ok: &str, comp: &Value) -> CRes<String> {
    let j = json!({"origin_effect_key":ok,"compensation":comp});
    h_val(DOM_COMP_V2, &j)
}
