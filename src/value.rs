use std::borrow::Cow;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};

use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDate, Utc};
pub(crate) use compact_str::CompactString;
use indexmap::IndexMap;
use serde::Deserialize;

use crate::error::AqError;

#[derive(Debug, Clone, Copy)]
enum RelaxedJsonNumber {
    Nan,
    PositiveInfinity,
    NegativeInfinity,
}

struct PreprocessedJson<'a> {
    normalized: Cow<'a, str>,
    replacements: IndexMap<String, RelaxedJsonNumber>,
}

const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_992;
const MAX_JSON_PARSE_DEPTH: usize = 10_000;
/// How a JSON input past `MAX_JSON_PARSE_DEPTH` is reported, as jq words it.
pub(crate) const JSON_DEPTH_LIMIT_MESSAGE: &str = "Exceeds depth limit for parsing";
pub(crate) const MAX_JSON_PRINT_DEPTH: usize = 10_000;
const JSON_SKIP_MARKER: &str = "<skipped: too deep>";

/// An exact decimal number, shared between clones. Its `BigDecimal` form is
/// only computed when arithmetic or comparisons need it.
#[derive(Debug, Clone)]
pub struct DecimalValue(Arc<DecimalRepr>);

#[derive(Debug)]
struct DecimalRepr {
    rendered: String,
    semantics: DecimalSemantics,
    /// The nearest double, which orders the same as the exact value whenever
    /// two doubles differ.
    lossy: f64,
    value: OnceLock<BigDecimal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DecimalSemantics {
    Exact,
    LossyFloat,
}

impl DecimalValue {
    fn new(rendered: String, semantics: DecimalSemantics, value: OnceLock<BigDecimal>) -> Self {
        let lossy = match rendered.parse::<f64>() {
            Ok(value) => value,
            Err(_) if rendered.starts_with('-') => f64::NEG_INFINITY,
            Err(_) => f64::INFINITY,
        };
        Self(Arc::new(DecimalRepr {
            rendered,
            semantics,
            lossy,
            value,
        }))
    }

    pub fn parse(raw: &str) -> Result<Self, AqError> {
        let rendered = canonicalize_decimal_literal(raw)?;
        // Plain digit strings always convert; only exponent forms can be out of range.
        let value = OnceLock::new();
        if rendered.contains('E') {
            let parsed = BigDecimal::from_str(&rendered).map_err(|error| {
                AqError::message(format!("invalid decimal literal `{raw}`: {error}"))
            })?;
            let _ = value.set(parsed);
        }
        Ok(Self::new(rendered, DecimalSemantics::Exact, value))
    }

    pub fn from_lossy_f64(raw: f64) -> Result<Self, AqError> {
        let rendered = if raw.fract() == 0.0 && raw >= i64::MIN as f64 && raw <= i64::MAX as f64 {
            format!("{raw:.0}")
        } else {
            raw.to_string()
        };
        // Finite floats render as plain digit strings, which always convert.
        let value = OnceLock::new();
        if !raw.is_finite() {
            let parsed = BigDecimal::from_str(&rendered).map_err(|error| {
                AqError::message(format!(
                    "invalid lossy decimal literal `{rendered}`: {error}"
                ))
            })?;
            let _ = value.set(parsed);
        }
        Ok(Self::new(rendered, DecimalSemantics::LossyFloat, value))
    }

    pub fn rendered(&self) -> &str {
        &self.0.rendered
    }

    pub fn as_bigdecimal(&self) -> &BigDecimal {
        self.0
            .value
            .get_or_init(|| BigDecimal::from_str(&self.0.rendered).unwrap_or_default())
    }

    pub fn is_lossy_float(&self) -> bool {
        self.0.semantics == DecimalSemantics::LossyFloat
    }

    pub fn is_integer(&self) -> bool {
        !self.rendered().contains('.') && !self.rendered().contains('E')
    }

    pub fn as_i64_exact(&self) -> Option<i64> {
        if self.is_integer() {
            self.rendered().parse::<i64>().ok()
        } else {
            None
        }
    }

    pub fn to_f64_lossy(&self) -> f64 {
        self.0.lossy
    }

    /// Exact ordering against another decimal without materializing large
    /// scale-alignment factors (which would OOM on `1e400` vs `1e100000000`).
    pub fn cmp_exact(&self, other: &DecimalValue) -> std::cmp::Ordering {
        match self.to_f64_lossy().partial_cmp(&other.to_f64_lossy()) {
            Some(std::cmp::Ordering::Equal) | None => {
                cmp_canonical_decimal_str(self.rendered(), other.rendered())
            }
            Some(ordering) => ordering,
        }
    }

    /// Exact ordering against an integer, using the same shortcut as `cmp_exact`.
    pub fn cmp_exact_integer(&self, other: i64) -> std::cmp::Ordering {
        match self.to_f64_lossy().partial_cmp(&(other as f64)) {
            Some(std::cmp::Ordering::Equal) | None => {
                self.as_bigdecimal().cmp(&BigDecimal::from(other))
            }
            Some(ordering) => ordering,
        }
    }

    /// The same number with its sign replaced by `negative`.
    fn with_sign(&self, negative: bool) -> Self {
        let digits = self.rendered().strip_prefix('-').unwrap_or(self.rendered());
        let rendered = if negative {
            format!("-{digits}")
        } else {
            digits.to_string()
        };
        Self::new(rendered, self.0.semantics, OnceLock::new())
    }

    pub fn negated(&self) -> Self {
        // jq negates as `0 - x`: a zero keeps its digits but never turns negative.
        let mantissa = self.rendered().split('E').next().unwrap_or_default();
        if !mantissa.bytes().any(|byte| matches!(byte, b'1'..=b'9')) {
            return self.with_sign(false);
        }
        self.with_sign(!self.rendered().starts_with('-'))
    }

    pub fn abs(&self) -> Self {
        if self.rendered().starts_with('-') {
            self.with_sign(false)
        } else {
            self.clone()
        }
    }
}

fn canonicalize_decimal_literal(raw: &str) -> Result<String, AqError> {
    let (negative, unsigned) = if let Some(rest) = raw.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = raw.strip_prefix('+') {
        (false, rest)
    } else {
        (false, raw)
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(index) => {
            let exponent = unsigned[index + 1..].parse::<i64>().map_err(|error| {
                AqError::message(format!("invalid decimal literal `{raw}`: {error}"))
            })?;
            (&unsigned[..index], exponent)
        }
        None => (unsigned, 0),
    };
    let (whole, fractional) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fractional.is_empty() {
        return Err(AqError::message(format!("invalid decimal literal `{raw}`")));
    }
    if !whole.chars().all(|value| value.is_ascii_digit())
        || !fractional.chars().all(|value| value.is_ascii_digit())
    {
        return Err(AqError::message(format!("invalid decimal literal `{raw}`")));
    }

    let digits = format!("{whole}{fractional}");
    let Some(first_nonzero) = digits.find(|value| value != '0') else {
        let sign = if negative { "-" } else { "" };
        let scale = (fractional.len() as i64).saturating_sub(exponent);
        if scale > 6 {
            return Ok(format!("{sign}0E-{scale}"));
        }
        if scale > 0 {
            return Ok(format!("{sign}0.{}", "0".repeat(scale as usize)));
        }
        return Ok(format!("{sign}0"));
    };
    let significant = &digits[first_nonzero..];
    let decimal_exponent = exponent
        .saturating_add(whole.len() as i64)
        .saturating_sub(first_nonzero as i64)
        .saturating_sub(1);

    let mut rendered = if decimal_exponent >= -6 && decimal_exponent < significant.len() as i64 {
        render_plain_decimal(significant, decimal_exponent)
    } else {
        render_scientific_decimal(significant, decimal_exponent)
    };
    if negative && rendered != "0" {
        rendered.insert(0, '-');
    }
    Ok(rendered)
}

fn render_plain_decimal(significant: &str, decimal_exponent: i64) -> String {
    let decimal_index = decimal_exponent + 1;
    if decimal_index <= 0 {
        format!(
            "0.{}{}",
            "0".repeat(decimal_index.unsigned_abs() as usize),
            significant
        )
    } else if decimal_index as usize >= significant.len() {
        format!(
            "{}{}",
            significant,
            "0".repeat(decimal_index as usize - significant.len())
        )
    } else {
        format!(
            "{}.{}",
            &significant[..decimal_index as usize],
            &significant[decimal_index as usize..]
        )
    }
}

/// Compares two canonicalized decimal strings in O(len) time and O(1) memory,
/// avoiding `BigDecimal::cmp` scale-alignment amplification on huge exponents.
fn cmp_canonical_decimal_str(left: &str, right: &str) -> std::cmp::Ordering {
    fn parse_parts(s: &str) -> (i8, i64, String) {
        let (neg, unsigned) = match s.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, s),
        };
        let (mantissa, exp) = match unsigned.split_once(['e', 'E']) {
            Some((m, e)) => (m, e.parse::<i64>().unwrap_or(0)),
            None => (unsigned, 0),
        };
        let (whole, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let mut digits = String::with_capacity(whole.len() + frac.len());
        digits.push_str(whole);
        digits.push_str(frac);
        let Some(first_nz) = digits.find(|c| c != '0') else {
            return (0, 0, String::new());
        };
        let sig = digits[first_nz..].trim_end_matches('0').to_string();
        let dec_exp = exp
            .saturating_add(whole.len() as i64)
            .saturating_sub(first_nz as i64)
            .saturating_sub(1);
        (if neg { -1 } else { 1 }, dec_exp, sig)
    }
    let (ls, le, ld) = parse_parts(left);
    let (rs, re, rd) = parse_parts(right);
    match ls.cmp(&rs) {
        std::cmp::Ordering::Equal if ls == 0 => std::cmp::Ordering::Equal,
        std::cmp::Ordering::Equal => {
            let mag = le.cmp(&re).then_with(|| ld.cmp(&rd));
            if ls < 0 {
                mag.reverse()
            } else {
                mag
            }
        }
        other => other,
    }
}

fn render_scientific_decimal(significant: &str, decimal_exponent: i64) -> String {
    let mut rendered = String::with_capacity(significant.len() + 16);
    rendered.push_str(&significant[..1]);
    if significant.len() > 1 {
        rendered.push('.');
        rendered.push_str(&significant[1..]);
    }
    rendered.push('E');
    if decimal_exponent >= 0 {
        rendered.push('+');
    }
    rendered.push_str(&decimal_exponent.to_string());
    rendered
}

/// Renders a float the way jq 1.8 prints it: NaN as `null` and infinities as the largest
/// finite doubles.
pub(crate) fn render_json_float(value: f64) -> String {
    if value.is_nan() {
        "null".to_string()
    } else if value.is_infinite() {
        let sign = if value.is_sign_negative() { "-" } else { "" };
        format!("{sign}1.7976931348623157e+308")
    } else if value == 0.0 && value.is_sign_negative() {
        "-0".to_string()
    } else if let Some(integer) = integral_float(value) {
        integer.to_string()
    } else {
        let mut buffer = [0u8; 32];
        let written = write_finite_float(value, &mut buffer);
        String::from_utf8_lossy(&buffer[..written]).into_owned()
    }
}

/// `text` as a JSON string, escaped the way jq escapes it.
pub(crate) fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    push_json_string(&mut out, text);
    out
}

pub(crate) fn push_i64(out: &mut String, value: i64) {
    let mut buf = itoa::Buffer::new();
    out.push_str(buf.format(value));
}

pub(crate) fn push_json_float(out: &mut String, value: f64) {
    if value.is_nan() {
        out.push_str("null");
    } else if value.is_infinite() {
        if value.is_sign_negative() {
            out.push_str("-1.7976931348623157e+308");
        } else {
            out.push_str("1.7976931348623157e+308");
        }
    } else if value == 0.0 && value.is_sign_negative() {
        out.push_str("-0");
    } else if let Some(integer) = integral_float(value) {
        push_i64(out, integer);
    } else {
        let mut buf = zmij::Buffer::new();
        out.push_str(buf.format_finite(value));
    }
}

/// 1 for bytes that stop an unescaped JSON string scan (`< 0x20`, `"`, `\`).
const JSON_STR_STOP: [u8; 256] = {
    let mut table = [0u8; 256];
    let mut i = 0;
    while i < 0x20 {
        table[i] = 1;
        i += 1;
    }
    table[b'"' as usize] = 1;
    table[b'\\' as usize] = 1;
    table
};

/// 1 for bytes that need escaping when printing JSON strings (`< 0x20`, `"`, `\`, `0x7f`).
pub(crate) const JSON_ESCAPE_BYTE: [u8; 256] = {
    let mut table = [0u8; 256];
    let mut i = 0;
    while i < 0x20 {
        table[i] = 1;
        i += 1;
    }
    table[b'"' as usize] = 1;
    table[b'\\' as usize] = 1;
    table[0x7f] = 1;
    table
};

/// Appends `text` as a JSON string. Like serde_json, it escapes quotes,
/// backslashes, and control characters; like jq, it also escapes DEL.
pub(crate) fn push_json_string(out: &mut String, text: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('"');
    let bytes = text.as_bytes();
    let len = bytes.len();
    let mut start = 0;
    let mut i = 0;
    while i < len {
        while i < len && JSON_ESCAPE_BYTE[bytes[i] as usize] == 0 {
            i += 1;
        }
        if i >= len {
            break;
        }
        let byte = bytes[i];
        out.push_str(&text[start..i]);
        match byte {
            b'"' => out.push_str("\\\""),
            b'\\' => out.push_str("\\\\"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            0x08 => out.push_str("\\b"),
            0x0c => out.push_str("\\f"),
            _ => {
                let esc = [
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[(byte >> 4) as usize],
                    HEX[(byte & 0x0f) as usize],
                ];
                if let Ok(s) = std::str::from_utf8(&esc) {
                    out.push_str(s);
                }
            }
        }
        i += 1;
        start = i;
    }
    out.push_str(&text[start..]);
    out.push('"');
}

/// An integral double that jq prints as a plain integer (`25`, not `25.0`).
/// Negative zero and magnitudes jq prints in exponent form are left alone.
pub(crate) fn integral_float(value: f64) -> Option<i64> {
    (value.fract() == 0.0 && value.abs() < 1e17 && !(value == 0.0 && value.is_sign_negative()))
        .then_some(value as i64)
}

/// Writes a finite double the way serde_json's output does and returns the
/// number of bytes written; 32 bytes always suffice.
fn write_finite_float(value: f64, buffer: &mut [u8; 32]) -> usize {
    let mut zmij_buf = zmij::Buffer::new();
    let bytes = zmij_buf.format_finite(value).as_bytes();
    let len = bytes.len().min(buffer.len());
    buffer[..len].copy_from_slice(&bytes[..len]);
    len
}

pub(crate) const TOML_LOCAL_DATETIME_TAG: &str = "aq:toml-local-datetime";

#[derive(Debug, Clone)]
pub struct TaggedValue {
    pub tag: String,
    pub value: Value,
}

#[derive(Debug, Clone)]
pub enum Value {
    Null,
    Bool(bool),
    Integer(i64),
    Decimal(DecimalValue),
    Float(f64),
    String(String),
    Array(Arc<ValueVec>),
    Object(Arc<ValueMap>),
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "binary IR support is intentionally kept internal for now"
        )
    )]
    Bytes(Vec<u8>),
    DateTime(DateTime<Utc>),
    Date(NaiveDate),
    Tagged(Box<TaggedValue>),
}

const _: () = assert!(std::mem::size_of::<Value>() <= 32);

/// Shared per-process foldhash state so creating an `ObjectMap` does not
/// re-seed a new `RandomState` per object.
pub fn shared_object_hasher() -> foldhash::fast::RandomState {
    static HASHER: OnceLock<foldhash::fast::RandomState> = OnceLock::new();
    HASHER
        .get_or_init(foldhash::fast::RandomState::default)
        .clone()
}

pub fn new_object_map(capacity: usize) -> ObjectMap {
    IndexMap::with_capacity_and_hasher(capacity, shared_object_hasher())
}

/// Array storage shared between `Value` clones; mutation goes through `Arc::make_mut`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ValueVec(Vec<Value>);

/// Object fields in insertion order. foldhash is several times faster than the
/// default SipHash on short keys like field names.
pub type ObjectMap = IndexMap<CompactString, Value, foldhash::fast::RandomState>;

/// Object storage shared between `Value` clones; mutation goes through `Arc::make_mut`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ValueMap(ObjectMap);

impl ValueVec {
    pub fn into_vec(mut self) -> Vec<Value> {
        std::mem::take(&mut self.0)
    }
}

impl ValueMap {
    pub fn into_map(mut self) -> ObjectMap {
        std::mem::take(&mut self.0)
    }
}

impl std::ops::Deref for ValueVec {
    type Target = Vec<Value>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ValueVec {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl std::ops::Deref for ValueMap {
    type Target = ObjectMap;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ValueMap {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Drop for ValueVec {
    fn drop(&mut self) {
        if !self.0.iter().any(Value::is_container) {
            return;
        }
        let mut pending = Vec::new();
        for value in self.0.drain(..) {
            push_owned_children(value, &mut pending);
        }
        if !pending.is_empty() {
            drop_iteratively(pending);
        }
    }
}

impl Drop for ValueMap {
    fn drop(&mut self) {
        if !self.0.values().any(Value::is_container) {
            return;
        }
        let mut pending = Vec::new();
        for (_, value) in self.0.drain(..) {
            push_owned_children(value, &mut pending);
        }
        if !pending.is_empty() {
            drop_iteratively(pending);
        }
    }
}

#[inline]
fn push_owned_children(value: Value, pending: &mut Vec<Value>) {
    match value {
        Value::Array(values) => {
            if let Some(values) = Arc::into_inner(values) {
                pending.extend(values.into_vec());
            }
        }
        Value::Object(fields) => {
            if let Some(fields) = Arc::into_inner(fields) {
                pending.extend(fields.into_map().into_values());
            }
        }
        Value::Tagged(tagged) => pending.push(tagged.value),
        _ => {}
    }
}

/// Frees nested containers from an explicit stack so dropping arbitrarily deep
/// values never recurses on the native stack and avoids `Arc::strong_count`
/// TOCTOU races under concurrent drops.
fn drop_iteratively(mut pending: Vec<Value>) {
    while let Some(value) = pending.pop() {
        push_owned_children(value, &mut pending);
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self.untagged(), other.untagged()) {
            (Value::Null, Value::Null) => true,
            (Value::Bool(left), Value::Bool(right)) => left == right,
            (Value::Integer(left), Value::Integer(right)) => left == right,
            (Value::Decimal(left), Value::Decimal(right))
                if left.is_lossy_float() || right.is_lossy_float() =>
            {
                left.to_f64_lossy() == right.to_f64_lossy()
            }
            (Value::Decimal(left), Value::Decimal(right)) => decimal_exact_equals(left, right),
            (Value::Integer(left), Value::Decimal(right))
            | (Value::Decimal(right), Value::Integer(left)) => {
                if right.is_lossy_float() {
                    integer_equals_float(*left, right.to_f64_lossy())
                } else {
                    integer_equals_decimal(*left, right)
                }
            }
            (Value::Float(left), Value::Float(right)) => left == right,
            (Value::Decimal(left), Value::Float(right))
            | (Value::Float(right), Value::Decimal(left)) => decimal_equals_float(left, *right),
            (Value::Integer(left), Value::Float(right)) => integer_equals_float(*left, *right),
            (Value::Float(left), Value::Integer(right)) => integer_equals_float(*right, *left),
            (Value::String(left), Value::String(right)) => left == right,
            (Value::Array(left), Value::Array(right)) => left == right,
            (Value::Object(left), Value::Object(right)) => left == right,
            (Value::Bytes(left), Value::Bytes(right)) => left == right,
            (Value::DateTime(left), Value::DateTime(right)) => left == right,
            (Value::Date(left), Value::Date(right)) => left == right,
            _ => false,
        }
    }
}

fn decimal_equals_float(decimal: &DecimalValue, float: f64) -> bool {
    decimal.to_f64_lossy() == float
}

fn integer_equals_float(integer: i64, float: f64) -> bool {
    if float.is_finite()
        && float.fract() == 0.0
        && float >= i64::MIN as f64
        && float <= i64::MAX as f64
        && (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&integer)
    {
        integer == float as i64
    } else {
        (integer as f64) == float
    }
}

fn decimal_exact_equals(left: &DecimalValue, right: &DecimalValue) -> bool {
    left.cmp_exact(right) == std::cmp::Ordering::Equal
}

fn integer_equals_decimal(integer: i64, decimal: &DecimalValue) -> bool {
    decimal.cmp_exact_integer(integer) == std::cmp::Ordering::Equal
}

pub fn parse_json_str(input: &str) -> Result<Value, String> {
    if let Some(message) = relaxed_json_numeric_literal_error(input) {
        return Err(message);
    }
    if let Some(message) = relaxed_json_string_literal_error(input) {
        return Err(message);
    }
    // `[[[...]]]` is built without recursing. Other input is usually plain
    // JSON; the rewriting pass (for `NaN`/`Infinity` and positioned errors)
    // only runs when it fails to parse.
    match singleton_empty_array_chain_text_depth(input) {
        Some(depth) if depth < MAX_JSON_PARSE_DEPTH => {
            return Ok(build_singleton_empty_array_chain(depth));
        }
        Some(_) => {}
        None => {
            if let Ok(value) = parse_plain_json(input) {
                return Ok(value);
            }
        }
    }

    let PreprocessedJson {
        normalized,
        replacements,
    } = preprocess_json_input(input)?;
    // `preprocess_json_input` already capped the depth, so serde's own
    // 128-level limit would only reject valid input.
    let mut deserializer = serde_json::Deserializer::from_str(&normalized);
    deserializer.disable_recursion_limit();
    let JsonInput(mut value) =
        JsonInput::deserialize(&mut deserializer).map_err(json_error_message)?;
    deserializer.end().map_err(json_error_message)?;
    restore_relaxed_numbers(&mut value, &replacements);
    Ok(value)
}

const PARALLEL_JSON_COUNT_MIN_BYTES: usize = 16 * 1024 * 1024;

pub(crate) fn parse_json_str_projected<S: AsRef<str>>(
    input: &str,
    allowed_keys: &[S],
) -> Result<Value, String> {
    let mut parser = FastJsonParser::new(input);
    if let Ok(value) = parser.parse_value_projected(0, allowed_keys) {
        parser.skip_ws();
        if parser.pos == parser.bytes.len() {
            return Ok(value);
        }
    }
    parse_json_str(input)
}

fn parse_plain_json(input: &str) -> Result<Value, ()> {
    let mut parser = FastJsonParser::new(input);
    let value = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(());
    }
    Ok(value)
}

/// Splits a strict RFC 8259 top-level JSON array `[elem_0, elem_1, ...]` into
/// `workers` contiguous comma-separated element chunks (excluding outer `[` and `]`).
/// Returns `None` for non-arrays, empty/small arrays, multi-doc streams, or any
/// bracket/quote mismatch so callers fall back to sequential parsing.
pub(crate) fn split_json_top_level_array(input: &str, workers: usize) -> Option<Vec<&str>> {
    if workers <= 1 {
        return None;
    }
    let bytes = input.as_bytes();
    let mut start = 0;
    while start < bytes.len() && matches!(bytes[start], b' ' | b'\n' | b'\r' | b'\t') {
        start += 1;
    }
    if bytes.get(start) != Some(&b'[') {
        return None;
    }
    let mut end = bytes.len();
    while end > start && matches!(bytes[end - 1], b' ' | b'\n' | b'\r' | b'\t') {
        end -= 1;
    }
    if end <= start + 1 || bytes[end - 1] != b']' {
        return None;
    }
    let body_start = start + 1;
    let body_end = end - 1;
    let body_len = body_end - body_start;
    if body_len < 64 * 1024 {
        return None;
    }

    let step = (body_len / workers).max(32 * 1024);
    let mut chunks = Vec::with_capacity(workers);
    let mut chunk_start = body_start;
    let mut next_target = body_start.saturating_add(step);
    let mut pos = body_start;
    let mut depth: usize = 1;

    while pos < body_end {
        match bytes[pos] {
            b'"' => {
                pos += 1;
                loop {
                    let rel = memchr::memchr2(b'"', b'\\', &bytes[pos..body_end])?;
                    pos += rel;
                    if bytes[pos] == b'\\' {
                        pos += 2;
                        if pos > body_end {
                            return None;
                        }
                    } else {
                        pos += 1;
                        break;
                    }
                }
            }
            b'{' | b'[' => {
                depth += 1;
                pos += 1;
            }
            b'}' | b']' => {
                if depth <= 1 {
                    return None;
                }
                depth -= 1;
                pos += 1;
            }
            b',' if depth == 1 && pos >= next_target => {
                chunks.push(&input[chunk_start..pos]);
                chunk_start = pos + 1;
                next_target = chunk_start.saturating_add(step);
                pos += 1;
            }
            _ => pos += 1,
        }
    }

    if depth != 1 {
        return None;
    }
    if chunk_start < body_end {
        chunks.push(&input[chunk_start..body_end]);
    }
    (chunks.len() > 1).then_some(chunks)
}

pub(crate) fn count_json_array_chunk_strict(chunk: &str) -> Result<i64, ()> {
    let mut parser = FastJsonParser::new(chunk);
    let mut count: i64 = 0;
    loop {
        parser.skip_value(1)?;
        count = count.checked_add(1).ok_or(())?;
        parser.skip_ws();
        match parser.bytes.get(parser.pos) {
            Some(&b',') => parser.pos += 1,
            None => return Ok(count),
            _ => return Err(()),
        }
    }
}

pub(crate) fn stream_json_array_chunk_strict<E, F>(
    chunk: &str,
    allowed_keys: Option<&[&str]>,
    mut on_elem: F,
) -> Result<Result<(), E>, ()>
where
    F: FnMut(Value) -> Result<(), E>,
{
    let mut parser = FastJsonParser::new(chunk);
    let mut callback_err: Option<E> = None;
    loop {
        if callback_err.is_none() {
            let value = match allowed_keys {
                Some(keys) => parser.parse_value_projected(1, keys)?,
                None => parser.parse_value(1)?,
            };
            if let Err(err) = on_elem(value) {
                callback_err = Some(err);
            }
        } else {
            parser.skip_value(1)?;
        }
        parser.skip_ws();
        match parser.bytes.get(parser.pos) {
            Some(&b',') => parser.pos += 1,
            None => {
                return Ok(match callback_err {
                    Some(err) => Err(err),
                    None => Ok(()),
                });
            }
            _ => return Err(()),
        }
    }
}

/// Fast safe RFC 8259 byte-slice JSON parser that constructs `aq::Value`
/// directly, bypassing `serde_json`'s `arbitrary_precision` map wrapper.
/// Returns `Err(())` on any syntax error, relaxed literal, or depth limit so
/// callers fall back to `serde_json` + `preprocess_json_input` for exact
/// error messages and relaxed `NaN`/`Infinity` support.
struct FastJsonParser<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
    hasher: foldhash::fast::RandomState,
    entries_scratch: Vec<(CompactString, Value)>,
}

impl<'a> FastJsonParser<'a> {
    #[inline]
    fn new(input: &'a str) -> Self {
        Self {
            input,
            bytes: input.as_bytes(),
            pos: 0,
            hasher: shared_object_hasher(),
            entries_scratch: Vec::new(),
        }
    }

    #[inline]
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() {
            match self.bytes[self.pos] {
                b' ' | b'\n' | b'\r' | b'\t' => self.pos += 1,
                _ => break,
            }
        }
    }

    fn parse_next_in_stream(&mut self) -> Result<Option<(Value, usize)>, ()> {
        self.skip_ws();
        if self.pos >= self.bytes.len() {
            return Ok(None);
        }
        let value = self.parse_value(0)?;
        // Reject glued tokens like `123true` or `truefalse` so serde_json reports the syntax error.
        if self.pos < self.bytes.len() {
            let next = self.bytes[self.pos];
            if !matches!(
                next,
                b' ' | b'\n' | b'\r' | b'\t' | b'{' | b'[' | b'"' | b',' | b']' | b'}'
            ) {
                return Err(());
            }
        }
        Ok(Some((value, self.pos)))
    }

    fn parse_value(&mut self, depth: usize) -> Result<Value, ()> {
        self.skip_ws();
        let &byte = self.bytes.get(self.pos).ok_or(())?;
        match byte {
            b'"' => self.parse_string().map(Value::String),
            b'{' => self.parse_object(depth),
            b'[' => self.parse_array(depth),
            b't' => {
                if self.bytes[self.pos..].starts_with(b"true") {
                    self.pos += 4;
                    Ok(Value::Bool(true))
                } else {
                    Err(())
                }
            }
            b'f' => {
                if self.bytes[self.pos..].starts_with(b"false") {
                    self.pos += 5;
                    Ok(Value::Bool(false))
                } else {
                    Err(())
                }
            }
            b'n' => {
                if self.bytes[self.pos..].starts_with(b"null") {
                    self.pos += 4;
                    Ok(Value::Null)
                } else {
                    Err(())
                }
            }
            b'-' | b'0'..=b'9' => self.parse_number(),
            _ => Err(()),
        }
    }

    fn parse_array(&mut self, depth: usize) -> Result<Value, ()> {
        if depth >= MAX_JSON_PARSE_DEPTH {
            return Err(());
        }
        self.pos += 1; // skip '['
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&b']') {
            self.pos += 1;
            return Ok(Value::array(Vec::new()));
        }
        let mut values = Vec::new();
        let next_depth = depth + 1;
        loop {
            values.push(self.parse_value(next_depth)?);
            self.skip_ws();
            match self.bytes.get(self.pos) {
                Some(&b',') => self.pos += 1,
                Some(&b']') => {
                    self.pos += 1;
                    return Ok(Value::array(values));
                }
                _ => return Err(()),
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<Value, ()> {
        if depth >= MAX_JSON_PARSE_DEPTH {
            return Err(());
        }
        self.pos += 1; // skip '{'
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&b'}') {
            self.pos += 1;
            return Ok(Value::object(IndexMap::with_capacity_and_hasher(
                0,
                self.hasher.clone(),
            )));
        }
        let base = self.entries_scratch.len();
        if self.entries_scratch.capacity() == 0 {
            self.entries_scratch.reserve(16);
        }
        let next_depth = depth + 1;
        loop {
            self.skip_ws();
            if self.bytes.get(self.pos) != Some(&b'"') {
                self.entries_scratch.truncate(base);
                return Err(());
            }
            let key = match self.parse_string_key() {
                Ok(key) => key,
                Err(()) => {
                    self.entries_scratch.truncate(base);
                    return Err(());
                }
            };
            self.skip_ws();
            if self.bytes.get(self.pos) != Some(&b':') {
                self.entries_scratch.truncate(base);
                return Err(());
            }
            self.pos += 1;
            let value = match self.parse_value(next_depth) {
                Ok(value) => value,
                Err(()) => {
                    self.entries_scratch.truncate(base);
                    return Err(());
                }
            };
            self.entries_scratch.push((key, value));
            self.skip_ws();
            match self.bytes.get(self.pos) {
                Some(&b',') => self.pos += 1,
                Some(&b'}') => {
                    self.pos += 1;
                    let count = self.entries_scratch.len() - base;
                    let mut map = IndexMap::with_capacity_and_hasher(count, self.hasher.clone());
                    map.extend(self.entries_scratch.drain(base..));
                    return Ok(Value::object(map));
                }
                _ => {
                    self.entries_scratch.truncate(base);
                    return Err(());
                }
            }
        }
    }

    fn parse_value_projected<S: AsRef<str>>(
        &mut self,
        depth: usize,
        allowed_keys: &[S],
    ) -> Result<Value, ()> {
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&b'{') {
            self.parse_object_projected(depth, allowed_keys)
        } else {
            self.parse_value(depth)
        }
    }

    fn parse_object_projected<S: AsRef<str>>(
        &mut self,
        depth: usize,
        allowed_keys: &[S],
    ) -> Result<Value, ()> {
        if depth >= MAX_JSON_PARSE_DEPTH {
            return Err(());
        }
        self.pos += 1; // skip '{'
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&b'}') {
            self.pos += 1;
            return Ok(Value::object(IndexMap::with_capacity_and_hasher(
                0,
                self.hasher.clone(),
            )));
        }
        let base = self.entries_scratch.len();
        if self.entries_scratch.capacity() == 0 {
            self.entries_scratch.reserve(allowed_keys.len().max(4));
        }
        let next_depth = depth + 1;
        loop {
            self.skip_ws();
            if self.bytes.get(self.pos) != Some(&b'"') {
                self.entries_scratch.truncate(base);
                return Err(());
            }
            // Fast unescaped key borrow so unreferenced keys allocate zero memory.
            let key_start = self.pos + 1;
            let mut scan = key_start;
            let len = self.bytes.len();
            while scan < len && JSON_STR_STOP[self.bytes[scan] as usize] == 0 {
                scan += 1;
            }
            let keep_key = if scan < len && self.bytes[scan] == b'"' {
                self.pos = scan + 1;
                let slice = &self.input[key_start..scan];
                if allowed_keys.iter().any(|k| k.as_ref() == slice) {
                    Some(CompactString::new(slice))
                } else {
                    None
                }
            } else {
                let decoded = match self.parse_string_key() {
                    Ok(k) => k,
                    Err(()) => {
                        self.entries_scratch.truncate(base);
                        return Err(());
                    }
                };
                if allowed_keys.iter().any(|k| k.as_ref() == decoded.as_str()) {
                    Some(decoded)
                } else {
                    None
                }
            };
            self.skip_ws();
            if self.bytes.get(self.pos) != Some(&b':') {
                self.entries_scratch.truncate(base);
                return Err(());
            }
            self.pos += 1;
            if let Some(key) = keep_key {
                let value = match self.parse_value(next_depth) {
                    Ok(v) => v,
                    Err(()) => {
                        self.entries_scratch.truncate(base);
                        return Err(());
                    }
                };
                self.entries_scratch.push((key, value));
            } else if self.skip_value(next_depth).is_err() {
                self.entries_scratch.truncate(base);
                return Err(());
            }
            self.skip_ws();
            match self.bytes.get(self.pos) {
                Some(&b',') => self.pos += 1,
                Some(&b'}') => {
                    self.pos += 1;
                    let count = self.entries_scratch.len() - base;
                    let mut map = IndexMap::with_capacity_and_hasher(count, self.hasher.clone());
                    map.extend(self.entries_scratch.drain(base..));
                    return Ok(Value::object(map));
                }
                _ => {
                    self.entries_scratch.truncate(base);
                    return Err(());
                }
            }
        }
    }

    #[inline]
    fn parse_string_key(&mut self) -> Result<CompactString, ()> {
        self.pos += 1; // skip opening '"'
        let start = self.pos;
        let len = self.bytes.len();
        while self.pos < len && JSON_STR_STOP[self.bytes[self.pos] as usize] == 0 {
            self.pos += 1;
        }
        if self.pos < len {
            let b = self.bytes[self.pos];
            if b == b'"' {
                let s = CompactString::new(&self.input[start..self.pos]);
                self.pos += 1;
                return Ok(s);
            }
            if b == b'\\' {
                return self.parse_escaped_string(start).map(CompactString::from);
            }
        }
        Err(())
    }

    #[inline]
    fn parse_string(&mut self) -> Result<String, ()> {
        self.pos += 1; // skip opening '"'
        let start = self.pos;
        let len = self.bytes.len();
        while self.pos < len && JSON_STR_STOP[self.bytes[self.pos] as usize] == 0 {
            self.pos += 1;
        }
        if self.pos < len {
            let b = self.bytes[self.pos];
            if b == b'"' {
                let s = self.input[start..self.pos].to_owned();
                self.pos += 1;
                return Ok(s);
            }
            if b == b'\\' {
                return self.parse_escaped_string(start);
            }
        }
        Err(())
    }

    #[cold]
    fn parse_escaped_string(&mut self, start: usize) -> Result<String, ()> {
        let mut out = String::with_capacity(self.pos - start + 16);
        out.push_str(&self.input[start..self.pos]);
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            if b == b'\\' {
                self.pos += 1;
                let esc = *self.bytes.get(self.pos).ok_or(())?;
                self.pos += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{0008}'),
                    b'f' => out.push('\u{000c}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        let code = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&code) {
                            if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                return Err(());
                            }
                            self.pos += 2;
                            let low = self.parse_hex4()?;
                            if !(0xDC00..=0xDFFF).contains(&low) {
                                return Err(());
                            }
                            let cp = 0x10000
                                + (((u32::from(code) - 0xD800) << 10) | (u32::from(low) - 0xDC00));
                            out.push(char::from_u32(cp).ok_or(())?);
                        } else if (0xDC00..=0xDFFF).contains(&code) {
                            return Err(());
                        } else {
                            out.push(char::from_u32(u32::from(code)).ok_or(())?);
                        }
                    }
                    _ => return Err(()),
                }
                let seg_start = self.pos;
                while self.pos < self.bytes.len() {
                    let nb = self.bytes[self.pos];
                    if nb == b'"' || nb == b'\\' {
                        break;
                    }
                    if nb < 0x20 {
                        return Err(());
                    }
                    self.pos += 1;
                }
                out.push_str(&self.input[seg_start..self.pos]);
            } else if b < 0x20 {
                return Err(());
            } else {
                let seg_start = self.pos;
                while self.pos < self.bytes.len() {
                    let nb = self.bytes[self.pos];
                    if nb == b'"' || nb == b'\\' {
                        break;
                    }
                    if nb < 0x20 {
                        return Err(());
                    }
                    self.pos += 1;
                }
                out.push_str(&self.input[seg_start..self.pos]);
            }
        }
        Err(())
    }

    fn parse_hex4(&mut self) -> Result<u16, ()> {
        let slice = self.bytes.get(self.pos..self.pos + 4).ok_or(())?;
        self.pos += 4;
        let mut val = 0u16;
        for &b in slice {
            let d = match b {
                b'0'..=b'9' => b - b'0',
                b'a'..=b'f' => b - b'a' + 10,
                b'A'..=b'F' => b - b'A' + 10,
                _ => return Err(()),
            };
            val = (val << 4) | u16::from(d);
        }
        Ok(val)
    }

    #[inline]
    fn parse_number(&mut self) -> Result<Value, ()> {
        let start = self.pos;
        let negative = if self.bytes[self.pos] == b'-' {
            self.pos += 1;
            true
        } else {
            false
        };
        let int_start = self.pos;
        let first = *self.bytes.get(self.pos).ok_or(())?;
        let mut acc: i64 = 0;
        if first == b'0' {
            self.pos += 1;
            if matches!(self.bytes.get(self.pos), Some(b'0'..=b'9')) {
                return Err(());
            }
        } else if first.is_ascii_digit() {
            acc = i64::from(first - b'0');
            self.pos += 1;
            while self.pos < self.bytes.len() {
                let b = self.bytes[self.pos];
                if !b.is_ascii_digit() {
                    break;
                }
                if self.pos - int_start < 18 {
                    acc = acc * 10 + i64::from(b - b'0');
                }
                self.pos += 1;
            }
        } else {
            return Err(());
        }
        let int_len = self.pos - int_start;

        let mut has_dot = false;
        let mut frac_len = 0usize;
        let mut frac_leading_zeros = 0usize;
        let mut seen_nonzero_frac = false;
        let mut mantissa: u64 = acc as u64;
        if self.bytes.get(self.pos) == Some(&b'.') {
            has_dot = true;
            self.pos += 1;
            let frac_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                let d = self.bytes[self.pos] - b'0';
                if int_len + (self.pos - frac_start) < 15 {
                    mantissa = mantissa * 10 + u64::from(d);
                }
                if !seen_nonzero_frac {
                    if d == 0 {
                        frac_leading_zeros += 1;
                    } else {
                        seen_nonzero_frac = true;
                    }
                }
                self.pos += 1;
            }
            frac_len = self.pos - frac_start;
            if frac_len == 0 {
                return Err(());
            }
        }

        let mut has_exp = false;
        if matches!(self.bytes.get(self.pos), Some(b'e' | b'E')) {
            has_exp = true;
            self.pos += 1;
            if matches!(self.bytes.get(self.pos), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err(());
            }
        }

        if !has_dot && !has_exp {
            if negative && int_len == 1 && acc == 0 {
                return Ok(Value::Float(-0.0));
            }
            if int_len <= 18 {
                return Ok(Value::Integer(if negative { -acc } else { acc }));
            }
            let raw = &self.input[start..self.pos];
            if let Ok(integer) = raw.parse::<i64>() {
                return Ok(Value::Integer(integer));
            }
            return DecimalValue::parse(raw).map(Value::Decimal).map_err(|_| ());
        }

        // Clinger exact fast path for short plain decimals (<= 15 digits, no
        // trailing zero, magnitude in [1e-4, 1e15)): both mantissa and 10^frac_len
        // are exact in IEEE-754 f64, so one division is guaranteed correctly
        // rounded and prints back as the exact same text.
        if !has_exp
            && int_len + frac_len <= 15
            && self.bytes[self.pos - 1] != b'0'
            && (acc != 0 || frac_leading_zeros < 4)
        {
            const POW10: [f64; 16] = [
                1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14,
                1e15,
            ];
            let float = (mantissa as f64) / POW10[frac_len];
            let float = if negative { -float } else { float };
            return Ok(Value::Float(float));
        }

        let raw = &self.input[start..self.pos];
        if !has_exp {
            if let Ok(float) = raw.parse::<f64>() {
                if float.is_finite() && float.fract() != 0.0 && float_renders_as(float, raw) {
                    return Ok(Value::Float(float));
                }
            }
        }
        DecimalValue::parse(raw).map(Value::Decimal).map_err(|_| ())
    }

    #[inline]
    fn skip_string(&mut self) -> Result<(), ()> {
        self.pos += 1; // skip opening '"'
        let len = self.bytes.len();
        loop {
            while self.pos < len && JSON_STR_STOP[self.bytes[self.pos] as usize] == 0 {
                self.pos += 1;
            }
            let b = *self.bytes.get(self.pos).ok_or(())?;
            if b == b'"' {
                self.pos += 1;
                return Ok(());
            }
            if b == b'\\' {
                self.pos += 1;
                let esc = *self.bytes.get(self.pos).ok_or(())?;
                self.pos += 1;
                match esc {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {}
                    b'u' => {
                        let code = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&code) {
                            if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                return Err(());
                            }
                            self.pos += 2;
                            let low = self.parse_hex4()?;
                            if !(0xDC00..=0xDFFF).contains(&low) {
                                return Err(());
                            }
                        } else if (0xDC00..=0xDFFF).contains(&code) {
                            return Err(());
                        }
                    }
                    _ => return Err(()),
                }
            } else {
                return Err(());
            }
        }
    }

    #[inline]
    fn skip_number(&mut self) -> Result<(), ()> {
        if self.bytes[self.pos] == b'-' {
            self.pos += 1;
        }
        let first = *self.bytes.get(self.pos).ok_or(())?;
        if first == b'0' {
            self.pos += 1;
            if matches!(self.bytes.get(self.pos), Some(b'0'..=b'9')) {
                return Err(());
            }
        } else if first.is_ascii_digit() {
            self.pos += 1;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
        } else {
            return Err(());
        }
        if self.bytes.get(self.pos) == Some(&b'.') {
            self.pos += 1;
            let frac_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == frac_start {
                return Err(());
            }
        }
        if matches!(self.bytes.get(self.pos), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.bytes.get(self.pos), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err(());
            }
        }
        Ok(())
    }

    fn skip_value(&mut self, depth: usize) -> Result<(), ()> {
        self.skip_ws();
        let &byte = self.bytes.get(self.pos).ok_or(())?;
        match byte {
            b'"' => self.skip_string(),
            b'{' => {
                if depth >= MAX_JSON_PARSE_DEPTH {
                    return Err(());
                }
                self.pos += 1;
                self.skip_ws();
                if self.bytes.get(self.pos) == Some(&b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                let next_depth = depth + 1;
                loop {
                    self.skip_ws();
                    if self.bytes.get(self.pos) != Some(&b'"') {
                        return Err(());
                    }
                    self.skip_string()?;
                    self.skip_ws();
                    if self.bytes.get(self.pos) != Some(&b':') {
                        return Err(());
                    }
                    self.pos += 1;
                    self.skip_value(next_depth)?;
                    self.skip_ws();
                    match self.bytes.get(self.pos) {
                        Some(&b',') => self.pos += 1,
                        Some(&b'}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(()),
                    }
                }
            }
            b'[' => {
                if depth >= MAX_JSON_PARSE_DEPTH {
                    return Err(());
                }
                self.pos += 1;
                self.skip_ws();
                if self.bytes.get(self.pos) == Some(&b']') {
                    self.pos += 1;
                    return Ok(());
                }
                let next_depth = depth + 1;
                loop {
                    self.skip_value(next_depth)?;
                    self.skip_ws();
                    match self.bytes.get(self.pos) {
                        Some(&b',') => self.pos += 1,
                        Some(&b']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(()),
                    }
                }
            }
            b't' => {
                if self.bytes[self.pos..].starts_with(b"true") {
                    self.pos += 4;
                    Ok(())
                } else {
                    Err(())
                }
            }
            b'f' => {
                if self.bytes[self.pos..].starts_with(b"false") {
                    self.pos += 5;
                    Ok(())
                } else {
                    Err(())
                }
            }
            b'n' => {
                if self.bytes[self.pos..].starts_with(b"null") {
                    self.pos += 4;
                    Ok(())
                } else {
                    Err(())
                }
            }
            b'-' | b'0'..=b'9' => self.skip_number(),
            _ => Err(()),
        }
    }
}

/// Validates a single strict RFC 8259 top-level JSON array and returns its
/// element count without allocating any `Value`s. Returns `Err(())` for non-array
/// inputs, multi-document streams, or any syntax edge case so callers fall back
/// to full parsing.
pub(crate) fn count_json_top_level_array_strict(input: &str) -> Result<i64, ()> {
    let input = input.strip_prefix('\u{feff}').unwrap_or(input);
    if input.len() >= PARALLEL_JSON_COUNT_MIN_BYTES {
        let avail = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        let workers = (input.len() / (4 * 1024 * 1024)).clamp(2, 16).min(avail);
        if let Some(chunks) = split_json_top_level_array(input, workers) {
            let counts: Vec<Result<i64, ()>> = std::thread::scope(|scope| {
                let handles: Vec<_> = chunks
                    .into_iter()
                    .map(|chunk| scope.spawn(move || count_json_array_chunk_strict(chunk)))
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().expect("json count worker should not panic"))
                    .collect()
            });
            let mut total: i64 = 0;
            let mut all_ok = true;
            for res in counts {
                match res {
                    Ok(c) => match total.checked_add(c) {
                        Some(next) => total = next,
                        None => {
                            all_ok = false;
                            break;
                        }
                    },
                    Err(()) => {
                        all_ok = false;
                        break;
                    }
                }
            }
            if all_ok {
                return Ok(total);
            }
        }
    }
    let mut parser = FastJsonParser::new(input);
    parser.skip_ws();
    if parser.bytes.get(parser.pos) != Some(&b'[') {
        return Err(());
    }
    parser.pos += 1;
    parser.skip_ws();
    let mut count: i64 = 0;
    if parser.bytes.get(parser.pos) == Some(&b']') {
        parser.pos += 1;
    } else {
        loop {
            parser.skip_value(1)?;
            count = count.checked_add(1).ok_or(())?;
            parser.skip_ws();
            match parser.bytes.get(parser.pos) {
                Some(&b',') => parser.pos += 1,
                Some(&b']') => {
                    parser.pos += 1;
                    break;
                }
                _ => return Err(()),
            }
        }
    }
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(());
    }
    Ok(count)
}

/// Streams elements of a single strict RFC 8259 top-level JSON array to
/// `on_elem`. When `on_elem` returns `Ok(false)` (e.g. `first`/`limit` stopped
/// early), the remaining array elements are still syntax-validated with zero
/// allocations before returning, preserving exact jq error semantics.
///
/// Outer `Err(())` means the input was not a single strict JSON array (caller
/// should fall back to normal parsing). Inner `Result` is the callback outcome.
pub(crate) fn stream_json_top_level_array_strict<E, F>(
    input: &str,
    allowed_keys: Option<&[&str]>,
    mut on_elem: F,
) -> Result<Result<(), E>, ()>
where
    F: FnMut(Value) -> Result<bool, E>,
{
    let input = input.strip_prefix('\u{feff}').unwrap_or(input);
    let mut parser = FastJsonParser::new(input);
    parser.skip_ws();
    if parser.bytes.get(parser.pos) != Some(&b'[') {
        return Err(());
    }
    parser.pos += 1;
    parser.skip_ws();
    let mut keep_going = true;
    let mut callback_err: Option<E> = None;
    if parser.bytes.get(parser.pos) == Some(&b']') {
        parser.pos += 1;
    } else {
        loop {
            if keep_going {
                let value = match allowed_keys {
                    Some(keys) => parser.parse_value_projected(1, keys)?,
                    None => parser.parse_value(1)?,
                };
                match on_elem(value) {
                    Ok(true) => {}
                    Ok(false) => keep_going = false,
                    Err(err) => {
                        callback_err = Some(err);
                        keep_going = false;
                    }
                }
            } else {
                parser.skip_value(1)?;
            }
            parser.skip_ws();
            match parser.bytes.get(parser.pos) {
                Some(&b',') => parser.pos += 1,
                Some(&b']') => {
                    parser.pos += 1;
                    break;
                }
                _ => return Err(()),
            }
        }
    }
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(());
    }
    Ok(match callback_err {
        Some(err) => Err(err),
        None => Ok(()),
    })
}

/// Parses a whitespace-separated stream of JSON values, like jq's input reader.
pub fn parse_json_documents(input: &str) -> Result<Vec<Value>, String> {
    let single_error = match parse_json_str(input) {
        Ok(value) => return Ok(vec![value]),
        Err(error) => error,
    };
    let PreprocessedJson {
        normalized,
        replacements,
    } = preprocess_json_input(input)?;
    let mut values = Vec::new();
    let mut deserializer = serde_json::Deserializer::from_str(&normalized);
    deserializer.disable_recursion_limit();
    for value in deserializer.into_iter::<JsonInput>() {
        match value {
            Ok(JsonInput(mut value)) => {
                restore_relaxed_numbers(&mut value, &replacements);
                values.push(value);
            }
            Err(_) if values.is_empty() => return Err(single_error),
            Err(error) => return Err(json_error_message(error)),
        }
    }
    Ok(values)
}

/// Reads a whitespace-separated stream of JSON values one value at a time, so
/// each value can be used before the rest of the input is parsed. Nesting
/// recurses on the caller's stack, up to the 10,000-level parse limit.
pub struct JsonDocumentReader {
    text: String,
    /// The input as given, kept only when `text` had literals rewritten.
    original: Option<String>,
    replacements: IndexMap<String, RelaxedJsonNumber>,
    offset: usize,
}

impl JsonDocumentReader {
    pub fn new(text: String) -> Self {
        Self {
            text,
            original: None,
            replacements: IndexMap::default(),
            offset: 0,
        }
    }

    /// Rewrites `NaN`/`Infinity` literals, which only matters once plain
    /// parsing has failed. Returns whether anything was rewritten. Values
    /// before `offset` parsed as plain JSON, so the rewrite leaves them alone.
    fn rewrite_relaxed_numbers(&mut self) -> bool {
        if self.original.is_some() {
            return false;
        }
        let Ok(PreprocessedJson {
            normalized: Cow::Owned(normalized),
            replacements,
        }) = preprocess_json_input(&self.text)
        else {
            return false;
        };
        self.original = Some(std::mem::replace(&mut self.text, normalized));
        self.replacements = replacements;
        true
    }

    /// Parses the next value, returning it with the length of its source text.
    pub fn next_value(&mut self) -> Option<Result<(Value, usize), String>> {
        if let Ok(parsed) = FastJsonParser::new(&self.text[self.offset..]).parse_next_in_stream() {
            let (mut value, consumed) = parsed?;
            self.advance(consumed);
            restore_relaxed_numbers(&mut value, &self.replacements);
            return Some(Ok((value, consumed)));
        }
        let mut deserializer = serde_json::Deserializer::from_str(&self.text[self.offset..]);
        deserializer.disable_recursion_limit();
        let mut values = deserializer.into_iter::<JsonInput>();
        let parsed = values.next()?;
        let consumed = values.byte_offset();
        match parsed {
            Ok(JsonInput(mut value)) => {
                self.advance(consumed);
                restore_relaxed_numbers(&mut value, &self.replacements);
                Some(Ok((value, consumed)))
            }
            Err(_) if self.rewrite_relaxed_numbers() => self.next_value(),
            Err(error) => {
                let message = self.error_message(error);
                self.offset = self.text.len();
                Some(Err(message))
            }
        }
    }

    /// Returns the input this reader was built from.
    pub fn into_text(self) -> String {
        self.original.unwrap_or(self.text)
    }

    fn advance(&mut self, consumed: usize) {
        self.offset += consumed;
        if self.text[self.offset..].trim_start().is_empty() {
            // Nothing left to parse; free the text before the value is used.
            self.text = String::new();
            self.original = None;
            self.offset = 0;
        }
    }

    /// Reports syntax errors relative to the whole input rather than the
    /// slice the failing value was parsed from.
    fn error_message(&self, error: serde_json::Error) -> String {
        if error.is_data() && error.to_string().starts_with(JSON_DEPTH_LIMIT_ERROR) {
            if let Err(message) = preprocess_json_input(&self.text) {
                return message;
            }
        }
        let (line, column) = (error.line(), error.column());
        if error.is_data() || line == 0 {
            return json_error_message(error);
        }
        // Where the failing value's slice starts, counted only on error.
        let consumed = &self.text[..self.offset];
        let start_line = 1 + consumed.bytes().filter(|byte| *byte == b'\n').count();
        let start_column = consumed.len() - consumed.rfind('\n').map_or(0, |index| index + 1);
        let rendered = error.to_string();
        let message = rendered
            .strip_suffix(&format!(" at line {line} column {column}"))
            .unwrap_or(&rendered);
        let (line, column) = if line == 1 {
            (start_line, start_column + column)
        } else {
            (start_line + line - 1, column)
        };
        format!("{message} at line {line} column {column}")
    }
}

fn singleton_empty_array_chain_text_depth(input: &str) -> Option<usize> {
    let mut open_count = 0usize;
    let mut close_count = 0usize;
    let mut seen_close = false;

    for ch in input.chars() {
        if ch.is_whitespace() {
            continue;
        }
        match ch {
            '[' if !seen_close => open_count = open_count.saturating_add(1),
            ']' => {
                seen_close = true;
                close_count = close_count.saturating_add(1);
            }
            _ => return None,
        }
    }

    if open_count == 0 || open_count != close_count {
        return None;
    }
    Some(open_count.saturating_sub(1))
}

fn build_singleton_empty_array_chain(depth: usize) -> Value {
    let mut value = Value::array(Vec::new());
    for _ in 0..depth {
        value = Value::array(vec![value]);
    }
    value
}

fn relaxed_json_numeric_literal_error(input: &str) -> Option<String> {
    let trimmed = input.trim();
    let invalid = trimmed
        .strip_prefix("NaN")
        .or_else(|| trimmed.strip_prefix("nan"))
        .or_else(|| trimmed.strip_prefix("-NaN"))
        .or_else(|| trimmed.strip_prefix("-nan"))?;
    if invalid.is_empty() || !invalid.chars().all(|ch| ch.is_ascii_digit()) {
        return None;
    }
    Some(format!(
        "Invalid numeric literal at EOF at line 1, column {} (while parsing '{}')",
        trimmed.chars().count(),
        trimmed
    ))
}

fn relaxed_json_string_literal_error(input: &str) -> Option<String> {
    let trimmed = input.trim();
    if !trimmed.starts_with("{'") {
        return None;
    }
    let closing_quote = trimmed[2..].find('\'')?;
    Some(format!(
        "Invalid string literal; expected \", but got ' at line 1, column {} (while parsing '{}')",
        closing_quote + 4,
        trimmed
    ))
}

/// Bytes outside strings that `preprocess_json_input` acts on: quotes,
/// brackets, the first bytes of `NaN`/`Infinity` literals, and the RS (0x1e)
/// that separates RFC 7464 JSON text sequences (jq's `--seq`).
const PREPASS_BYTES: [bool; 256] = {
    let mut table = [false; 256];
    let bytes = *b"\"[]{}-IiNn\x1e";
    let mut index = 0;
    while index < bytes.len() {
        table[bytes[index] as usize] = true;
        index += 1;
    }
    table
};

fn preprocess_json_input(input: &str) -> Result<PreprocessedJson<'_>, String> {
    let bytes = input.as_bytes();
    let mut out: Option<String> = None;
    let mut replacements = IndexMap::default();
    let mut depth = 0usize;
    let mut index = 0usize;
    let mut copy_from = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut counter = 0usize;

    while index < bytes.len() {
        if in_string {
            if escaped {
                escaped = false;
                index += 1;
                continue;
            }
            // Jump to the next quote or backslash; nothing else in a string matters.
            match bytes[index..]
                .iter()
                .position(|byte| matches!(byte, b'"' | b'\\'))
            {
                Some(offset) => {
                    index += offset;
                    if bytes[index] == b'\\' {
                        escaped = true;
                    } else {
                        in_string = false;
                    }
                    index += 1;
                }
                None => index = bytes.len(),
            }
            continue;
        }
        let ch = bytes[index];
        if !PREPASS_BYTES[usize::from(ch)] {
            index += bytes[index..]
                .iter()
                .position(|byte| PREPASS_BYTES[usize::from(*byte)])
                .unwrap_or(bytes.len() - index);
            continue;
        }

        match ch {
            b'"' => {
                in_string = true;
                index += 1;
                continue;
            }
            b'[' | b'{' => {
                if depth >= MAX_JSON_PARSE_DEPTH {
                    let prefix = &input[..=index];
                    let line = prefix.bytes().filter(|byte| *byte == b'\n').count() + 1;
                    let column = prefix
                        .rsplit('\n')
                        .next()
                        .unwrap_or_default()
                        .chars()
                        .count();
                    return Err(format!(
                        "{JSON_DEPTH_LIMIT_MESSAGE} at line {line}, column {column}"
                    ));
                }
                depth += 1;
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            0x1e => {
                let normalized = out.get_or_insert_with(|| String::with_capacity(input.len()));
                normalized.push_str(&input[copy_from..index]);
                normalized.push(' ');
                index += 1;
                copy_from = index;
                continue;
            }
            _ => {}
        }

        if let Some((token_len, replacement)) = relaxed_json_number_at(bytes, index) {
            let normalized = out.get_or_insert_with(|| String::with_capacity(input.len()));
            normalized.push_str(&input[copy_from..index]);
            let placeholder = format!("__AQ_RELAXED_JSON_NONFINITE_{counter}__");
            counter = counter.saturating_add(1);
            replacements.insert(placeholder.clone(), replacement);
            normalized.push('"');
            normalized.push_str(&placeholder);
            normalized.push('"');
            index += token_len;
            copy_from = index;
            continue;
        }

        index += 1;
    }

    match out {
        Some(mut out) => {
            out.push_str(&input[copy_from..]);
            Ok(PreprocessedJson {
                normalized: Cow::Owned(out),
                replacements,
            })
        }
        None => Ok(PreprocessedJson {
            normalized: Cow::Borrowed(input),
            replacements,
        }),
    }
}

fn relaxed_json_number_at(bytes: &[u8], start: usize) -> Option<(usize, RelaxedJsonNumber)> {
    const TOKENS: [(&[u8], RelaxedJsonNumber); 8] = [
        (b"-Infinity", RelaxedJsonNumber::NegativeInfinity),
        (b"-infinity", RelaxedJsonNumber::NegativeInfinity),
        (b"Infinity", RelaxedJsonNumber::PositiveInfinity),
        (b"infinity", RelaxedJsonNumber::PositiveInfinity),
        (b"-NaN", RelaxedJsonNumber::Nan),
        (b"-nan", RelaxedJsonNumber::Nan),
        (b"NaN", RelaxedJsonNumber::Nan),
        (b"nan", RelaxedJsonNumber::Nan),
    ];

    if !matches!(bytes.get(start), Some(b'-' | b'I' | b'i' | b'N' | b'n')) {
        return None;
    }
    for (token, replacement) in TOKENS {
        if matches_relaxed_json_token(bytes, start, token) {
            return Some((token.len(), replacement));
        }
    }
    None
}

fn matches_relaxed_json_token(bytes: &[u8], start: usize, token: &[u8]) -> bool {
    let end = start.saturating_add(token.len());
    if end > bytes.len() {
        return false;
    }
    if bytes[start..end] != token[..] {
        return false;
    }
    matches!(
        bytes.get(end),
        None | Some(b' ')
            | Some(b'\n')
            | Some(b'\r')
            | Some(b'\t')
            | Some(b',')
            | Some(b']')
            | Some(b'}')
            | Some(b':')
    )
}

/// A JSON document deserialized straight into a `Value`, keeping
/// arbitrary-precision numbers exact.
struct JsonInput(Value);

/// The map key serde_json's `arbitrary_precision` feature uses to hand a
/// number's source text to a visitor.
const SERDE_JSON_NUMBER_TOKEN: &str = "$serde_json::private::Number";

impl<'de> Deserialize<'de> for JsonInput {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_any(JsonValueVisitor { depth: 0 })
            .map(JsonInput)
    }
}

/// Builds a `Value`, failing past `MAX_JSON_PARSE_DEPTH` levels of nesting.
#[derive(Clone, Copy)]
struct JsonValueVisitor {
    depth: usize,
}

/// The error a `JsonValueVisitor` raises at the depth limit. Callers re-run
/// `preprocess_json_input`, which reports the limit with its position.
const JSON_DEPTH_LIMIT_ERROR: &str = "aq: JSON nesting exceeds the depth limit";

impl JsonValueVisitor {
    fn nested<E: serde::de::Error>(self) -> Result<Self, E> {
        if self.depth >= MAX_JSON_PARSE_DEPTH {
            return Err(E::custom(JSON_DEPTH_LIMIT_ERROR));
        }
        Ok(Self {
            depth: self.depth + 1,
        })
    }
}

impl<'de> serde::de::DeserializeSeed<'de> for JsonValueVisitor {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for JsonValueVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        // serde_json reports non-negative integers through `visit_u64`, so a
        // zero arriving here was written `-0`, whose sign jq keeps.
        Ok(if value == 0 {
            Value::Float(-0.0)
        } else {
            Value::Integer(value)
        })
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Value, E> {
        match i64::try_from(value) {
            Ok(value) => Ok(Value::Integer(value)),
            Err(_) => DecimalValue::parse(&value.to_string())
                .map(Value::Decimal)
                .map_err(E::custom),
        }
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut values = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        let nested = self.nested()?;
        while let Some(value) = seq.next_element_seed(nested)? {
            values.push(value);
        }
        Ok(Value::array(values))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let first_key = match map.next_key_seed(JsonKeySeed)? {
            None => return Ok(Value::object(IndexMap::default())),
            Some(JsonKey::Number) => {
                return map.next_value_seed(JsonNumberSeed);
            }
            Some(JsonKey::Field(key)) => key,
        };
        let mut entries = Vec::with_capacity(8);
        let nested = self.nested()?;
        entries.push((first_key, map.next_value_seed(nested)?));
        while let Some(key) = map.next_key::<CompactString>()? {
            entries.push((key, map.next_value_seed(nested)?));
        }
        Ok(Value::object(entries.into_iter().collect()))
    }
}

struct JsonNumberSeed;

impl<'de> serde::de::DeserializeSeed<'de> for JsonNumberSeed {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> serde::de::Visitor<'de> for JsonNumberSeed {
    type Value = Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON number")
    }

    fn visit_str<E: serde::de::Error>(self, raw: &str) -> Result<Value, E> {
        json_number_value(raw).map_err(E::custom)
    }
}

/// A map key, or serde_json's marker for an arbitrary-precision number,
/// recognized without allocating the marker.
enum JsonKey {
    Number,
    Field(CompactString),
}

struct JsonKeySeed;

impl<'de> serde::de::DeserializeSeed<'de> for JsonKeySeed {
    type Value = JsonKey;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<JsonKey, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> serde::de::Visitor<'de> for JsonKeySeed {
    type Value = JsonKey;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an object key")
    }

    fn visit_str<E>(self, value: &str) -> Result<JsonKey, E> {
        Ok(if value == SERDE_JSON_NUMBER_TOKEN {
            JsonKey::Number
        } else {
            JsonKey::Field(CompactString::new(value))
        })
    }

    fn visit_string<E>(self, value: String) -> Result<JsonKey, E> {
        Ok(if value == SERDE_JSON_NUMBER_TOKEN {
            JsonKey::Number
        } else {
            JsonKey::Field(CompactString::from(value))
        })
    }
}

/// A number serde_json could not fit in an `i64`/`u64`. Non-integral plain
/// decimals whose double prints back as the same text become a `Float`, which
/// behaves identically without keeping the text. Everything else, including
/// `1.0`, keeps its exact text.
fn json_number_value(raw: &str) -> Result<Value, AqError> {
    let bytes = raw.as_bytes();
    let has_exp = bytes.iter().any(|&b| b == b'e' || b == b'E');
    let has_dot = bytes.contains(&b'.');
    if !has_dot && !has_exp {
        if let Ok(integer) = raw.parse::<i64>() {
            return Ok(Value::Integer(integer));
        }
    } else if !has_exp {
        if let Ok(float) = raw.parse::<f64>() {
            if float.is_finite() && float.fract() != 0.0 && float_renders_as(float, raw) {
                return Ok(Value::Float(float));
            }
        }
    }
    Ok(Value::Decimal(DecimalValue::parse(raw)?))
}

/// Whether JSON output prints `value` as exactly `text`.
fn float_renders_as(value: f64, text: &str) -> bool {
    let mut buffer = [0u8; 32];
    let written = write_finite_float(value, &mut buffer);
    &buffer[..written] == text.as_bytes()
}

/// Renders a JSON parse error; errors raised while building values carry no
/// source position, matching how they read before values were built inline.
fn json_error_message(error: serde_json::Error) -> String {
    let rendered = error.to_string();
    if error.is_data() {
        let position = format!(" at line {} column {}", error.line(), error.column());
        if let Some(message) = rendered.strip_suffix(&position) {
            return message.to_string();
        }
    }
    rendered
}

/// Turns the placeholder strings `preprocess_json_input` substituted for
/// `NaN`/`Infinity` literals back into numbers.
fn restore_relaxed_numbers(value: &mut Value, replacements: &IndexMap<String, RelaxedJsonNumber>) {
    if replacements.is_empty() {
        return;
    }
    let mut pending = vec![value];
    while let Some(value) = pending.pop() {
        match value {
            Value::String(text) => {
                if let Some(replacement) = replacements.get(text.as_str()) {
                    *value = match replacement {
                        RelaxedJsonNumber::Nan => Value::Float(f64::NAN),
                        RelaxedJsonNumber::PositiveInfinity => Value::Float(f64::MAX),
                        RelaxedJsonNumber::NegativeInfinity => Value::Float(-f64::MAX),
                    };
                }
            }
            Value::Array(values) => pending.extend(Arc::make_mut(values).iter_mut()),
            Value::Object(fields) => pending.extend(Arc::make_mut(fields).values_mut()),
            _ => {}
        }
    }
}

impl Value {
    #[inline]
    fn is_container(&self) -> bool {
        matches!(self, Value::Array(_) | Value::Object(_) | Value::Tagged(_))
    }

    pub fn array(values: Vec<Value>) -> Self {
        Value::Array(Arc::new(ValueVec(values)))
    }

    pub fn object(fields: ObjectMap) -> Self {
        Value::Object(Arc::new(ValueMap(fields)))
    }

    pub fn tagged(tag: impl Into<String>, value: Value) -> Self {
        Value::Tagged(Box::new(TaggedValue {
            tag: tag.into(),
            value,
        }))
    }

    pub fn yaml_tag(&self) -> Option<&str> {
        match self {
            Value::Tagged(tagged) => Some(tagged.tag.as_str()),
            _ => None,
        }
    }

    pub fn untagged(&self) -> &Self {
        let mut current = self;
        while let Value::Tagged(tagged) = current {
            current = &tagged.value;
        }
        current
    }

    pub fn without_yaml_tag(&self) -> Self {
        self.untagged().clone()
    }

    pub fn with_yaml_tag(&self, tag: impl Into<String>) -> Self {
        Value::tagged(tag, self.without_yaml_tag())
    }

    pub fn retagged_like(&self, value: Value) -> Self {
        match self {
            Value::Tagged(tagged) => {
                Value::tagged(tagged.tag.clone(), tagged.value.retagged_like(value))
            }
            _ => value,
        }
    }

    pub fn merged_with(&self, right: &Value, deep: bool) -> Self {
        if let Value::Tagged(tagged) = self {
            return self.retagged_like(tagged.value.merged_with(right, deep));
        }

        match (self, right) {
            (Value::Object(left_fields), Value::Object(right_fields)) => {
                let mut merged = IndexMap::clone(left_fields);
                for (key, right_value) in right_fields.iter() {
                    let merged_value = if deep {
                        match merged.get(key) {
                            Some(left_value) => left_value.merged_with(right_value, true),
                            None => right_value.clone(),
                        }
                    } else {
                        right_value.clone()
                    };
                    merged.insert(key.clone(), merged_value);
                }
                Value::object(merged)
            }
            _ => right.clone(),
        }
    }

    pub fn drop_nulls(&self, recursive: bool) -> Self {
        if let Value::Tagged(tagged) = self {
            return self.retagged_like(tagged.value.drop_nulls(recursive));
        }

        match self {
            Value::Object(fields) => {
                let mut out = new_object_map(fields.len());
                for (key, field_value) in fields.iter() {
                    let field_value = if recursive {
                        field_value.drop_nulls(true)
                    } else {
                        field_value.clone()
                    };
                    if field_value != Value::Null {
                        out.insert(key.clone(), field_value);
                    }
                }
                Value::object(out)
            }
            Value::Array(values) => {
                let mut out = Vec::with_capacity(values.len());
                for value in values.iter() {
                    let value = if recursive {
                        value.drop_nulls(true)
                    } else {
                        value.clone()
                    };
                    if value != Value::Null {
                        out.push(value);
                    }
                }
                Value::array(out)
            }
            _ => self.clone(),
        }
    }

    pub fn sort_object_keys(&self, recursive: bool) -> Self {
        if let Value::Tagged(tagged) = self {
            return self.retagged_like(tagged.value.sort_object_keys(recursive));
        }

        match self {
            Value::Object(fields) => {
                let mut pairs = fields.iter().collect::<Vec<_>>();
                pairs.sort_by_key(|(key, _)| *key);
                let mut sorted = new_object_map(pairs.len());
                for (key, value) in pairs {
                    let value = if recursive {
                        value.sort_object_keys(true)
                    } else {
                        value.clone()
                    };
                    sorted.insert(key.clone(), value);
                }
                Value::object(sorted)
            }
            Value::Array(values) if recursive => Value::array(
                values
                    .iter()
                    .map(|value| value.sort_object_keys(true))
                    .collect(),
            ),
            _ => self.clone(),
        }
    }

    pub fn rendered_string(&self) -> Option<String> {
        match self {
            Value::String(value) => Some(value.clone()),
            Value::DateTime(value) => {
                Some(value.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
            }
            Value::Date(value) => Some(value.to_string()),
            Value::Tagged(tagged) => tagged.value.rendered_string(),
            _ => None,
        }
    }

    pub(crate) fn scalar_json_text(&self) -> Option<Result<String, AqError>> {
        match self.untagged() {
            Value::Null => Some(Ok("null".to_string())),
            Value::Bool(value) => Some(Ok(if *value { "true" } else { "false" }.to_string())),
            Value::Integer(value) => Some(Ok(value.to_string())),
            Value::Decimal(value) => Some(Ok(value.rendered().to_string())),
            Value::Float(value) => Some(Ok(render_json_float(*value))),
            Value::String(value) => Some(Ok(json_string(value))),
            Value::DateTime(_) | Value::Date(_) => {
                let rendered = match self.rendered_string() {
                    Some(rendered) => rendered,
                    None => {
                        return Some(Err(AqError::message(
                            "failed to render string-like value".to_string(),
                        )));
                    }
                };
                Some(Ok(json_string(&rendered)))
            }
            Value::Bytes(_) | Value::Array(_) | Value::Object(_) => None,
            Value::Tagged(tagged) => tagged.value.scalar_json_text(),
        }
    }

    pub fn to_json_text(&self) -> Result<String, AqError> {
        if let Some(rendered) = self.scalar_json_text() {
            return rendered;
        }
        if let Some(depth) = Self::singleton_empty_array_chain_depth(self) {
            return Ok(Self::render_singleton_empty_array_chain(depth, 0));
        }
        Self::render_json_text(self, 0)
    }

    fn render_json_text(value: &Value, indent: usize) -> Result<String, AqError> {
        let mut out = String::with_capacity(128);
        Self::append_json_text(value, indent, &mut out)?;
        Ok(out)
    }

    fn render_singleton_empty_array_chain(depth: usize, indent: usize) -> String {
        let mut out = String::with_capacity(depth.saturating_mul(2).saturating_add(32));
        for current_depth in 0..depth {
            if indent + current_depth > MAX_JSON_PRINT_DEPTH {
                out.push_str(JSON_SKIP_MARKER);
                for _ in current_depth..depth {
                    out.push(']');
                }
                return out;
            }
            out.push('[');
        }
        if indent + depth > MAX_JSON_PRINT_DEPTH {
            out.push_str(JSON_SKIP_MARKER);
        } else {
            out.push_str("[]");
        }
        for _ in 0..depth {
            out.push(']');
        }
        out
    }

    fn append_json_text(value: &Value, indent: usize, out: &mut String) -> Result<(), AqError> {
        if indent > MAX_JSON_PRINT_DEPTH {
            out.push_str(JSON_SKIP_MARKER);
            return Ok(());
        }

        match value.untagged() {
            Value::Null => out.push_str("null"),
            Value::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
            Value::Integer(value) => push_i64(out, *value),
            Value::Decimal(value) => out.push_str(value.rendered()),
            Value::Float(value) => push_json_float(out, *value),
            Value::String(value) => push_json_string(out, value),
            Value::Array(values) => {
                if Self::append_singleton_array_chain_json_text(value, indent, out)? {
                    return Ok(());
                }
                out.push('[');
                for (index, value) in values.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    Self::append_json_text(value, indent + 1, out)?;
                }
                out.push(']');
            }
            Value::Object(values) => {
                out.push('{');
                for (index, (key, value)) in values.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    push_json_string(out, key);
                    out.push(':');
                    Self::append_json_text(value, indent + 1, out)?;
                }
                out.push('}');
            }
            Value::Bytes(_) => {
                out.push_str(&serde_json::to_string(&value.to_json()?).map_err(|error| {
                    AqError::message(format!("failed to render JSON bytes: {error}"))
                })?)
            }
            Value::DateTime(_) | Value::Date(_) => {
                let rendered = value.rendered_string().ok_or_else(|| {
                    AqError::message("failed to render string-like value".to_string())
                })?;
                push_json_string(out, &rendered);
            }
            Value::Tagged(tagged) => Self::append_json_text(&tagged.value, indent, out)?,
        }

        Ok(())
    }

    fn append_singleton_array_chain_json_text(
        value: &Value,
        indent: usize,
        out: &mut String,
    ) -> Result<bool, AqError> {
        if let Some(depth) = Self::singleton_empty_array_chain_depth(value) {
            out.push_str(&Self::render_singleton_empty_array_chain(depth, indent));
            return Ok(true);
        }

        let mut depth = 0usize;
        let mut current = value;

        while let Value::Array(values) = current.untagged() {
            if values.len() != 1 {
                break;
            }
            if indent + depth > MAX_JSON_PRINT_DEPTH {
                out.push_str(JSON_SKIP_MARKER);
                for _ in 0..depth {
                    out.push(']');
                }
                return Ok(true);
            }
            out.push('[');
            depth += 1;
            current = &values[0];
        }

        if depth == 0 {
            return Ok(false);
        }

        if indent + depth > MAX_JSON_PRINT_DEPTH {
            out.push_str(JSON_SKIP_MARKER);
        } else {
            Self::append_json_text(current, indent + depth, out)?;
        }
        for _ in 0..depth {
            out.push(']');
        }
        Ok(true)
    }

    fn singleton_empty_array_chain_depth(value: &Value) -> Option<usize> {
        let mut depth = 0usize;
        let mut current = value;
        while let Value::Array(values) = current.untagged() {
            if values.is_empty() {
                return Some(depth);
            }
            if values.len() != 1 {
                return None;
            }
            depth += 1;
            current = &values[0];
        }
        None
    }

    pub fn from_json(value: serde_json::Value) -> Result<Self, AqError> {
        Ok(match value {
            serde_json::Value::Null => Value::Null,
            serde_json::Value::Bool(value) => Value::Bool(value),
            serde_json::Value::Number(value) => {
                if let Some(integer) = value.as_i64() {
                    Value::Integer(integer)
                } else {
                    Value::Decimal(DecimalValue::parse(&value.to_string())?)
                }
            }
            serde_json::Value::String(value) => Value::String(value),
            serde_json::Value::Array(values) => {
                let mut out = Vec::with_capacity(values.len());
                for value in values {
                    out.push(Value::from_json(value)?);
                }
                Value::array(out)
            }
            serde_json::Value::Object(values) => {
                let mut out = new_object_map(values.len());
                for (key, value) in values {
                    out.insert(CompactString::from(key), Value::from_json(value)?);
                }
                Value::object(out)
            }
        })
    }

    pub fn from_yaml_str(input: &str) -> Result<Vec<Self>, AqError> {
        parse_yaml_documents_granit(input)
    }

    pub fn from_toml_str(input: &str) -> Result<Self, AqError> {
        if let Some(value) = parse_toml_direct(input) {
            return Ok(value);
        }
        let deserializer =
            toml::Deserializer::parse(input).map_err(|error| AqError::ParseInput {
                format: "toml",
                message: error.to_string(),
            })?;
        serde::de::DeserializeSeed::deserialize(TomlValueVisitor, deserializer).map_err(|error| {
            AqError::ParseInput {
                format: "toml",
                message: error.to_string(),
            }
        })
    }

    pub fn to_json(&self) -> Result<serde_json::Value, AqError> {
        Ok(match self {
            Value::Null => serde_json::Value::Null,
            Value::Bool(value) => serde_json::Value::Bool(*value),
            Value::Integer(value) => serde_json::Value::Number((*value).into()),
            // Parsing "-0" as a `Number` would drop the sign.
            Value::Float(value) if *value == 0.0 && value.is_sign_negative() => {
                serde_json::Value::Number(serde_json::Number::from_string_unchecked("-0".into()))
            }
            // The rendered text is already a valid JSON number; parsing it
            // would lowercase `1E-7` and turn `-0` into `0`.
            Value::Decimal(value) => serde_json::Value::Number(
                serde_json::Number::from_string_unchecked(value.rendered().to_string()),
            ),
            Value::Float(value) if value.is_nan() => serde_json::Value::Null,
            Value::Float(value) => serde_json::Value::Number(
                render_json_float(*value)
                    .parse::<serde_json::Number>()
                    .map_err(|error| {
                        AqError::message(format!("failed to render JSON float `{value}`: {error}"))
                    })?,
            ),
            Value::String(value) => serde_json::Value::String(value.clone()),
            Value::Array(values) => {
                let mut out = Vec::with_capacity(values.len());
                for value in values.iter() {
                    out.push(value.to_json()?);
                }
                serde_json::Value::Array(out)
            }
            Value::Object(values) => {
                let mut out = serde_json::Map::with_capacity(values.len());
                for (key, value) in values.iter() {
                    out.insert(key.to_string(), value.to_json()?);
                }
                serde_json::Value::Object(out)
            }
            Value::Bytes(value) => serde_json::json!(value),
            Value::DateTime(_) | Value::Date(_) => serde_json::Value::String(
                self.rendered_string()
                    .ok_or_else(|| AqError::message("failed to render string-like value"))?,
            ),
            Value::Tagged(tagged) => tagged.value.to_json()?,
        })
    }

    pub fn to_toml(&self) -> Result<toml::Value, AqError> {
        Ok(match self {
            Value::Null => {
                return Err(AqError::UnsupportedOutputFormat(
                    "toml does not support null values".to_string(),
                ));
            }
            Value::Bool(value) => toml::Value::Boolean(*value),
            Value::Integer(value) => toml::Value::Integer(*value),
            Value::Decimal(value) => {
                if let Some(value) = value.as_i64_exact() {
                    toml::Value::Integer(value)
                } else {
                    let value = value.rendered().parse::<f64>().map_err(|error| {
                        AqError::UnsupportedOutputFormat(format!(
                            "failed to render TOML decimal value `{}`: {error}",
                            value.rendered()
                        ))
                    })?;
                    if !value.is_finite() {
                        return Err(AqError::UnsupportedOutputFormat(
                            "toml cannot represent arbitrary-precision decimals outside f64 range"
                                .to_string(),
                        ));
                    }
                    toml::Value::Float(value)
                }
            }
            Value::Float(value) => toml::Value::Float(*value),
            Value::String(value) => toml::Value::String(value.clone()),
            Value::Array(values) => {
                let mut out = Vec::with_capacity(values.len());
                for value in values.iter() {
                    out.push(value.to_toml()?);
                }
                toml::Value::Array(out)
            }
            Value::Object(values) => {
                let mut out = toml::map::Map::new();
                for (key, value) in values.iter() {
                    out.insert(key.to_string(), value.to_toml()?);
                }
                toml::Value::Table(out)
            }
            Value::Bytes(_) => {
                return Err(AqError::UnsupportedOutputFormat(
                    "toml does not support raw byte values".to_string(),
                ));
            }
            Value::DateTime(_) | Value::Date(_) => {
                let rendered = self
                    .rendered_string()
                    .ok_or_else(|| AqError::message("failed to render string-like value"))?;
                let datetime = rendered.parse::<toml::value::Datetime>().map_err(|error| {
                    AqError::UnsupportedOutputFormat(format!(
                        "failed to render TOML datetime value: {error}"
                    ))
                })?;
                toml::Value::Datetime(datetime)
            }
            Value::Tagged(tagged) if tagged.tag == TOML_LOCAL_DATETIME_TAG => {
                match tagged
                    .value
                    .rendered_string()
                    .map(|raw| raw.parse::<toml::value::Datetime>())
                {
                    Some(Ok(datetime)) => toml::Value::Datetime(datetime),
                    _ => tagged.value.to_toml()?,
                }
            }
            Value::Tagged(tagged) => tagged.value.to_toml()?,
        })
    }

    fn from_toml_datetime(value: toml::value::Datetime) -> Result<Self, AqError> {
        let raw = value.to_string();
        if value.date.is_some() && value.time.is_none() && value.offset.is_none() {
            let date = parse_date_string(&raw)
                .ok_or_else(|| AqError::message(format!("failed to parse TOML date `{raw}`")))?;
            return Ok(Value::Date(date));
        }

        if value.date.is_some() && value.time.is_some() && value.offset.is_some() {
            let datetime = parse_rfc3339_datetime(&raw).map_err(|error| {
                AqError::message(format!("failed to parse TOML datetime `{raw}`: {error}"))
            })?;
            return Ok(Value::DateTime(datetime));
        }

        Ok(Value::tagged(TOML_LOCAL_DATETIME_TAG, Value::String(raw)))
    }
}

fn yaml_parse_err(message: impl Into<String>) -> AqError {
    AqError::ParseInput {
        format: "yaml",
        message: message.into(),
    }
}

fn format_yaml_custom_tag(tag: &granit_parser::Tag) -> String {
    let (handle, suffix) = tag.parts();
    if handle.starts_with('!') {
        let mut out = String::with_capacity(handle.len() + suffix.len());
        out.push_str(handle);
        out.push_str(suffix);
        out
    } else {
        let mut out = String::with_capacity(1 + handle.len() + suffix.len());
        out.push('!');
        out.push_str(handle);
        out.push_str(suffix);
        out
    }
}

fn yaml_f64_to_value(value: f64) -> Result<Value, AqError> {
    if !value.is_finite() || value.fract() != 0.0 {
        return Ok(Value::Float(value));
    }
    let mut buffer = [0u8; 32];
    let written = write_finite_float(value, &mut buffer);
    let rendered = std::str::from_utf8(&buffer[..written]).unwrap_or("0");
    DecimalValue::parse(rendered)
        .map(Value::Decimal)
        .map_err(|error| yaml_parse_err(error.to_string()))
}

fn is_yaml_core_float(s: &str) -> bool {
    let bytes = s.as_bytes();
    let mut i = 0;
    if matches!(bytes.get(i), Some(b'+' | b'-')) {
        i += 1;
    }
    if i >= bytes.len() {
        return false;
    }
    let mut has_dot = false;
    let mut has_exp = false;
    if bytes[i] == b'.' {
        has_dot = true;
        i += 1;
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return false;
        }
    } else if bytes[i].is_ascii_digit() {
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if bytes.get(i) == Some(&b'.') {
            has_dot = true;
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
        }
    } else {
        return false;
    }
    if matches!(bytes.get(i), Some(b'e' | b'E')) {
        has_exp = true;
        i += 1;
        if matches!(bytes.get(i), Some(b'+' | b'-')) {
            i += 1;
        }
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return false;
        }
    }
    i == bytes.len() && (has_dot || has_exp)
}

fn parse_yaml_int(s: &str) -> Option<Result<Value, AqError>> {
    let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    if rest.is_empty() {
        return None;
    }
    if let Some(hex) = rest.strip_prefix("0x") {
        if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        if let Ok(u) = u64::from_str_radix(hex, 16) {
            if neg {
                if u == (i64::MAX as u64) + 1 {
                    return Some(Ok(Value::Integer(i64::MIN)));
                }
                if let Ok(i) = i64::try_from(u) {
                    return Some(Ok(Value::Integer(-i)));
                }
                let mut buf = itoa::Buffer::new();
                let rendered = format!("-{}", buf.format(u));
                return Some(
                    DecimalValue::parse(&rendered)
                        .map(Value::Decimal)
                        .map_err(|e| yaml_parse_err(e.to_string())),
                );
            }
            return match i64::try_from(u) {
                Ok(i) => Some(Ok(Value::Integer(i))),
                Err(_) => {
                    let mut buf = itoa::Buffer::new();
                    Some(
                        DecimalValue::parse(buf.format(u))
                            .map(Value::Decimal)
                            .map_err(|e| yaml_parse_err(e.to_string())),
                    )
                }
            };
        }
        return None;
    }
    if let Some(oct) = rest.strip_prefix("0o") {
        if oct.is_empty() || !oct.bytes().all(|b| matches!(b, b'0'..=b'7')) {
            return None;
        }
        if let Ok(u) = u64::from_str_radix(oct, 8) {
            if neg {
                if u == (i64::MAX as u64) + 1 {
                    return Some(Ok(Value::Integer(i64::MIN)));
                }
                if let Ok(i) = i64::try_from(u) {
                    return Some(Ok(Value::Integer(-i)));
                }
                let mut buf = itoa::Buffer::new();
                let rendered = format!("-{}", buf.format(u));
                return Some(
                    DecimalValue::parse(&rendered)
                        .map(Value::Decimal)
                        .map_err(|e| yaml_parse_err(e.to_string())),
                );
            }
            return match i64::try_from(u) {
                Ok(i) => Some(Ok(Value::Integer(i))),
                Err(_) => {
                    let mut buf = itoa::Buffer::new();
                    Some(
                        DecimalValue::parse(buf.format(u))
                            .map(Value::Decimal)
                            .map_err(|e| yaml_parse_err(e.to_string())),
                    )
                }
            };
        }
        return None;
    }
    if !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if let Ok(i) = s.parse::<i64>() {
        return Some(Ok(Value::Integer(i)));
    }
    if !neg {
        if let Ok(u) = rest.parse::<u64>() {
            let mut buf = itoa::Buffer::new();
            return Some(
                DecimalValue::parse(buf.format(u))
                    .map(Value::Decimal)
                    .map_err(|e| yaml_parse_err(e.to_string())),
            );
        }
    }
    None
}

fn parse_yaml_float(s: &str) -> Option<Result<Value, AqError>> {
    match s {
        ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" => {
            return Some(Ok(Value::Float(f64::INFINITY)));
        }
        "-.inf" | "-.Inf" | "-.INF" => return Some(Ok(Value::Float(f64::NEG_INFINITY))),
        ".nan" | ".NaN" | ".NAN" => return Some(Ok(Value::Float(f64::NAN))),
        _ => {}
    }
    if !is_yaml_core_float(s) {
        return None;
    }
    s.parse::<f64>().ok().map(yaml_f64_to_value)
}

fn parse_yaml_plain_scalar(text: std::borrow::Cow<'_, str>) -> Result<Value, AqError> {
    if text.is_empty() {
        return Ok(Value::Null);
    }
    let first = text.as_bytes()[0];
    match first {
        b'~' if text.as_ref() == "~" => Ok(Value::Null),
        b'n' | b'N' if matches!(text.as_ref(), "null" | "Null" | "NULL") => Ok(Value::Null),
        b't' | b'T' if matches!(text.as_ref(), "true" | "True" | "TRUE") => Ok(Value::Bool(true)),
        b'f' | b'F' if matches!(text.as_ref(), "false" | "False" | "FALSE") => {
            Ok(Value::Bool(false))
        }
        b'0'..=b'9' | b'+' | b'-' | b'.' => {
            if let Some(parsed) = parse_yaml_int(text.as_ref()) {
                return parsed;
            }
            if let Some(parsed) = parse_yaml_float(text.as_ref()) {
                return parsed;
            }
            Ok(Value::String(text.into_owned()))
        }
        _ => Ok(Value::String(text.into_owned())),
    }
}

fn resolve_yaml_scalar(
    text: std::borrow::Cow<'_, str>,
    style: granit_parser::ScalarStyle,
    tag: Option<&granit_parser::Tag>,
) -> Result<Value, AqError> {
    if let Some(tag) = tag {
        if tag.handle() == "!" && tag.suffix().is_empty() {
            return Ok(Value::String(text.into_owned()));
        }
        if let Some(core) = tag.core_suffix() {
            return match core {
                "str" => Ok(Value::String(text.into_owned())),
                "null" => {
                    if text.is_empty() || matches!(text.as_ref(), "~" | "null" | "Null" | "NULL") {
                        Ok(Value::Null)
                    } else {
                        Err(yaml_parse_err(format!("invalid !!null scalar `{text}`")))
                    }
                }
                "bool" => match text.as_ref() {
                    "true" | "True" | "TRUE" => Ok(Value::Bool(true)),
                    "false" | "False" | "FALSE" => Ok(Value::Bool(false)),
                    _ => Err(yaml_parse_err(format!("invalid !!bool scalar `{text}`"))),
                },
                "int" => parse_yaml_int(text.as_ref()).unwrap_or_else(|| {
                    Err(yaml_parse_err(format!("invalid !!int scalar `{text}`")))
                }),
                "float" => {
                    if let Some(parsed) = parse_yaml_float(text.as_ref()) {
                        parsed
                    } else if let Ok(v) = text.as_ref().parse::<f64>() {
                        yaml_f64_to_value(v)
                    } else {
                        Err(yaml_parse_err(format!("invalid !!float scalar `{text}`")))
                    }
                }
                other => Err(yaml_parse_err(format!(
                    "unexpected !!{other} tag on YAML scalar"
                ))),
            };
        }
        let inner = if style == granit_parser::ScalarStyle::Plain {
            parse_yaml_plain_scalar(text)?
        } else {
            Value::String(text.into_owned())
        };
        return Ok(Value::tagged(format_yaml_custom_tag(tag), inner));
    }

    if style == granit_parser::ScalarStyle::Plain {
        parse_yaml_plain_scalar(text)
    } else {
        Ok(Value::String(text.into_owned()))
    }
}

pub(crate) fn looks_like_yaml_core_number(s: &str) -> bool {
    if matches!(
        s,
        ".inf"
            | ".Inf"
            | ".INF"
            | "+.inf"
            | "+.Inf"
            | "+.INF"
            | "-.inf"
            | "-.Inf"
            | "-.INF"
            | ".nan"
            | ".NaN"
            | ".NAN"
    ) {
        return true;
    }
    let rest = s
        .strip_prefix('-')
        .or_else(|| s.strip_prefix('+'))
        .unwrap_or(s);
    if rest.is_empty() {
        return false;
    }
    if let Some(hex) = rest.strip_prefix("0x") {
        return !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit());
    }
    if let Some(oct) = rest.strip_prefix("0o") {
        return !oct.is_empty() && oct.bytes().all(|b| matches!(b, b'0'..=b'7'));
    }
    if rest.bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    is_yaml_core_float(s)
}

fn yaml_value_to_key(value: &Value) -> Result<CompactString, AqError> {
    match value {
        Value::Null => Ok(CompactString::const_new("null")),
        Value::Bool(v) => Ok(CompactString::const_new(if *v { "true" } else { "false" })),
        Value::Integer(v) => {
            let mut buf = itoa::Buffer::new();
            Ok(CompactString::new(buf.format(*v)))
        }
        Value::Decimal(v) => Ok(CompactString::new(v.rendered())),
        Value::Float(v) => {
            if v.is_nan() {
                Ok(CompactString::const_new(".nan"))
            } else if v.is_infinite() {
                Ok(CompactString::const_new(if v.is_sign_negative() {
                    "-.inf"
                } else {
                    ".inf"
                }))
            } else {
                let mut buf = zmij::Buffer::new();
                Ok(CompactString::new(buf.format_finite(*v)))
            }
        }
        Value::String(v) => Ok(CompactString::new(v)),
        Value::Tagged(tagged) => yaml_value_to_key(&tagged.value),
        Value::Array(_)
        | Value::Object(_)
        | Value::Bytes(_)
        | Value::DateTime(_)
        | Value::Date(_) => Err(yaml_parse_err(
            "YAML mappings with sequence or mapping keys are not supported",
        )),
    }
}

fn yaml_scalar_to_key(
    text: std::borrow::Cow<'_, str>,
    style: granit_parser::ScalarStyle,
    tag: Option<&granit_parser::Tag>,
) -> Result<CompactString, AqError> {
    if tag.is_none() {
        if style != granit_parser::ScalarStyle::Plain {
            return Ok(CompactString::new(text.as_ref()));
        }
        if text.is_empty() {
            return Ok(CompactString::const_new("null"));
        }
        let first = text.as_bytes()[0];
        if !matches!(
            first,
            b'~' | b'n' | b'N' | b't' | b'T' | b'f' | b'F' | b'0'..=b'9' | b'+' | b'-' | b'.'
        ) {
            return Ok(CompactString::new(text.as_ref()));
        }
        let value = parse_yaml_plain_scalar(text)?;
        return yaml_value_to_key(&value);
    }
    let value = resolve_yaml_scalar(text, style, tag)?;
    yaml_value_to_key(&value)
}

enum YamlFrame {
    Seq {
        values: Vec<Value>,
        anchor: usize,
        tag: Option<String>,
    },
    Map {
        entries: ObjectMap,
        pending_key: Option<CompactString>,
        anchor: usize,
        tag: Option<String>,
    },
}

fn extract_yaml_collection_tag(
    tag: Option<&granit_parser::Tag>,
    expected_core: &str,
) -> Result<Option<String>, AqError> {
    let Some(tag) = tag else {
        return Ok(None);
    };
    if tag.handle() == "!" && tag.suffix().is_empty() {
        return Ok(None);
    }
    if let Some(core) = tag.core_suffix() {
        if core == expected_core {
            return Ok(None);
        }
        return Err(yaml_parse_err(format!(
            "unexpected !!{core} tag on YAML {expected_core}"
        )));
    }
    Ok(Some(format_yaml_custom_tag(tag)))
}

fn attach_yaml_value(
    frames: &mut [YamlFrame],
    doc_value: &mut Option<Value>,
    value: Value,
) -> Result<(), AqError> {
    match frames.last_mut() {
        Some(YamlFrame::Seq { values, .. }) => {
            values.push(value);
            Ok(())
        }
        Some(YamlFrame::Map {
            entries,
            pending_key,
            ..
        }) => {
            let key = pending_key
                .take()
                .ok_or_else(|| yaml_parse_err("unexpected value in YAML mapping"))?;
            if entries.insert(key, value).is_some() {
                return Err(yaml_parse_err("duplicate entry in YAML mapping"));
            }
            Ok(())
        }
        None => {
            *doc_value = Some(value);
            Ok(())
        }
    }
}

const PARALLEL_YAML_MIN_BYTES: usize = 1024 * 1024;

fn find_yaml_seq_chunks(input: &str, workers: usize) -> Option<Vec<&str>> {
    let bytes = input.as_bytes();
    // Skip leading blank/comment lines to check if this is a column-0 block sequence.
    let mut pos = 0;
    while pos < bytes.len() {
        let line_end = memchr::memchr(b'\n', &bytes[pos..]).map_or(bytes.len(), |r| pos + r);
        let line = &bytes[pos..line_end];
        let trimmed_start = line
            .iter()
            .position(|&b| !matches!(b, b' ' | b'\t' | b'\r'))
            .unwrap_or(line.len());
        if trimmed_start == line.len() || line[trimmed_start] == b'#' {
            pos = (line_end + 1).min(bytes.len());
            continue;
        }
        if trimmed_start != 0
            || !line.starts_with(b"- ")
                && !(line.len() == 1 && line[0] == b'-')
                && !(line.len() == 2 && line == b"-\r")
        {
            return None;
        }
        break;
    }

    // Reject if any column-0 document marker (`---` or `...`) or directive (`%`) exists.
    let mut scan = 0;
    while scan < bytes.len() {
        let b = bytes[scan];
        if b == b'%'
            || ((bytes[scan..].starts_with(b"---") || bytes[scan..].starts_with(b"..."))
                && matches!(
                    bytes.get(scan + 3),
                    None | Some(b' ' | b'\t' | b'\n' | b'\r')
                ))
        {
            return None;
        }
        match memchr::memchr(b'\n', &bytes[scan..]) {
            Some(rel) => scan += rel + 1,
            None => break,
        }
    }

    let step = (bytes.len() / workers).max(64 * 1024);
    let mut chunks = Vec::with_capacity(workers);
    let mut start = 0;
    while start < bytes.len() {
        let target = start.saturating_add(step);
        if target >= bytes.len() {
            chunks.push(&input[start..]);
            break;
        }
        // Advance to the next column-0 "\n- " boundary at or after `target`.
        let mut cursor = target;
        let mut split_at = None;
        while cursor < bytes.len() {
            let Some(rel) = memchr::memchr(b'\n', &bytes[cursor..]) else {
                break;
            };
            let next_line = cursor + rel + 1;
            if next_line < bytes.len()
                && bytes[next_line] == b'-'
                && matches!(bytes.get(next_line + 1), Some(b' ' | b'\n' | b'\r') | None)
            {
                split_at = Some(next_line);
                break;
            }
            cursor = next_line;
        }
        match split_at {
            Some(end) => {
                chunks.push(&input[start..end]);
                start = end;
            }
            None => {
                chunks.push(&input[start..]);
                break;
            }
        }
    }
    (chunks.len() > 1).then_some(chunks)
}

fn find_yaml_multidoc_chunks(input: &str, workers: usize) -> Option<Vec<&str>> {
    let bytes = input.as_bytes();
    if bytes.starts_with(b"%") {
        return None;
    }
    let step = (bytes.len() / workers).max(64 * 1024);
    let mut chunks = Vec::with_capacity(workers);
    let mut start = 0;
    while start < bytes.len() {
        let target = start.saturating_add(step);
        if target >= bytes.len() {
            chunks.push(&input[start..]);
            break;
        }
        let mut cursor = target;
        let mut split_at = None;
        while cursor < bytes.len() {
            let Some(rel) = memchr::memchr(b'\n', &bytes[cursor..]) else {
                break;
            };
            let next_line = cursor + rel + 1;
            if next_line < bytes.len() && bytes[next_line] == b'%' {
                return None;
            }
            if bytes[next_line..].starts_with(b"---")
                && matches!(
                    bytes.get(next_line + 3),
                    None | Some(b' ' | b'\t' | b'\n' | b'\r')
                )
            {
                split_at = Some(next_line);
                break;
            }
            cursor = next_line;
        }
        match split_at {
            Some(end) => {
                chunks.push(&input[start..end]);
                start = end;
            }
            None => {
                chunks.push(&input[start..]);
                break;
            }
        }
    }
    (chunks.len() > 1).then_some(chunks)
}

fn try_parse_yaml_parallel(input: &str) -> Option<Vec<Value>> {
    let bytes = input.as_bytes();
    if bytes.len() < PARALLEL_YAML_MIN_BYTES {
        return None;
    }
    let workers = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
        .min(16);
    if workers <= 1 {
        return None;
    }
    // Anchors/aliases can link across arbitrary lines; stay sequential if any appear.
    if memchr::memchr2(b'&', b'*', bytes).is_some() {
        return None;
    }

    if let Some(chunks) = find_yaml_seq_chunks(input, workers) {
        let parsed: Vec<Result<Vec<Value>, AqError>> = std::thread::scope(|scope| {
            let handles: Vec<_> = chunks
                .into_iter()
                .map(|chunk| scope.spawn(move || parse_yaml_documents_granit_sequential(chunk)))
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("yaml worker thread should not panic"))
                .collect()
        });
        let mut total_items = 0usize;
        let mut arrays = Vec::with_capacity(parsed.len());
        for res in parsed {
            let mut docs = res.ok()?;
            if docs.len() != 1 {
                return None;
            }
            let Value::Array(arr) = docs.pop()? else {
                return None;
            };
            let mut vv = Arc::try_unwrap(arr).ok()?;
            let vec = std::mem::take(&mut vv.0);
            total_items += vec.len();
            arrays.push(vec);
        }
        let mut merged = Vec::with_capacity(total_items);
        for mut vec in arrays {
            merged.append(&mut vec);
        }
        return Some(vec![Value::array(merged)]);
    }

    if let Some(chunks) = find_yaml_multidoc_chunks(input, workers) {
        let parsed: Vec<Result<Vec<Value>, AqError>> = std::thread::scope(|scope| {
            let handles: Vec<_> = chunks
                .into_iter()
                .map(|chunk| scope.spawn(move || parse_yaml_documents_granit_sequential(chunk)))
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("yaml worker thread should not panic"))
                .collect()
        });
        let mut merged = Vec::new();
        for res in parsed {
            let mut docs = res.ok()?;
            merged.append(&mut docs);
        }
        return Some(merged);
    }

    None
}

fn parse_yaml_documents_granit(input: &str) -> Result<Vec<Value>, AqError> {
    if input.is_empty() {
        return Ok(Vec::new());
    }
    if let Some(documents) = try_parse_yaml_parallel(input) {
        return Ok(documents);
    }
    parse_yaml_documents_granit_sequential(input)
}

fn parse_yaml_documents_granit_sequential(input: &str) -> Result<Vec<Value>, AqError> {
    use granit_parser::{Event, Options, Parser};

    if input.is_empty() {
        return Ok(Vec::new());
    }

    let mut options = Options::default();
    options.set_emit_comments(false);

    let mut documents = Vec::new();
    let mut frames: Vec<YamlFrame> = Vec::with_capacity(8);
    let mut doc_value: Option<Value> = None;
    let mut anchors: Option<std::collections::HashMap<usize, Value, foldhash::fast::RandomState>> =
        None;

    for next in Parser::new_from_str_with_options(input, options) {
        let (event, _span) = next.map_err(|error| yaml_parse_err(error.to_string()))?;
        match event {
            Event::StreamStart | Event::StreamEnd | Event::Anchor(..) => {}
            Event::DocumentStart(..) => {
                frames.clear();
                doc_value = None;
                if let Some(map) = anchors.as_mut() {
                    map.clear();
                }
            }
            Event::DocumentEnd => {
                documents.push(doc_value.take().unwrap_or(Value::Null));
            }
            Event::Scalar(text, style, anchor, tag) => {
                let expecting_key = matches!(
                    frames.last(),
                    Some(YamlFrame::Map {
                        pending_key: None,
                        ..
                    })
                );
                if expecting_key {
                    let key = if anchor != 0 {
                        let val = resolve_yaml_scalar(text, style, tag.as_deref())?;
                        let key = yaml_value_to_key(&val)?;
                        anchors
                            .get_or_insert_with(Default::default)
                            .insert(anchor, val);
                        key
                    } else {
                        yaml_scalar_to_key(text, style, tag.as_deref())?
                    };
                    if let Some(YamlFrame::Map { pending_key, .. }) = frames.last_mut() {
                        *pending_key = Some(key);
                    }
                } else {
                    let val = resolve_yaml_scalar(text, style, tag.as_deref())?;
                    if anchor != 0 {
                        anchors
                            .get_or_insert_with(Default::default)
                            .insert(anchor, val.clone());
                    }
                    attach_yaml_value(&mut frames, &mut doc_value, val)?;
                }
            }
            Event::Alias(anchor_id) => {
                let aliased = anchors
                    .as_ref()
                    .and_then(|map| map.get(&anchor_id))
                    .cloned()
                    .ok_or_else(|| yaml_parse_err("unresolved or cyclic YAML alias"))?;
                let expecting_key = matches!(
                    frames.last(),
                    Some(YamlFrame::Map {
                        pending_key: None,
                        ..
                    })
                );
                if expecting_key {
                    let key = yaml_value_to_key(&aliased)?;
                    if let Some(YamlFrame::Map { pending_key, .. }) = frames.last_mut() {
                        *pending_key = Some(key);
                    }
                } else {
                    attach_yaml_value(&mut frames, &mut doc_value, aliased)?;
                }
            }
            Event::UnresolvedAlias(name) => {
                return Err(yaml_parse_err(format!("unresolved YAML alias `*{name}`")));
            }
            Event::SequenceStart(_, anchor, tag) => {
                if matches!(
                    frames.last(),
                    Some(YamlFrame::Map {
                        pending_key: None,
                        ..
                    })
                ) {
                    return Err(yaml_parse_err(
                        "YAML mappings with sequence or mapping keys are not supported",
                    ));
                }
                let custom_tag = extract_yaml_collection_tag(tag.as_deref(), "seq")?;
                frames.push(YamlFrame::Seq {
                    values: Vec::new(),
                    anchor,
                    tag: custom_tag,
                });
            }
            Event::SequenceEnd => {
                let Some(YamlFrame::Seq {
                    values,
                    anchor,
                    tag,
                }) = frames.pop()
                else {
                    return Err(yaml_parse_err("unexpected YAML sequence end"));
                };
                let mut val = Value::array(values);
                if let Some(tag) = tag {
                    val = Value::tagged(tag, val);
                }
                if anchor != 0 {
                    anchors
                        .get_or_insert_with(Default::default)
                        .insert(anchor, val.clone());
                }
                attach_yaml_value(&mut frames, &mut doc_value, val)?;
            }
            Event::MappingStart(_, anchor, tag) => {
                if matches!(
                    frames.last(),
                    Some(YamlFrame::Map {
                        pending_key: None,
                        ..
                    })
                ) {
                    return Err(yaml_parse_err(
                        "YAML mappings with sequence or mapping keys are not supported",
                    ));
                }
                let custom_tag = extract_yaml_collection_tag(tag.as_deref(), "map")?;
                frames.push(YamlFrame::Map {
                    entries: new_object_map(8),
                    pending_key: None,
                    anchor,
                    tag: custom_tag,
                });
            }
            Event::MappingEnd => {
                let Some(YamlFrame::Map {
                    entries,
                    pending_key,
                    anchor,
                    tag,
                }) = frames.pop()
                else {
                    return Err(yaml_parse_err("unexpected YAML mapping end"));
                };
                if pending_key.is_some() {
                    return Err(yaml_parse_err("incomplete YAML mapping entry"));
                }
                let mut val = Value::object(entries);
                if let Some(tag) = tag {
                    val = Value::tagged(tag, val);
                }
                if anchor != 0 {
                    anchors
                        .get_or_insert_with(Default::default)
                        .insert(anchor, val.clone());
                }
                attach_yaml_value(&mut frames, &mut doc_value, val)?;
            }
            _ => {}
        }
    }

    if documents.is_empty() {
        documents.push(Value::Null);
    }

    Ok(documents)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TomlTableState {
    Implicit,
    Header,
    Dotted,
    Inline,
}

struct ActiveTomlTable {
    path: Vec<CompactString>,
    is_aot: bool,
    entries: ObjectMap,
    state: TomlTableState,
}

enum TomlContainer {
    Array(Vec<Value>),
    InlineTable {
        entries: ObjectMap,
        pending_keys: Vec<CompactString>,
    },
}

struct TomlErrorFlag(bool);

impl toml_parser::ErrorSink for TomlErrorFlag {
    fn report_error(&mut self, _error: toml_parser::ParseError) {
        self.0 = true;
    }
}

struct TomlDirectReceiver<'i> {
    source: toml_parser::Source<'i>,
    root: ObjectMap,
    active: Option<ActiveTomlTable>,
    table_states: std::collections::HashMap<usize, TomlTableState, foldhash::fast::RandomState>,
    aot_ptrs: std::collections::HashSet<usize, foldhash::fast::RandomState>,
    header_mode: Option<bool>, // Some(false) = [table], Some(true) = [[aot]]
    pending_keys: Vec<CompactString>,
    containers: Vec<TomlContainer>,
    scratch: Cow<'i, str>,
    had_error: bool,
}

impl<'i> TomlDirectReceiver<'i> {
    fn new(source: toml_parser::Source<'i>) -> Self {
        Self {
            source,
            root: new_object_map(8),
            active: None,
            table_states: Default::default(),
            aot_ptrs: Default::default(),
            header_mode: None,
            pending_keys: Vec::with_capacity(4),
            containers: Vec::with_capacity(4),
            scratch: Cow::Borrowed(""),
            had_error: false,
        }
    }

    fn decode_key_compact(
        &mut self,
        span: toml_parser::Span,
        encoding: Option<toml_parser::decoder::Encoding>,
        error: &mut dyn toml_parser::ErrorSink,
    ) -> Option<CompactString> {
        let raw = self.source.get(toml_parser::parser::Event::new_unchecked(
            toml_parser::parser::EventKind::SimpleKey,
            encoding,
            span,
        ))?;
        self.scratch = Cow::Borrowed("");
        let mut flag = TomlErrorFlag(false);
        raw.decode_key(&mut self.scratch, &mut flag);
        if flag.0 {
            let _ = error;
            self.had_error = true;
            return None;
        }
        Some(CompactString::new(self.scratch.as_ref()))
    }

    fn decode_scalar_value(
        &mut self,
        span: toml_parser::Span,
        encoding: Option<toml_parser::decoder::Encoding>,
    ) -> Option<Value> {
        use toml_parser::decoder::ScalarKind;

        let raw = self.source.get(toml_parser::parser::Event::new_unchecked(
            toml_parser::parser::EventKind::Scalar,
            encoding,
            span,
        ))?;
        self.scratch = Cow::Borrowed("");
        let mut flag = TomlErrorFlag(false);
        let kind = raw.decode_scalar(&mut self.scratch, &mut flag);
        if flag.0 {
            self.had_error = true;
            return None;
        }
        match kind {
            ScalarKind::String => Some(Value::String(self.scratch.as_ref().to_owned())),
            ScalarKind::Boolean(b) => Some(Value::Bool(b)),
            ScalarKind::Integer(radix) => {
                match i64::from_str_radix(self.scratch.as_ref(), radix.value()) {
                    Ok(v) => Some(Value::Integer(v)),
                    Err(_) => {
                        self.had_error = true;
                        None
                    }
                }
            }
            ScalarKind::Float => {
                let Ok(v) = self.scratch.as_ref().parse::<f64>() else {
                    self.had_error = true;
                    return None;
                };
                if !v.is_finite() || v.fract() != 0.0 {
                    return Some(Value::Float(v));
                }
                let mut buffer = [0u8; 32];
                let written = write_finite_float(v, &mut buffer);
                let rendered = std::str::from_utf8(&buffer[..written]).unwrap_or("0");
                match DecimalValue::parse(rendered) {
                    Ok(d) => Some(Value::Decimal(d)),
                    Err(_) => {
                        self.had_error = true;
                        None
                    }
                }
            }
            ScalarKind::DateTime => {
                let Ok(dt) = self.scratch.as_ref().parse::<toml::value::Datetime>() else {
                    self.had_error = true;
                    return None;
                };
                match Value::from_toml_datetime(dt) {
                    Ok(v) => Some(v),
                    Err(_) => {
                        self.had_error = true;
                        None
                    }
                }
            }
        }
    }

    fn navigate_parent_mut<'a>(
        root: &'a mut ObjectMap,
        path: &[CompactString],
        table_states: &mut std::collections::HashMap<
            usize,
            TomlTableState,
            foldhash::fast::RandomState,
        >,
        aot_ptrs: &std::collections::HashSet<usize, foldhash::fast::RandomState>,
        create_state: TomlTableState,
    ) -> Option<&'a mut ObjectMap> {
        let mut current = root;
        for segment in path {
            if !current.contains_key(segment) {
                let arc = Arc::new(ValueMap(new_object_map(4)));
                table_states.insert(Arc::as_ptr(&arc) as usize, create_state);
                current.insert(segment.clone(), Value::Object(arc));
            }
            let entry = current.get_mut(segment)?;
            match entry {
                Value::Object(arc) => {
                    let ptr = Arc::as_ptr(arc) as usize;
                    if matches!(table_states.get(&ptr), Some(TomlTableState::Inline)) {
                        return None;
                    }
                    if create_state == TomlTableState::Dotted
                        && matches!(
                            table_states.get(&ptr),
                            Some(TomlTableState::Header | TomlTableState::Implicit)
                        )
                    {
                        return None;
                    }
                    current = &mut Arc::make_mut(arc).0;
                }
                Value::Array(arc) => {
                    if create_state == TomlTableState::Dotted {
                        return None;
                    }
                    let ptr = Arc::as_ptr(arc) as usize;
                    if !aot_ptrs.contains(&ptr) {
                        return None;
                    }
                    let items = &mut Arc::make_mut(arc).0;
                    let Value::Object(last_arc) = items.last_mut()? else {
                        return None;
                    };
                    current = &mut Arc::make_mut(last_arc).0;
                }
                _ => return None,
            }
        }
        Some(current)
    }

    fn flush_active(&mut self) {
        let Some(active) = self.active.take() else {
            return;
        };
        let Some((last_key, parent_path)) = active.path.split_last() else {
            self.had_error = true;
            return;
        };
        let Some(parent) = Self::navigate_parent_mut(
            &mut self.root,
            parent_path,
            &mut self.table_states,
            &self.aot_ptrs,
            TomlTableState::Implicit,
        ) else {
            self.had_error = true;
            return;
        };
        let arc = Arc::new(ValueMap(active.entries));
        self.table_states
            .insert(Arc::as_ptr(&arc) as usize, active.state);
        if active.is_aot {
            let entry = parent.entry(last_key.clone()).or_insert_with(|| {
                let arr_arc = Arc::new(ValueVec(Vec::with_capacity(4)));
                self.aot_ptrs.insert(Arc::as_ptr(&arr_arc) as usize);
                Value::Array(arr_arc)
            });
            let Value::Array(arr_arc) = entry else {
                self.had_error = true;
                return;
            };
            if !self.aot_ptrs.contains(&(Arc::as_ptr(arr_arc) as usize)) {
                self.had_error = true;
                return;
            }
            Arc::make_mut(arr_arc).0.push(Value::Object(arc));
        } else {
            parent.insert(last_key.clone(), Value::Object(arc));
        }
    }

    fn open_table_header(&mut self, path: Vec<CompactString>, is_aot: bool) {
        self.flush_active();
        if self.had_error || path.is_empty() {
            self.had_error = true;
            return;
        }
        let Some((last_key, parent_path)) = path.split_last() else {
            self.had_error = true;
            return;
        };
        let Some(parent) = Self::navigate_parent_mut(
            &mut self.root,
            parent_path,
            &mut self.table_states,
            &self.aot_ptrs,
            TomlTableState::Implicit,
        ) else {
            self.had_error = true;
            return;
        };

        if is_aot {
            match parent.get(last_key) {
                None => {}
                Some(Value::Array(arr_arc))
                    if self.aot_ptrs.contains(&(Arc::as_ptr(arr_arc) as usize)) => {}
                _ => {
                    self.had_error = true;
                    return;
                }
            }
            self.active = Some(ActiveTomlTable {
                path,
                is_aot: true,
                entries: new_object_map(8),
                state: TomlTableState::Header,
            });
        } else {
            let existing_entries = match parent.get_mut(last_key) {
                None => new_object_map(8),
                Some(Value::Object(arc)) => {
                    let ptr = Arc::as_ptr(arc) as usize;
                    if !matches!(self.table_states.get(&ptr), Some(TomlTableState::Implicit)) {
                        self.had_error = true;
                        return;
                    }
                    self.table_states.remove(&ptr);
                    std::mem::take(&mut Arc::make_mut(arc).0)
                }
                _ => {
                    self.had_error = true;
                    return;
                }
            };
            self.active = Some(ActiveTomlTable {
                path,
                is_aot: false,
                entries: existing_entries,
                state: TomlTableState::Header,
            });
        }
    }

    fn insert_into_table(
        target: &mut ObjectMap,
        keys: &[CompactString],
        value: Value,
        table_states: &mut std::collections::HashMap<
            usize,
            TomlTableState,
            foldhash::fast::RandomState,
        >,
        aot_ptrs: &std::collections::HashSet<usize, foldhash::fast::RandomState>,
    ) -> bool {
        let Some((last_key, parent_path)) = keys.split_last() else {
            return false;
        };
        let dest = if parent_path.is_empty() {
            target
        } else {
            let Some(parent) = Self::navigate_parent_mut(
                target,
                parent_path,
                table_states,
                aot_ptrs,
                TomlTableState::Dotted,
            ) else {
                return false;
            };
            parent
        };
        if dest.contains_key(last_key) {
            return false;
        }
        dest.insert(last_key.clone(), value);
        true
    }

    fn attach_value(&mut self, value: Value) {
        if let Some(container) = self.containers.last_mut() {
            match container {
                TomlContainer::Array(values) => {
                    values.push(value);
                }
                TomlContainer::InlineTable {
                    entries,
                    pending_keys,
                } => {
                    let keys = std::mem::take(pending_keys);
                    if !Self::insert_into_table(
                        entries,
                        &keys,
                        value,
                        &mut self.table_states,
                        &self.aot_ptrs,
                    ) {
                        self.had_error = true;
                    }
                }
            }
            return;
        }
        let keys = std::mem::take(&mut self.pending_keys);
        let target = match self.active.as_mut() {
            Some(active) => &mut active.entries,
            None => &mut self.root,
        };
        if !Self::insert_into_table(target, &keys, value, &mut self.table_states, &self.aot_ptrs) {
            self.had_error = true;
        }
    }
}

impl toml_parser::parser::EventReceiver for TomlDirectReceiver<'_> {
    fn std_table_open(
        &mut self,
        _span: toml_parser::Span,
        _error: &mut dyn toml_parser::ErrorSink,
    ) {
        if self.had_error {
            return;
        }
        self.header_mode = Some(false);
        self.pending_keys.clear();
    }

    fn std_table_close(
        &mut self,
        _span: toml_parser::Span,
        _error: &mut dyn toml_parser::ErrorSink,
    ) {
        if self.had_error {
            return;
        }
        self.header_mode = None;
        let path = std::mem::take(&mut self.pending_keys);
        self.open_table_header(path, false);
    }

    fn array_table_open(
        &mut self,
        _span: toml_parser::Span,
        _error: &mut dyn toml_parser::ErrorSink,
    ) {
        if self.had_error {
            return;
        }
        self.header_mode = Some(true);
        self.pending_keys.clear();
    }

    fn array_table_close(
        &mut self,
        _span: toml_parser::Span,
        _error: &mut dyn toml_parser::ErrorSink,
    ) {
        if self.had_error {
            return;
        }
        self.header_mode = None;
        let path = std::mem::take(&mut self.pending_keys);
        self.open_table_header(path, true);
    }

    fn inline_table_open(
        &mut self,
        _span: toml_parser::Span,
        _error: &mut dyn toml_parser::ErrorSink,
    ) -> bool {
        if self.had_error {
            return false;
        }
        self.containers.push(TomlContainer::InlineTable {
            entries: new_object_map(4),
            pending_keys: Vec::with_capacity(2),
        });
        true
    }

    fn inline_table_close(
        &mut self,
        _span: toml_parser::Span,
        _error: &mut dyn toml_parser::ErrorSink,
    ) {
        if self.had_error {
            return;
        }
        let Some(TomlContainer::InlineTable { entries, .. }) = self.containers.pop() else {
            self.had_error = true;
            return;
        };
        let arc = Arc::new(ValueMap(entries));
        self.table_states
            .insert(Arc::as_ptr(&arc) as usize, TomlTableState::Inline);
        self.attach_value(Value::Object(arc));
    }

    fn array_open(
        &mut self,
        _span: toml_parser::Span,
        _error: &mut dyn toml_parser::ErrorSink,
    ) -> bool {
        if self.had_error {
            return false;
        }
        self.containers.push(TomlContainer::Array(Vec::new()));
        true
    }

    fn array_close(&mut self, _span: toml_parser::Span, _error: &mut dyn toml_parser::ErrorSink) {
        if self.had_error {
            return;
        }
        let Some(TomlContainer::Array(values)) = self.containers.pop() else {
            self.had_error = true;
            return;
        };
        self.attach_value(Value::array(values));
    }

    fn simple_key(
        &mut self,
        span: toml_parser::Span,
        encoding: Option<toml_parser::decoder::Encoding>,
        error: &mut dyn toml_parser::ErrorSink,
    ) {
        if self.had_error {
            return;
        }
        let Some(key) = self.decode_key_compact(span, encoding, error) else {
            return;
        };
        if self.header_mode.is_some() {
            self.pending_keys.push(key);
        } else if let Some(TomlContainer::InlineTable { pending_keys, .. }) =
            self.containers.last_mut()
        {
            pending_keys.push(key);
        } else {
            self.pending_keys.push(key);
        }
    }

    fn scalar(
        &mut self,
        span: toml_parser::Span,
        encoding: Option<toml_parser::decoder::Encoding>,
        _error: &mut dyn toml_parser::ErrorSink,
    ) {
        if self.had_error {
            return;
        }
        let Some(value) = self.decode_scalar_value(span, encoding) else {
            return;
        };
        self.attach_value(value);
    }

    fn error(&mut self, _span: toml_parser::Span, _error: &mut dyn toml_parser::ErrorSink) {
        self.had_error = true;
    }
}

fn parse_toml_direct(input: &str) -> Option<Value> {
    let source = toml_parser::Source::new(input);
    let tokens = source.lex().into_vec();
    let mut receiver = TomlDirectReceiver::new(source);
    let mut errors = TomlErrorFlag(false);
    {
        let mut ws = toml_parser::parser::ValidateWhitespace::new(&mut receiver, source);
        let mut guard = toml_parser::parser::RecursionGuard::new(&mut ws, 128);
        toml_parser::parser::parse_document(&tokens, &mut guard, &mut errors);
    }
    if errors.0 || receiver.had_error || !receiver.containers.is_empty() {
        return None;
    }
    receiver.flush_active();
    if receiver.had_error {
        return None;
    }
    Some(Value::object(receiver.root))
}

const TOML_DATETIME_FIELD: &str = "$__toml_private_datetime";

#[derive(Clone, Copy)]
struct TomlValueVisitor;

impl<'de> serde::de::DeserializeSeed<'de> for TomlValueVisitor {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for TomlValueVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("any valid TOML value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(Value::Integer(value))
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Value, E> {
        if !value.is_finite() || value.fract() != 0.0 {
            return Ok(Value::Float(value));
        }
        let mut buffer = [0u8; 32];
        let written = write_finite_float(value, &mut buffer);
        let rendered = std::str::from_utf8(&buffer[..written]).unwrap_or("0");
        DecimalValue::parse(rendered)
            .map(Value::Decimal)
            .map_err(E::custom)
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut values = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(value) = seq.next_element_seed(TomlValueVisitor)? {
            values.push(value);
        }
        Ok(Value::array(values))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let first_key = match map.next_key_seed(TomlKeySeed)? {
            None => return Ok(Value::object(IndexMap::default())),
            Some(TomlKey::Datetime) => {
                let raw = map.next_value::<String>()?;
                let datetime = raw
                    .parse::<toml::value::Datetime>()
                    .map_err(serde::de::Error::custom)?;
                return Value::from_toml_datetime(datetime).map_err(serde::de::Error::custom);
            }
            Some(TomlKey::Field(key)) => key,
        };
        let mut entries = Vec::with_capacity(map.size_hint().unwrap_or(8));
        entries.push((first_key, map.next_value_seed(TomlValueVisitor)?));
        while let Some(key) = map.next_key::<CompactString>()? {
            entries.push((key, map.next_value_seed(TomlValueVisitor)?));
        }
        Ok(Value::object(entries.into_iter().collect()))
    }
}

enum TomlKey {
    Datetime,
    Field(CompactString),
}

struct TomlKeySeed;

impl<'de> serde::de::DeserializeSeed<'de> for TomlKeySeed {
    type Value = TomlKey;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<TomlKey, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> serde::de::Visitor<'de> for TomlKeySeed {
    type Value = TomlKey;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a TOML table key")
    }

    fn visit_str<E>(self, value: &str) -> Result<TomlKey, E> {
        Ok(if value == TOML_DATETIME_FIELD {
            TomlKey::Datetime
        } else {
            TomlKey::Field(CompactString::new(value))
        })
    }

    fn visit_string<E>(self, value: String) -> Result<TomlKey, E> {
        Ok(if value == TOML_DATETIME_FIELD {
            TomlKey::Datetime
        } else {
            TomlKey::Field(CompactString::from(value))
        })
    }
}

pub(crate) fn parse_date_string(raw: &str) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(raw, "%Y-%m-%d").ok()
}

pub(crate) fn parse_rfc3339_datetime(raw: &str) -> Result<DateTime<Utc>, chrono::ParseError> {
    chrono::DateTime::parse_from_rfc3339(raw).map(|value| value.with_timezone(&Utc))
}

pub(crate) fn datetime_at_midnight(date: &NaiveDate) -> Result<DateTime<Utc>, AqError> {
    date.and_hms_opt(0, 0, 0)
        .map(|value| value.and_utc())
        .ok_or_else(|| AqError::message("failed to construct midnight datetime"))
}

pub(crate) fn parse_common_datetime_string(raw: &str) -> Option<DateTime<Utc>> {
    parse_rfc3339_datetime(raw)
        .ok()
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S%.f")
                .ok()
                .map(|value| value.and_utc())
        })
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f")
                .ok()
                .map(|value| value.and_utc())
        })
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S")
                .ok()
                .map(|value| value.and_utc())
        })
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S")
                .ok()
                .map(|value| value.and_utc())
        })
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M")
                .ok()
                .map(|value| value.and_utc())
        })
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M")
                .ok()
                .map(|value| value.and_utc())
        })
        .or_else(|| parse_date_string(raw).and_then(|value| datetime_at_midnight(&value).ok()))
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use crate::value::{
        parse_json_str, preprocess_json_input, Value, MAX_JSON_PARSE_DEPTH, MAX_JSON_PRINT_DEPTH,
    };

    fn nested_json_array(depth: usize) -> String {
        let mut out = String::with_capacity(depth * 2);
        for _ in 0..depth {
            out.push('[');
        }
        for _ in 0..depth {
            out.push(']');
        }
        out
    }

    fn nested_empty_array(depth: usize) -> Value {
        let mut value = Value::array(Vec::new());
        for _ in 0..depth {
            value = Value::array(vec![value]);
        }
        value
    }

    #[test]
    fn supports_jq_json_parse_depth_contract() {
        assert!(parse_json_str(&nested_json_array(MAX_JSON_PARSE_DEPTH)).is_ok());

        let error = parse_json_str(&nested_json_array(MAX_JSON_PARSE_DEPTH + 1))
            .expect_err("parsing should reject values beyond jq's depth limit");
        assert!(error.contains("Exceeds depth limit for parsing"));
    }

    #[test]
    fn reports_json_depth_position_after_unicode_and_newline() {
        // Parsing recurses up to the depth limit, so run on a stack the size
        // of the CLI's worker thread.
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024 * 1024)
            .spawn(|| {
                let input = format!("\n{{\"🦀\":{}}}", "[".repeat(MAX_JSON_PARSE_DEPTH));
                parse_json_str(&input).expect_err("JSON exceeds the parse depth limit")
            })
            .expect("thread should spawn");
        assert_eq!(
            handle.join().expect("parser thread should finish"),
            "Exceeds depth limit for parsing at line 2, column 10005"
        );
    }

    #[test]
    fn supports_jq_json_print_depth_contract() {
        let rendered = nested_empty_array(MAX_JSON_PRINT_DEPTH)
            .to_json_text()
            .expect("renderer should support jq's maximum print depth");
        assert!(!rendered.contains("<skipped: too deep>"));

        let rendered = nested_empty_array(MAX_JSON_PRINT_DEPTH + 1)
            .to_json_text()
            .expect("renderer should skip values beyond jq's maximum print depth");
        assert!(rendered.contains("<skipped: too deep>"));
    }

    #[test]
    fn renders_singleton_array_chains_without_semantic_changes() {
        let rendered = nested_empty_array(4)
            .to_json_text()
            .expect("renderer should handle shallow singleton chains");
        assert_eq!(rendered, "[[[[[]]]]]");
    }

    #[test]
    fn parses_singleton_array_chains_without_full_json_parser_work() {
        let parsed = parse_json_str(" [ [ [ ] ] ] ").expect("json should parse");
        assert_eq!(parsed, nested_empty_array(2));
    }

    #[test]
    fn parses_relaxed_numbers_around_unicode_and_escaped_strings() {
        let plain = r#"{"café":"banana","nested":[1,true]}"#;
        let processed = preprocess_json_input(plain).expect("normal JSON should preprocess");
        let normalized = processed.normalized;
        let replacements = processed.replacements;
        assert!(matches!(normalized, Cow::Borrowed(_)));
        assert!(replacements.is_empty());

        let parsed = parse_json_str(
            r#"{"café":"nan","quoted":"escaped \"Infinity\"","values":[nan,-Infinity],"tail":"🦀"}"#,
        )
        .expect("relaxed json should parse");
        let Value::Object(fields) = parsed else {
            panic!("expected object");
        };
        assert_eq!(fields["café"], Value::String("nan".to_string()));
        assert_eq!(
            fields["quoted"],
            Value::String("escaped \"Infinity\"".to_string())
        );
        assert_eq!(fields["tail"], Value::String("🦀".to_string()));
        let Value::Array(values) = &fields["values"] else {
            panic!("expected values array");
        };
        assert!(matches!(values[0], Value::Float(value) if value.is_nan()));
        assert_eq!(values[1], Value::Float(-f64::MAX));
    }

    #[test]
    fn preserves_exact_decimal_rendering_from_json_input() {
        let rendered = parse_json_str("[1, 1.000, 1.0, 100e-2]")
            .expect("json should parse")
            .to_json_text()
            .expect("json should render");
        assert_eq!(rendered, "[1,1.000,1.0,1.00]");
    }

    #[test]
    fn parses_integer_boundaries_and_decimal_literals() {
        let parsed = parse_json_str("[9223372036854775807,9223372036854775808,1.0,1e0]")
            .expect("json should parse");
        let Value::Array(values) = parsed else {
            panic!("expected array");
        };
        assert!(matches!(values[0], Value::Integer(i64::MAX)));
        assert!(matches!(values[1], Value::Decimal(_)));
        assert!(matches!(values[2], Value::Decimal(_)));
        assert!(matches!(values[3], Value::Decimal(_)));
    }

    #[test]
    fn compares_exact_decimals_by_numeric_value() {
        let integer = parse_json_str("10").expect("json should parse");
        let decimal = parse_json_str("10.0").expect("json should parse");
        assert_eq!(integer, decimal);
    }

    #[test]
    fn handles_extreme_decimal_exponents_without_oom() {
        let tiny_zero = parse_json_str("0e-9999999999").expect("zero with huge negative exp");
        assert_eq!(tiny_zero.to_json_text().unwrap(), "0E-9999999999");

        let a = parse_json_str("1e400").expect("1e400");
        let b = parse_json_str("1e100000000").expect("1e100000000");
        assert_ne!(a, b);
    }

    #[test]
    fn drops_deeply_nested_values_without_recursing() {
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| {
                let mut value = Value::Null;
                for index in 0..1_000_000 {
                    value = if index % 2 == 0 {
                        Value::array(vec![value, Value::Integer(index)])
                    } else {
                        Value::object(crate::value::ObjectMap::from_iter([(
                            crate::value::CompactString::const_new("a"),
                            value,
                        )]))
                    };
                }
                drop(value);
            })
            .expect("thread should spawn");
        assert!(handle.join().is_ok());
    }
}
