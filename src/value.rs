use std::borrow::Cow;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};

use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDate, Utc};
use indexmap::IndexMap;
use serde::Deserialize;
use serde_yaml_ng::value::{Tag as YamlTag, TaggedValue as YamlTaggedValue};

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

    /// Exact ordering against another decimal. Rounding to the nearest double
    /// is monotonic, so differing doubles already decide the order.
    pub fn cmp_exact(&self, other: &DecimalValue) -> std::cmp::Ordering {
        match self.to_f64_lossy().partial_cmp(&other.to_f64_lossy()) {
            Some(std::cmp::Ordering::Equal) | None => {
                self.as_bigdecimal().cmp(other.as_bigdecimal())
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
        let scale = fractional.len() as i64 - exponent;
        if scale > 0 {
            return Ok(format!("{sign}0.{}", "0".repeat(scale as usize)));
        }
        return Ok(format!("{sign}0"));
    };
    let significant = &digits[first_nonzero..];
    let decimal_exponent = exponent + whole.len() as i64 - first_nonzero as i64 - 1;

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

fn rendered_requires_exact_decimal(rendered: &str) -> bool {
    rendered.contains('.') || rendered.contains('e') || rendered.contains('E')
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

/// Appends `text` as a JSON string. Like serde_json, it escapes quotes,
/// backslashes, and control characters; like jq, it also escapes DEL.
pub(crate) fn push_json_string(out: &mut String, text: &str) {
    out.push('"');
    let mut start = 0;
    for (index, byte) in text.bytes().enumerate() {
        let escape = match byte {
            b'"' => "\\\"",
            b'\\' => "\\\\",
            b'\n' => "\\n",
            b'\r' => "\\r",
            b'\t' => "\\t",
            0x08 => "\\b",
            0x0c => "\\f",
            0x00..=0x1f | 0x7f => "",
            _ => continue,
        };
        out.push_str(&text[start..index]);
        if escape.is_empty() {
            out.push_str(&format!("\\u{byte:04x}"));
        } else {
            out.push_str(escape);
        }
        start = index + 1;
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
    use serde_json::ser::Formatter;
    let mut cursor = &mut buffer[..];
    match serde_json::ser::CompactFormatter.write_f64(&mut cursor, value) {
        Ok(()) => 32 - cursor.len(),
        Err(_) => 0,
    }
}

const TOML_LOCAL_DATETIME_TAG: &str = "aq:toml-local-datetime";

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
    Tagged {
        tag: String,
        value: Box<Value>,
    },
}

/// Array storage shared between `Value` clones; mutation goes through `Arc::make_mut`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ValueVec(Vec<Value>);

/// Object fields in insertion order. foldhash is several times faster than the
/// default SipHash on short keys like field names.
pub type ObjectMap = IndexMap<String, Value, foldhash::fast::RandomState>;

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
        if self.0.iter().any(Value::owns_deep_storage) {
            drop_iteratively(std::mem::take(&mut self.0));
        }
    }
}

impl Drop for ValueMap {
    fn drop(&mut self) {
        if self.0.values().any(Value::owns_deep_storage) {
            drop_iteratively(std::mem::take(&mut self.0).into_values().collect());
        }
    }
}

/// Frees nested containers from an explicit stack so dropping arbitrarily deep
/// values never recurses more than two levels on the native stack.
fn drop_iteratively(mut pending: Vec<Value>) {
    while let Some(value) = pending.pop() {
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
            Value::Tagged { value, .. } => pending.push(*value),
            _ => {}
        }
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

fn parse_plain_json(input: &str) -> Result<Value, serde_json::Error> {
    let mut deserializer = serde_json::Deserializer::from_str(input);
    deserializer.disable_recursion_limit();
    let JsonInput(value) = JsonInput::deserialize(&mut deserializer)?;
    deserializer.end()?;
    Ok(value)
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
                let raw = map.next_value::<String>()?;
                return json_number_value(raw).map_err(serde::de::Error::custom);
            }
            Some(JsonKey::Field(key)) => key,
        };
        // serde_json gives no size hint, so collect first and build the map at
        // its final size instead of rehashing as it grows.
        let mut entries = Vec::with_capacity(8);
        let nested = self.nested()?;
        entries.push((first_key, map.next_value_seed(nested)?));
        while let Some(key) = map.next_key::<String>()? {
            entries.push((key, map.next_value_seed(nested)?));
        }
        Ok(Value::object(entries.into_iter().collect()))
    }
}

/// A map key, or serde_json's marker for an arbitrary-precision number,
/// recognized without allocating the marker.
enum JsonKey {
    Number,
    Field(String),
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
            JsonKey::Field(value.to_owned())
        })
    }

    fn visit_string<E>(self, value: String) -> Result<JsonKey, E> {
        Ok(if value == SERDE_JSON_NUMBER_TOKEN {
            JsonKey::Number
        } else {
            JsonKey::Field(value)
        })
    }
}

/// A number serde_json could not fit in an `i64`/`u64`. Non-integral plain
/// decimals whose double prints back as the same text become a `Float`, which
/// behaves identically without keeping the text. Everything else, including
/// `1.0`, keeps its exact text.
fn json_number_value(raw: String) -> Result<Value, AqError> {
    if let Ok(integer) = raw.parse::<i64>() {
        return Ok(Value::Integer(integer));
    }
    if !raw.contains(['e', 'E']) {
        if let Ok(float) = raw.parse::<f64>() {
            if float.is_finite() && float.fract() != 0.0 && float_renders_as(float, &raw) {
                return Ok(Value::Float(float));
            }
        }
    }
    Ok(Value::Decimal(DecimalValue::parse(&raw)?))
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
    /// Whether dropping this value would free a container.
    fn owns_storage(&self) -> bool {
        match self {
            Value::Array(values) => Arc::strong_count(values) == 1 && !values.is_empty(),
            Value::Object(fields) => Arc::strong_count(fields) == 1 && !fields.is_empty(),
            Value::Tagged { .. } => true,
            _ => false,
        }
    }

    /// Whether dropping this value would free a container that itself frees
    /// containers, i.e. whether a recursive drop could go deeper than two levels.
    fn owns_deep_storage(&self) -> bool {
        match self {
            Value::Array(values) => {
                Arc::strong_count(values) == 1 && values.iter().any(Value::owns_storage)
            }
            Value::Object(fields) => {
                Arc::strong_count(fields) == 1 && fields.values().any(Value::owns_storage)
            }
            Value::Tagged { .. } => true,
            _ => false,
        }
    }

    pub fn array(values: Vec<Value>) -> Self {
        Value::Array(Arc::new(ValueVec(values)))
    }

    pub fn object(fields: ObjectMap) -> Self {
        Value::Object(Arc::new(ValueMap(fields)))
    }

    pub fn yaml_tag(&self) -> Option<&str> {
        match self {
            Value::Tagged { tag, .. } => Some(tag.as_str()),
            _ => None,
        }
    }

    pub fn untagged(&self) -> &Self {
        let mut current = self;
        while let Value::Tagged { value, .. } = current {
            current = value.as_ref();
        }
        current
    }

    pub fn without_yaml_tag(&self) -> Self {
        self.untagged().clone()
    }

    pub fn with_yaml_tag(&self, tag: impl Into<String>) -> Self {
        Value::Tagged {
            tag: tag.into(),
            value: Box::new(self.without_yaml_tag()),
        }
    }

    pub fn retagged_like(&self, value: Value) -> Self {
        match self {
            Value::Tagged { tag, value: inner } => Value::Tagged {
                tag: tag.clone(),
                value: Box::new(inner.retagged_like(value)),
            },
            _ => value,
        }
    }

    pub fn merged_with(&self, right: &Value, deep: bool) -> Self {
        if let Value::Tagged { value, .. } = self {
            return self.retagged_like(value.merged_with(right, deep));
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
        if let Value::Tagged { value, .. } = self {
            return self.retagged_like(value.drop_nulls(recursive));
        }

        match self {
            Value::Object(fields) => {
                let mut out = IndexMap::with_capacity_and_hasher(fields.len(), Default::default());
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
        if let Value::Tagged { value, .. } = self {
            return self.retagged_like(value.sort_object_keys(recursive));
        }

        match self {
            Value::Object(fields) => {
                let mut pairs = fields.iter().collect::<Vec<_>>();
                pairs.sort_by_key(|(key, _)| *key);
                let mut sorted =
                    IndexMap::with_capacity_and_hasher(pairs.len(), Default::default());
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
            Value::Tagged { value, .. } => value.rendered_string(),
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
            Value::Tagged { value, .. } => value.scalar_json_text(),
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
        let mut out = String::new();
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
            Value::Integer(value) => out.push_str(&value.to_string()),
            Value::Decimal(value) => out.push_str(value.rendered()),
            Value::Float(value) => out.push_str(&render_json_float(*value)),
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
                out.push_str(
                    &serde_json::to_string(&value.rendered_string().ok_or_else(|| {
                        AqError::message("failed to render string-like value".to_string())
                    })?)
                    .map_err(|error| {
                        AqError::message(format!("failed to render JSON date value: {error}"))
                    })?,
                );
            }
            Value::Tagged { value, .. } => Self::append_json_text(value, indent, out)?,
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
                let mut out = IndexMap::with_capacity_and_hasher(values.len(), Default::default());
                for (key, value) in values {
                    out.insert(key, Value::from_json(value)?);
                }
                Value::object(out)
            }
        })
    }

    pub fn from_yaml_str(input: &str) -> Result<Vec<Self>, AqError> {
        let mut documents = Vec::new();
        for document in serde_yaml_ng::Deserializer::from_str(input) {
            let value = serde_yaml_ng::Value::deserialize(document).map_err(|error| {
                AqError::ParseInput {
                    format: "yaml",
                    message: error.to_string(),
                }
            })?;
            documents.push(Self::from_yaml(value)?);
        }
        Ok(documents)
    }

    pub fn from_yaml(value: serde_yaml_ng::Value) -> Result<Self, AqError> {
        Ok(match value {
            serde_yaml_ng::Value::Null => Value::Null,
            serde_yaml_ng::Value::Bool(value) => Value::Bool(value),
            serde_yaml_ng::Value::Number(value) => {
                let rendered = value.to_string();
                if let Some(float) = value.as_f64().filter(|float| !float.is_finite()) {
                    Value::Float(float)
                } else if rendered_requires_exact_decimal(&rendered) {
                    Value::Decimal(DecimalValue::parse(&rendered)?)
                } else if let Some(value) = value.as_i64() {
                    Value::Integer(value)
                } else if let Some(value) = value.as_u64() {
                    if let Ok(value) = i64::try_from(value) {
                        Value::Integer(value)
                    } else {
                        Value::Decimal(DecimalValue::parse(&rendered)?)
                    }
                } else {
                    Value::Decimal(DecimalValue::parse(&rendered)?)
                }
            }
            serde_yaml_ng::Value::String(value) => Value::String(value),
            serde_yaml_ng::Value::Sequence(values) => {
                let mut out = Vec::with_capacity(values.len());
                for value in values {
                    out.push(Value::from_yaml(value)?);
                }
                Value::array(out)
            }
            serde_yaml_ng::Value::Mapping(values) => {
                let mut out = IndexMap::with_capacity_and_hasher(values.len(), Default::default());
                for (key, value) in values {
                    out.insert(yaml_key_string(key)?, Value::from_yaml(value)?);
                }
                Value::object(out)
            }
            serde_yaml_ng::Value::Tagged(tagged) => Value::Tagged {
                tag: tagged.tag.to_string(),
                value: Box::new(Value::from_yaml(tagged.value)?),
            },
        })
    }

    pub fn from_toml(value: toml::Value) -> Result<Self, AqError> {
        Ok(match value {
            toml::Value::String(value) => Value::String(value),
            toml::Value::Integer(value) => Value::Integer(value),
            toml::Value::Float(value) if value.is_finite() => {
                // Keep the float's own text so `1.0` stays `1.0`.
                let mut buffer = [0u8; 32];
                let written = write_finite_float(value, &mut buffer);
                Value::Decimal(DecimalValue::parse(&String::from_utf8_lossy(
                    &buffer[..written],
                ))?)
            }
            toml::Value::Float(value) => Value::Float(value),
            toml::Value::Boolean(value) => Value::Bool(value),
            toml::Value::Datetime(value) => Value::from_toml_datetime(value)?,
            toml::Value::Array(values) => {
                let mut out = Vec::with_capacity(values.len());
                for value in values {
                    out.push(Value::from_toml(value)?);
                }
                Value::array(out)
            }
            toml::Value::Table(values) => {
                let mut out = IndexMap::with_capacity_and_hasher(values.len(), Default::default());
                for (key, value) in values {
                    out.insert(key, Value::from_toml(value)?);
                }
                Value::object(out)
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
                    out.insert(key.clone(), value.to_json()?);
                }
                serde_json::Value::Object(out)
            }
            Value::Bytes(value) => serde_json::json!(value),
            Value::DateTime(_) | Value::Date(_) => serde_json::Value::String(
                self.rendered_string()
                    .ok_or_else(|| AqError::message("failed to render string-like value"))?,
            ),
            Value::Tagged { value, .. } => value.to_json()?,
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
                    out.insert(key.clone(), value.to_toml()?);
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
            Value::Tagged { tag, value } if tag == TOML_LOCAL_DATETIME_TAG => {
                match value
                    .rendered_string()
                    .map(|raw| raw.parse::<toml::value::Datetime>())
                {
                    Some(Ok(datetime)) => toml::Value::Datetime(datetime),
                    _ => value.to_toml()?,
                }
            }
            Value::Tagged { value, .. } => value.to_toml()?,
        })
    }

    pub fn to_yaml(&self) -> Result<serde_yaml_ng::Value, AqError> {
        Ok(match self {
            Value::Null => serde_yaml_ng::Value::Null,
            Value::Bool(value) => serde_yaml_ng::Value::Bool(*value),
            Value::Integer(value) => serde_yaml_ng::Value::Number((*value).into()),
            Value::Decimal(value) => {
                let parsed = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(value.rendered())
                    .map_err(|error| {
                        AqError::UnsupportedOutputFormat(format!(
                            "failed to render YAML decimal value `{}`: {error}",
                            value.rendered()
                        ))
                    })?;
                match parsed {
                    serde_yaml_ng::Value::Number(_) => parsed,
                    _ => {
                        return Err(AqError::UnsupportedOutputFormat(format!(
                            "yaml did not accept decimal scalar `{}` as numeric output",
                            value.rendered()
                        )));
                    }
                }
            }
            Value::Float(value) if value.is_finite() => {
                let rendered = render_json_float(*value);
                let parsed = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&rendered).map_err(
                    |error| {
                        AqError::UnsupportedOutputFormat(format!(
                            "failed to render YAML float value `{rendered}`: {error}"
                        ))
                    },
                )?;
                match parsed {
                    serde_yaml_ng::Value::Number(_) => parsed,
                    _ => {
                        return Err(AqError::UnsupportedOutputFormat(format!(
                            "yaml did not accept float scalar `{rendered}` as numeric output"
                        )));
                    }
                }
            }
            Value::Float(value) => serde_yaml_ng::Value::Number((*value).into()),
            Value::String(value) => serde_yaml_ng::Value::String(value.clone()),
            Value::Array(values) => {
                serde_yaml_ng::Value::Sequence(values.iter().map(Value::to_yaml).collect::<Result<
                    Vec<_>,
                    _,
                >>(
                )?)
            }
            Value::Object(values) => {
                let mut out = serde_yaml_ng::Mapping::new();
                for (key, value) in values.iter() {
                    out.insert(serde_yaml_ng::Value::String(key.clone()), value.to_yaml()?);
                }
                serde_yaml_ng::Value::Mapping(out)
            }
            Value::Bytes(values) => serde_yaml_ng::Value::Sequence(
                values
                    .iter()
                    .map(|value| serde_yaml_ng::Value::Number(i64::from(*value).into()))
                    .collect(),
            ),
            Value::DateTime(_) | Value::Date(_) => serde_yaml_ng::Value::String(
                self.rendered_string()
                    .ok_or_else(|| AqError::message("failed to render string-like value"))?,
            ),
            Value::Tagged { tag, value } if tag == TOML_LOCAL_DATETIME_TAG => value.to_yaml()?,
            Value::Tagged { tag, value } => {
                serde_yaml_ng::Value::Tagged(Box::new(YamlTaggedValue {
                    tag: YamlTag::new(tag.clone()),
                    value: value.to_yaml()?,
                }))
            }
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

        Ok(Value::Tagged {
            tag: TOML_LOCAL_DATETIME_TAG.to_string(),
            value: Box::new(Value::String(raw)),
        })
    }
}

/// Stringifies scalar YAML mapping keys the way yq does when converting to JSON.
fn yaml_key_string(key: serde_yaml_ng::Value) -> Result<String, AqError> {
    match key {
        serde_yaml_ng::Value::String(key) => Ok(key),
        serde_yaml_ng::Value::Null => Ok("null".to_string()),
        serde_yaml_ng::Value::Bool(key) => Ok(key.to_string()),
        serde_yaml_ng::Value::Number(key) => Ok(key.to_string()),
        serde_yaml_ng::Value::Tagged(tagged) => yaml_key_string(tagged.value),
        serde_yaml_ng::Value::Sequence(_) | serde_yaml_ng::Value::Mapping(_) => Err(
            AqError::message("YAML mappings with sequence or mapping keys are not supported"),
        ),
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
                            "a".to_string(),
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
