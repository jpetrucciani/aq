use std::borrow::Cow;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use clap::ValueEnum;
use serde::ser::{Error as _, SerializeMap, SerializeSeq};
use serde::{Serialize, Serializer};

use crate::error::AqError;
use crate::value::{
    integral_float, parse_json_documents, parse_json_str, render_json_float, JsonDocumentReader,
    Value, JSON_DEPTH_LIMIT_MESSAGE,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Format {
    Json,
    Jsonl,
    Toml,
    Yaml,
    Csv,
    Tsv,
    Table,
}

impl fmt::Display for Format {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Format::Json => formatter.write_str("json"),
            Format::Jsonl => formatter.write_str("jsonl"),
            Format::Toml => formatter.write_str("toml"),
            Format::Yaml => formatter.write_str("yaml"),
            Format::Csv => formatter.write_str("csv"),
            Format::Tsv => formatter.write_str("tsv"),
            Format::Table => formatter.write_str("table"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum DetectConflictPolicy {
    WarnFallback,
    Extension,
    Sniff,
}

impl fmt::Display for DetectConflictPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DetectConflictPolicy::WarnFallback => formatter.write_str("warn-fallback"),
            DetectConflictPolicy::Extension => formatter.write_str("extension"),
            DetectConflictPolicy::Sniff => formatter.write_str("sniff"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Default)]
pub enum TabularCoercion {
    #[default]
    Strings,
    InferScalars,
}

impl fmt::Display for TabularCoercion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TabularCoercion::Strings => formatter.write_str("strings"),
            TabularCoercion::InferScalars => formatter.write_str("infer-scalars"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct InputDocument {
    pub value: Value,
    pub format: Format,
    /// File the document was read from; `None` for stdin and synthesized inputs.
    pub source: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutputTerminator {
    #[default]
    Newline,
    None,
    Nul,
}

impl OutputTerminator {
    pub(crate) fn as_bytes(self) -> &'static [u8] {
        self.as_str().as_bytes()
    }

    fn as_str(self) -> &'static str {
        match self {
            OutputTerminator::Newline => "\n",
            OutputTerminator::None => "",
            OutputTerminator::Nul => "\0",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonIndent {
    Spaces(u8),
    Tab,
}

impl Default for JsonIndent {
    fn default() -> Self {
        JsonIndent::Spaces(2)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RenderOptions {
    pub compact: bool,
    pub raw_output: bool,
    pub terminator: OutputTerminator,
    pub sort_keys: bool,
    pub json_indent: JsonIndent,
    /// jq's `-a`: escape every non-ASCII character in JSON strings.
    pub ascii_output: bool,
}

#[cfg(feature = "starlark")]
pub fn read_path(
    path: &Path,
    override_format: Option<Format>,
    raw_input: bool,
    detect_conflicts: DetectConflictPolicy,
) -> Result<Vec<InputDocument>, AqError> {
    read_path_with_tabular_coercion(
        path,
        override_format,
        raw_input,
        detect_conflicts,
        TabularCoercion::Strings,
    )
}

pub fn read_path_with_tabular_coercion(
    path: &Path,
    override_format: Option<Format>,
    raw_input: bool,
    detect_conflicts: DetectConflictPolicy,
    tabular_coercion: TabularCoercion,
) -> Result<Vec<InputDocument>, AqError> {
    let bytes = fs::read(path).map_err(|error| AqError::io(Some(path.to_path_buf()), error))?;
    read_bytes(
        Some(path.to_path_buf()),
        &bytes,
        override_format,
        raw_input,
        detect_conflicts,
        tabular_coercion,
    )
}

/// The documents in one input. JSON and JSONL are parsed one value at a time
/// as they are read, so evaluation can start before the whole input is parsed;
/// other formats are parsed up front.
pub struct DocumentReader {
    /// `None` when the input holds no documents.
    format: Option<Format>,
    source: Option<String>,
    peeked: Option<(Value, usize)>,
    documents: Documents,
}

enum Documents {
    /// Parsed up front; each carries the length of the whole input.
    Parsed(std::vec::IntoIter<InputDocument>, usize),
    Json(JsonDocumentReader),
    /// Lines `offset..end` of `text`, shared so the input can be split into
    /// chunks that are read independently.
    Jsonl {
        text: Arc<String>,
        offset: usize,
        end: usize,
        line_number: usize,
    },
}

impl Documents {
    fn next_value(&mut self) -> Option<Result<(Value, usize), AqError>> {
        match self {
            Documents::Parsed(documents, input_len) => documents
                .next()
                .map(|document| Ok((document.value, *input_len))),
            Documents::Json(reader) => reader.next_value().map(|parsed| {
                parsed.map_err(|message| AqError::ParseInput {
                    format: "json",
                    message,
                })
            }),
            Documents::Jsonl {
                text,
                offset,
                end: chunk_end,
                line_number,
            } => loop {
                if *offset >= *chunk_end {
                    return None;
                }
                let start = *offset;
                let end = text[start..*chunk_end]
                    .find('\n')
                    .map_or(*chunk_end, |index| start + index);
                *offset = end + 1;
                *line_number += 1;
                let line = text[start..end].trim();
                if line.is_empty() {
                    continue;
                }
                return Some(
                    parse_json_str(line)
                        .map(|value| (value, end - start))
                        .map_err(|error| AqError::ParseInput {
                            format: "jsonl",
                            message: format!("line {line_number}: {error}"),
                        }),
                );
            },
        }
    }

    fn into_text(self) -> Option<String> {
        match self {
            Documents::Parsed(..) => None,
            Documents::Json(reader) => Some(reader.into_text()),
            Documents::Jsonl { text, .. } => {
                Some(Arc::try_unwrap(text).unwrap_or_else(|text| (*text).clone()))
            }
        }
    }
}

impl DocumentReader {
    pub fn open_path(
        path: &Path,
        override_format: Option<Format>,
        raw_input: bool,
        detect_conflicts: DetectConflictPolicy,
        tabular_coercion: TabularCoercion,
    ) -> Result<Self, AqError> {
        let bytes = fs::read(path).map_err(|error| AqError::io(Some(path.to_path_buf()), error))?;
        let mut reader = Self::open(
            Some(path),
            bytes,
            override_format,
            raw_input,
            detect_conflicts,
            tabular_coercion,
        )?;
        reader.source = Some(path.display().to_string());
        Ok(reader)
    }

    pub fn open_stdin(
        override_format: Option<Format>,
        raw_input: bool,
        detect_conflicts: DetectConflictPolicy,
        tabular_coercion: TabularCoercion,
    ) -> Result<Self, AqError> {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut std::io::stdin(), &mut bytes)
            .map_err(|error| AqError::io(None, error))?;
        if bytes.is_empty() {
            return Ok(Self {
                format: None,
                source: None,
                peeked: None,
                documents: Documents::Parsed(Vec::new().into_iter(), 0),
            });
        }
        let mut reader = Self::open(
            None,
            bytes,
            override_format,
            raw_input,
            detect_conflicts,
            tabular_coercion,
        )?;
        // jq names stdin this way in `input_filename`.
        reader.source = Some("<stdin>".to_string());
        Ok(reader)
    }

    fn open(
        path: Option<&Path>,
        bytes: Vec<u8>,
        override_format: Option<Format>,
        raw_input: bool,
        detect_conflicts: DetectConflictPolicy,
        tabular_coercion: TabularCoercion,
    ) -> Result<Self, AqError> {
        let mut bytes = bytes;
        if !raw_input {
            if let Some(format) = streaming_format(path, &bytes, override_format, detect_conflicts)
            {
                match Self::open_streaming(bytes, format)? {
                    Ok(reader) => return Ok(reader),
                    Err(unread) => bytes = unread,
                }
            }
        }
        let input_len = bytes.len();
        let documents = read_bytes(
            path.map(Path::to_path_buf),
            &bytes,
            override_format,
            raw_input,
            detect_conflicts,
            tabular_coercion,
        )?;
        Ok(Self {
            format: documents.first().map(|document| document.format),
            source: None,
            peeked: None,
            documents: Documents::Parsed(documents.into_iter(), input_len),
        })
    }

    /// Starts reading `bytes` as `format`. Hands the bytes back when the first
    /// value does not parse, so the caller can fall back to whole-input
    /// detection and its error messages.
    fn open_streaming(bytes: Vec<u8>, format: Format) -> Result<Result<Self, Vec<u8>>, AqError> {
        let text = match String::from_utf8(bytes) {
            Ok(text) => text,
            Err(error) => return Ok(Err(error.into_bytes())),
        };
        let bom_len = text.len() - strip_utf8_bom(&text).len();
        let mut documents = match format {
            Format::Jsonl => Documents::Jsonl {
                end: text.len(),
                text: Arc::new(text),
                offset: bom_len,
                line_number: 0,
            },
            _ => {
                let mut text = text;
                text.drain(..bom_len);
                Documents::Json(JsonDocumentReader::new(text))
            }
        };
        match documents.next_value() {
            Some(Ok(first)) => Ok(Ok(Self {
                format: Some(format),
                source: None,
                peeked: Some(first),
                documents,
            })),
            None => Ok(Ok(Self {
                format: None,
                source: None,
                peeked: None,
                documents,
            })),
            // Too deep is a JSON error, not a sign the input is another format.
            Some(Err(AqError::ParseInput { message, .. }))
                if message.starts_with(JSON_DEPTH_LIMIT_MESSAGE) =>
            {
                Err(AqError::ParseInput {
                    format: "json",
                    message,
                })
            }
            Some(Err(_)) => Ok(Err(documents
                .into_text()
                .map(String::into_bytes)
                .unwrap_or_default())),
        }
    }

    /// The input's format, or `None` when it holds no documents.
    pub fn format(&self) -> Option<Format> {
        self.format
    }

    pub fn source(&self) -> Option<&str> {
        self.source.as_deref()
    }

    /// Whether this is JSONL input that `split_jsonl` can divide.
    pub fn is_jsonl(&self) -> bool {
        matches!(self.documents, Documents::Jsonl { .. })
    }

    /// The bytes of input not yet read.
    pub fn remaining_len(&self) -> usize {
        match &self.documents {
            Documents::Jsonl { offset, end, .. } => end.saturating_sub(*offset),
            Documents::Json(_) | Documents::Parsed(..) => 0,
        }
    }

    /// Splits JSONL input into readers over runs of whole lines of about
    /// `chunk_len` bytes, which together yield what this reader would, in
    /// order. Other inputs come back as a single reader.
    pub fn split_jsonl(self, chunk_len: usize) -> Vec<DocumentReader> {
        let Documents::Jsonl {
            text,
            offset,
            end,
            line_number,
        } = self.documents
        else {
            return vec![self];
        };
        let mut readers = Vec::new();
        let mut start = offset;
        let mut first_line = line_number;
        let mut peeked = self.peeked;
        while start < end || peeked.is_some() {
            let target = start.saturating_add(chunk_len.max(1)).min(end);
            let chunk_end = match text[target..end].find('\n') {
                Some(index) if target < end => target + index + 1,
                _ => end,
            };
            readers.push(DocumentReader {
                format: self.format,
                source: self.source.clone(),
                peeked: peeked.take(),
                documents: Documents::Jsonl {
                    text: Arc::clone(&text),
                    offset: start,
                    end: chunk_end,
                    line_number: first_line,
                },
            });
            first_line += text[start..chunk_end]
                .bytes()
                .filter(|byte| *byte == b'\n')
                .count();
            start = chunk_end;
        }
        readers
    }
}

impl Iterator for DocumentReader {
    /// A document and the length of the source text it was parsed from.
    type Item = Result<(Value, usize), AqError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(peeked) = self.peeked.take() {
            return Some(Ok(peeked));
        }
        self.documents.next_value()
    }
}

/// Picks JSON or JSONL for inputs that can be read one value at a time:
/// forced formats, `.json`/`.jsonl` files, and unnamed input that opens with
/// `{` or `[` and has no YAML `---` document marker. Everything else goes
/// through whole-input detection.
fn streaming_format(
    path: Option<&Path>,
    bytes: &[u8],
    override_format: Option<Format>,
    detect_conflicts: DetectConflictPolicy,
) -> Option<Format> {
    if let Some(format) = override_format {
        return matches!(format, Format::Json | Format::Jsonl).then_some(format);
    }
    match detect_format_from_extension(path) {
        Some(format) if detect_conflicts != DetectConflictPolicy::Sniff => {
            matches!(format, Format::Json | Format::Jsonl).then_some(format)
        }
        Some(_) => None,
        None => {
            let text = std::str::from_utf8(bytes).ok()?;
            let text = strip_utf8_bom(text);
            let yaml_document_marker = |line: &str| line == "---" || line.starts_with("--- ");
            if !text
                .trim_start_matches(|ch: char| ch.is_whitespace() || ch == '\u{1e}')
                .starts_with(['{', '['])
                || text.lines().map(str::trim_end).any(yaml_document_marker)
            {
                return None;
            }
            Some(if looks_like_jsonl(text) {
                Format::Jsonl
            } else {
                Format::Json
            })
        }
    }
}

pub fn render(values: &[Value], format: Format, options: RenderOptions) -> Result<String, AqError> {
    if options.raw_output {
        return render_raw(values, format, options);
    }
    render_non_raw(values, format, options)
}

#[cfg(any(test, feature = "starlark"))]
pub fn parse_text(input: &str, format: Format) -> Result<Vec<Value>, AqError> {
    parse_text_with_tabular_coercion(input, format, TabularCoercion::Strings)
}

#[cfg(any(test, feature = "starlark"))]
pub fn parse_text_with_tabular_coercion(
    input: &str,
    format: Format,
    tabular_coercion: TabularCoercion,
) -> Result<Vec<Value>, AqError> {
    parse_documents(input, format, tabular_coercion).map(|documents| {
        documents
            .into_iter()
            .map(|document| document.value)
            .collect()
    })
}

pub fn default_output_format(formats: &[Format]) -> Format {
    if formats.is_empty() {
        return Format::Json;
    }
    let first = formats[0];
    if formats.iter().all(|format| *format == first) {
        first
    } else {
        Format::Json
    }
}

pub fn detect_format_for_input(
    path: Option<&Path>,
    input: &str,
    detect_conflicts: DetectConflictPolicy,
) -> Format {
    resolve_detected_format(path, input, detect_conflicts, TabularCoercion::Strings).0
}

pub fn detect_format_from_path(path: &Path) -> Option<Format> {
    detect_format_from_extension(Some(path))
}

fn read_bytes(
    path: Option<PathBuf>,
    bytes: &[u8],
    override_format: Option<Format>,
    raw_input: bool,
    detect_conflicts: DetectConflictPolicy,
    tabular_coercion: TabularCoercion,
) -> Result<Vec<InputDocument>, AqError> {
    let input = std::str::from_utf8(bytes)
        .map_err(|error| AqError::message(format!("input is not valid UTF-8: {error}")))?;

    if raw_input {
        return Ok(input
            .lines()
            .map(|line| InputDocument {
                value: Value::String(line.to_string()),
                format: Format::Json,
                source: None,
            })
            .collect());
    }

    let Some(format) = override_format else {
        let (format, parsed) =
            resolve_detected_format(path.as_deref(), input, detect_conflicts, tabular_coercion);
        return match parsed {
            Some(documents) => Ok(documents),
            None => parse_documents(input, format, tabular_coercion),
        };
    };
    parse_documents(input, format, tabular_coercion)
}

/// Resolves the input format from the path extension and content sniffing, returning the
/// parsed documents when resolution already had to parse them.
fn resolve_detected_format(
    path: Option<&Path>,
    input: &str,
    detect_conflicts: DetectConflictPolicy,
    tabular_coercion: TabularCoercion,
) -> (Format, Option<Vec<InputDocument>>) {
    let input = strip_utf8_bom(input);
    let extension = detect_format_from_extension(path);
    let Some(extension) = extension else {
        return match sniff_format(input) {
            Some(sniffed) => sniffed.into_resolved(),
            None => (Format::Yaml, None),
        };
    };

    match detect_conflicts {
        DetectConflictPolicy::Extension => (extension, None),
        DetectConflictPolicy::WarnFallback => {
            if let Ok(documents) = parse_documents(input, extension, tabular_coercion) {
                return (extension, Some(documents));
            }
            match sniff_format(input) {
                Some(sniffed) if sniffed.format != extension => {
                    eprintln!(
                        "warning: detected content as {}, falling back from {extension}",
                        sniffed.format
                    );
                    sniffed.into_resolved()
                }
                _ => (extension, None),
            }
        }
        DetectConflictPolicy::Sniff => match sniff_format(input) {
            Some(sniffed) if formats_conflict(extension, sniffed.format, input) => {
                sniffed.into_resolved()
            }
            _ => (extension, None),
        },
    }
}

fn formats_conflict(extension: Format, sniffed: Format, input: &str) -> bool {
    if extension == sniffed {
        return false;
    }

    !matches!(
        (extension, sniffed),
        (Format::Jsonl, Format::Json) if is_single_json_record(input)
    )
}

fn is_single_json_record(input: &str) -> bool {
    let mut non_empty_lines = input.lines().map(str::trim).filter(|line| !line.is_empty());
    let Some(line) = non_empty_lines.next() else {
        return false;
    };
    if non_empty_lines.next().is_some() {
        return false;
    }
    parse_json_str(line).is_ok()
}

fn parse_documents(
    input: &str,
    format: Format,
    tabular_coercion: TabularCoercion,
) -> Result<Vec<InputDocument>, AqError> {
    let input = strip_utf8_bom(input);
    let values = match format {
        Format::Json => parse_json_documents(input).map_err(|error| AqError::ParseInput {
            format: "json",
            message: error,
        }),
        Format::Jsonl => {
            let mut documents = Vec::new();
            for (line_number, line) in input.lines().enumerate() {
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                let value = parse_json_str(line).map_err(|error| AqError::ParseInput {
                    format: "jsonl",
                    message: format!("line {}: {}", line_number + 1, error),
                })?;
                documents.push(InputDocument {
                    value,
                    format,
                    source: None,
                });
            }
            return Ok(documents);
        }
        Format::Toml => {
            let value =
                toml::from_str::<toml::Value>(input).map_err(|error| AqError::ParseInput {
                    format: "toml",
                    message: error.to_string(),
                })?;
            Ok(vec![Value::from_toml(value)?])
        }
        Format::Yaml => Value::from_yaml_str(input),
        Format::Csv => parse_csv_documents(input, tabular_coercion),
        Format::Tsv => parse_tsv_documents(input, tabular_coercion),
        Format::Table => Err(AqError::ParseInput {
            format: "table",
            message: "table is an output-only format".to_string(),
        }),
    }?;
    Ok(values
        .into_iter()
        .map(|value| InputDocument {
            value,
            format,
            source: None,
        })
        .collect())
}

fn strip_utf8_bom(input: &str) -> &str {
    input.strip_prefix('\u{FEFF}').unwrap_or(input)
}

fn detect_format_from_extension(path: Option<&Path>) -> Option<Format> {
    let extension = path
        .and_then(|path| path.extension())
        .and_then(|ext| ext.to_str())?;
    match extension {
        "json" => Some(Format::Json),
        "jsonl" | "ndjson" => Some(Format::Jsonl),
        "toml" => Some(Format::Toml),
        "yaml" | "yml" => Some(Format::Yaml),
        "csv" => Some(Format::Csv),
        "tsv" => Some(Format::Tsv),
        _ => None,
    }
}

struct SniffedFormat {
    format: Format,
    json: Option<Vec<Value>>,
}

impl SniffedFormat {
    fn new(format: Format) -> Self {
        Self { format, json: None }
    }

    fn into_resolved(self) -> (Format, Option<Vec<InputDocument>>) {
        let format = self.format;
        let documents = self.json.map(|values| {
            values
                .into_iter()
                .map(|value| InputDocument {
                    value,
                    format,
                    source: None,
                })
                .collect()
        });
        (format, documents)
    }
}

fn sniff_format(input: &str) -> Option<SniffedFormat> {
    if input.trim().is_empty() {
        return None;
    }
    if looks_like_jsonl(input) {
        return Some(SniffedFormat::new(Format::Jsonl));
    }

    if let Ok(values) = parse_json_documents(input) {
        return Some(SniffedFormat {
            format: Format::Json,
            json: Some(values),
        });
    }

    if toml::from_str::<toml::Value>(input).is_ok() {
        return Some(SniffedFormat::new(Format::Toml));
    }

    if looks_like_tsv(input) {
        return Some(SniffedFormat::new(Format::Tsv));
    }

    if looks_like_csv(input) {
        return Some(SniffedFormat::new(Format::Csv));
    }

    if looks_like_yaml(input) {
        return Some(SniffedFormat::new(Format::Yaml));
    }

    None
}

/// Two or more non-empty lines, each starting a JSON object or array.
fn looks_like_jsonl(input: &str) -> bool {
    let mut non_empty_lines = input.lines().map(str::trim).filter(|line| !line.is_empty());
    let starts_json_record = |line: &str| line.starts_with('{') || line.starts_with('[');
    match (non_empty_lines.next(), non_empty_lines.next()) {
        (Some(first), Some(second)) => {
            starts_json_record(first)
                && starts_json_record(second)
                && non_empty_lines.all(starts_json_record)
        }
        _ => false,
    }
}

fn render_non_raw(
    values: &[Value],
    format: Format,
    options: RenderOptions,
) -> Result<String, AqError> {
    let mut out = String::new();
    match format {
        Format::Json => return render_json_values(values, options, false),
        Format::Jsonl => return render_json_values(values, options, true),
        Format::Toml => {
            if values.len() != 1 {
                return Err(AqError::OutputShape {
                    format: Format::Toml,
                });
            }
            out.push_str(&render_toml_value(
                &prepare_output_value(&values[0], options.sort_keys),
                options,
            )?);
            out.push('\n');
        }
        Format::Yaml => {
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    out.push_str("---\n");
                }
                out.push_str(&render_yaml_value(&prepare_output_value(
                    value,
                    options.sort_keys,
                ))?);
            }
        }
        Format::Csv => {
            for value in values {
                out.push_str(&render_csv_row(value)?);
                out.push('\n');
            }
        }
        Format::Tsv => {
            for value in values {
                out.push_str(&render_tsv_row(value)?);
                out.push('\n');
            }
        }
        Format::Table => {
            let rendered = render_table(values, options)?;
            if !rendered.is_empty() {
                out.push_str(&rendered);
                out.push('\n');
            }
        }
    }
    Ok(out)
}

fn render_raw(values: &[Value], format: Format, options: RenderOptions) -> Result<String, AqError> {
    let render_value: fn(&Value, RenderOptions) -> Result<String, AqError> = match format {
        Format::Json => render_json_value,
        Format::Jsonl => render_jsonl_value,
        Format::Toml => |value, options| {
            render_toml_value(&prepare_output_value(value, options.sort_keys), options)
        },
        Format::Yaml => {
            |value, options| render_yaml_value(&prepare_output_value(value, options.sort_keys))
        }
        Format::Csv => |value, _| render_csv_row(value),
        Format::Tsv => |value, _| render_tsv_row(value),
        Format::Table => {
            return Err(AqError::message(
                "table output does not support --raw-output, --raw-output0, or --join-output",
            ))
        }
    };

    let mut out = String::new();
    for value in values {
        if let Some(value) = value.rendered_string() {
            if matches!(options.terminator, OutputTerminator::Nul) && value.contains('\0') {
                return Err(AqError::message(
                    "Cannot dump a string containing NUL with --raw-output0 option",
                ));
            }
            out.push_str(&value);
        } else {
            out.push_str(&render_value(value, options)?);
        }
        out.push_str(options.terminator.as_str());
    }
    Ok(out)
}

fn render_json_value(value: &Value, options: RenderOptions) -> Result<String, AqError> {
    let mut out = Vec::new();
    append_json_value(&mut out, value, options, false)?;
    String::from_utf8(out).map_err(|error| AqError::UnsupportedOutputFormat(error.to_string()))
}

fn render_jsonl_value(value: &Value, options: RenderOptions) -> Result<String, AqError> {
    let mut out = Vec::new();
    append_json_value(&mut out, value, options, true)?;
    String::from_utf8(out).map_err(|error| AqError::UnsupportedOutputFormat(error.to_string()))
}

fn render_json_values(
    values: &[Value],
    options: RenderOptions,
    compact: bool,
) -> Result<String, AqError> {
    let mut out = Vec::new();
    for value in values {
        append_json_value(&mut out, value, options, compact)?;
        out.push(b'\n');
    }
    String::from_utf8(out).map_err(|error| AqError::UnsupportedOutputFormat(error.to_string()))
}

/// Appends one JSON result line (`compact` for JSONL) to `out`.
pub(crate) fn append_json_line(
    out: &mut Vec<u8>,
    value: &Value,
    options: RenderOptions,
    compact: bool,
) -> Result<(), AqError> {
    append_json_value(out, value, options, compact)?;
    out.push(b'\n');
    Ok(())
}

fn append_json_value(
    out: &mut Vec<u8>,
    value: &Value,
    options: RenderOptions,
    compact: bool,
) -> Result<(), AqError> {
    let prepared = prepare_output_value(value, options.sort_keys);
    let json = JsonOutput(&prepared);
    let result = if compact || options.compact {
        let formatter = JqFormatter {
            inner: serde_json::ser::CompactFormatter,
            ascii: options.ascii_output,
        };
        json.serialize(&mut serde_json::Serializer::with_formatter(out, formatter))
    } else {
        let indent_bytes = match options.json_indent {
            JsonIndent::Spaces(width) => vec![b' '; usize::from(width)],
            JsonIndent::Tab => vec![b'\t'],
        };
        let formatter = JqFormatter {
            inner: serde_json::ser::PrettyFormatter::with_indent(&indent_bytes),
            ascii: options.ascii_output,
        };
        json.serialize(&mut serde_json::Serializer::with_formatter(out, formatter))
    };
    result.map_err(|error| AqError::UnsupportedOutputFormat(error.to_string()))
}

/// serde_json's formatting, plus jq's escaping of DEL (U+007F) in strings
/// (and of all non-ASCII with `ascii`) and its `-0` for negative zero.
struct JqFormatter<F> {
    inner: F,
    ascii: bool,
}

impl<F: serde_json::ser::Formatter> serde_json::ser::Formatter for JqFormatter<F> {
    fn write_f64<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        value: f64,
    ) -> std::io::Result<()> {
        if value == 0.0 && value.is_sign_negative() {
            return writer.write_all(b"-0");
        }
        self.inner.write_f64(writer, value)
    }

    fn write_string_fragment<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> std::io::Result<()> {
        let mut start = 0;
        for (index, ch) in fragment.char_indices() {
            if ch != '\u{7f}' && (ch.is_ascii() || !self.ascii) {
                continue;
            }
            writer.write_all(&fragment.as_bytes()[start..index])?;
            let mut units = [0u16; 2];
            for unit in ch.encode_utf16(&mut units) {
                write!(writer, "\\u{unit:04x}")?;
            }
            start = index + ch.len_utf8();
        }
        writer.write_all(&fragment.as_bytes()[start..])
    }

    fn begin_array<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.inner.begin_array(writer)
    }

    fn end_array<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.inner.end_array(writer)
    }

    fn begin_array_value<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> std::io::Result<()> {
        self.inner.begin_array_value(writer, first)
    }

    fn end_array_value<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
    ) -> std::io::Result<()> {
        self.inner.end_array_value(writer)
    }

    fn begin_object<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.inner.begin_object(writer)
    }

    fn end_object<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.inner.end_object(writer)
    }

    fn begin_object_key<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> std::io::Result<()> {
        self.inner.begin_object_key(writer, first)
    }

    fn begin_object_value<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
    ) -> std::io::Result<()> {
        self.inner.begin_object_value(writer)
    }

    fn end_object_value<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
    ) -> std::io::Result<()> {
        self.inner.end_object_value(writer)
    }
}

struct JsonOutput<'a>(&'a Value);

impl Serialize for JsonOutput<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self.0 {
            Value::Null => serializer.serialize_unit(),
            Value::Bool(value) => serializer.serialize_bool(*value),
            Value::Integer(value) => serializer.serialize_i64(*value),
            // The rendered text is already a valid JSON number; parsing it
            // into a `Number` would lowercase `1E-7` and turn `-0` into `0`.
            Value::Decimal(value) => {
                serde_json::Number::from_string_unchecked(value.rendered().to_string())
                    .serialize(serializer)
            }
            Value::Float(value) if value.is_finite() => match integral_float(*value) {
                Some(integer) => serializer.serialize_i64(integer),
                None => serializer.serialize_f64(*value),
            },
            Value::Float(value) if value.is_nan() => serializer.serialize_unit(),
            Value::Float(value) => render_json_float(*value)
                .parse::<serde_json::Number>()
                .map_err(S::Error::custom)?
                .serialize(serializer),
            Value::String(value) => serializer.serialize_str(value),
            Value::Array(values) => {
                let mut sequence = serializer.serialize_seq(Some(values.len()))?;
                for value in values.iter() {
                    sequence.serialize_element(&JsonOutput(value))?;
                }
                sequence.end()
            }
            Value::Object(values) => {
                let mut map = serializer.serialize_map(Some(values.len()))?;
                for (key, value) in values.iter() {
                    map.serialize_entry(key, &JsonOutput(value))?;
                }
                map.end()
            }
            Value::Bytes(value) => value.serialize(serializer),
            Value::DateTime(_) | Value::Date(_) => self
                .0
                .rendered_string()
                .ok_or_else(|| S::Error::custom("failed to render string-like value"))?
                .serialize(serializer),
            Value::Tagged { value, .. } => JsonOutput(value).serialize(serializer),
        }
    }
}

fn render_toml_value(value: &Value, options: RenderOptions) -> Result<String, AqError> {
    let value = value.to_toml()?;
    let toml::Value::Table(_) = value else {
        return Err(AqError::UnsupportedOutputFormat(
            "toml output requires an object at the document root".to_string(),
        ));
    };

    let mut out = if options.compact {
        toml::to_string(&value)
    } else {
        toml::to_string_pretty(&value)
    }
    .map_err(|error| AqError::UnsupportedOutputFormat(error.to_string()))?;
    if out.ends_with('\n') {
        out.pop();
    }
    Ok(out)
}

fn render_yaml_value(value: &Value) -> Result<String, AqError> {
    if let Value::Decimal(value) = value.untagged() {
        return Ok(format!("{}\n", value.rendered()));
    }
    serde_yaml_ng::to_string(&value.to_yaml()?)
        .map_err(|error| AqError::UnsupportedOutputFormat(error.to_string()))
}

fn prepare_output_value(value: &Value, sort_keys: bool) -> Cow<'_, Value> {
    if sort_keys {
        Cow::Owned(value.sort_object_keys(true))
    } else {
        Cow::Borrowed(value)
    }
}

fn parse_csv_documents(
    input: &str,
    tabular_coercion: TabularCoercion,
) -> Result<Vec<Value>, AqError> {
    let mut rows = Vec::new();
    let mut row = Vec::new();
    let mut field = String::new();
    let mut chars = input.chars().peekable();
    let mut in_quotes = false;
    let mut closed_quote = false;
    let mut quoted_field = false;
    let mut row_started = false;

    while let Some(ch) = chars.next() {
        if in_quotes {
            match ch {
                '"' => {
                    if matches!(chars.peek(), Some('"')) {
                        field.push('"');
                        let _ = chars.next();
                    } else {
                        in_quotes = false;
                        closed_quote = true;
                    }
                }
                other => field.push(other),
            }
            continue;
        }

        match ch {
            '"' if field.is_empty() => {
                in_quotes = true;
                quoted_field = true;
                row_started = true;
            }
            '"' => {
                return Err(AqError::ParseInput {
                    format: "csv",
                    message: "unexpected quote in unquoted field".to_string(),
                });
            }
            ',' => {
                row.push(std::mem::take(&mut field));
                closed_quote = false;
                quoted_field = false;
                row_started = true;
            }
            '\n' => {
                finalize_csv_row(
                    &mut rows,
                    &mut row,
                    &mut field,
                    quoted_field,
                    row_started,
                    tabular_coercion,
                );
                closed_quote = false;
                quoted_field = false;
                row_started = false;
            }
            '\r' => {
                if matches!(chars.peek(), Some('\n')) {
                    let _ = chars.next();
                }
                finalize_csv_row(
                    &mut rows,
                    &mut row,
                    &mut field,
                    quoted_field,
                    row_started,
                    tabular_coercion,
                );
                closed_quote = false;
                quoted_field = false;
                row_started = false;
            }
            other => {
                if closed_quote {
                    return Err(AqError::ParseInput {
                        format: "csv",
                        message: "unexpected characters after closing quote".to_string(),
                    });
                }
                field.push(other);
                row_started = true;
            }
        }
    }

    if in_quotes {
        return Err(AqError::ParseInput {
            format: "csv",
            message: "unterminated quoted field".to_string(),
        });
    }

    finalize_csv_row(
        &mut rows,
        &mut row,
        &mut field,
        quoted_field,
        row_started,
        tabular_coercion,
    );

    Ok(rows)
}

fn finalize_csv_row(
    rows: &mut Vec<Value>,
    row: &mut Vec<String>,
    field: &mut String,
    quoted_field: bool,
    row_started: bool,
    tabular_coercion: TabularCoercion,
) {
    if !row_started && row.is_empty() && field.is_empty() && !quoted_field {
        return;
    }
    row.push(std::mem::take(field));
    rows.push(csv_row_value(std::mem::take(row), tabular_coercion));
}

fn parse_tsv_documents(
    input: &str,
    tabular_coercion: TabularCoercion,
) -> Result<Vec<Value>, AqError> {
    let mut rows = Vec::new();
    for (line_number, raw_line) in input.lines().enumerate() {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        let mut fields = Vec::new();
        for field in line.split('\t') {
            fields.push(parse_tsv_field(field, line_number + 1)?);
        }
        rows.push(csv_row_value(fields, tabular_coercion));
    }
    Ok(rows)
}

fn parse_tsv_field(field: &str, line_number: usize) -> Result<String, AqError> {
    let mut out = String::new();
    let mut chars = field.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }

        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('\\') => out.push('\\'),
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => {
                return Err(AqError::ParseInput {
                    format: "tsv",
                    message: format!("line {line_number}: trailing escape"),
                });
            }
        }
    }
    Ok(out)
}

fn looks_like_csv(input: &str) -> bool {
    let Ok(rows) = parse_csv_documents(input, TabularCoercion::Strings) else {
        return false;
    };
    has_consistent_tabular_shape(&rows) && input.contains(',')
}

fn looks_like_tsv(input: &str) -> bool {
    let Ok(rows) = parse_tsv_documents(input, TabularCoercion::Strings) else {
        return false;
    };
    has_consistent_tabular_shape(&rows) && input.contains('\t')
}

fn looks_like_yaml(input: &str) -> bool {
    let has_yaml_marker = input.lines().map(str::trim).any(|line| {
        line == "---"
            || line == "..."
            || line.starts_with("- ")
            || line.contains(": ")
            || line.ends_with(':')
    });
    has_yaml_marker && Value::from_yaml_str(input).is_ok()
}

fn has_consistent_tabular_shape(rows: &[Value]) -> bool {
    if rows.len() < 2 {
        return false;
    }

    let Some(width) = rows.first().and_then(row_width) else {
        return false;
    };
    width >= 2 && rows.iter().all(|row| row_width(row) == Some(width))
}

fn row_width(row: &Value) -> Option<usize> {
    match row {
        Value::Array(values) => Some(values.len()),
        _ => None,
    }
}

fn csv_row_value(fields: Vec<String>, tabular_coercion: TabularCoercion) -> Value {
    Value::array(
        fields
            .into_iter()
            .map(|field| coerce_tabular_field(field, tabular_coercion))
            .collect(),
    )
}

fn coerce_tabular_field(field: String, tabular_coercion: TabularCoercion) -> Value {
    match tabular_coercion {
        TabularCoercion::Strings => Value::String(field),
        TabularCoercion::InferScalars => infer_tabular_scalar(field),
    }
}

fn infer_tabular_scalar(field: String) -> Value {
    if field.is_empty() {
        return Value::String(field);
    }

    let Ok(value) = parse_json_str(&field) else {
        return Value::String(field);
    };

    match value.untagged() {
        Value::Null | Value::Bool(_) | Value::Integer(_) | Value::Decimal(_) | Value::Float(_) => {
            value
        }
        _ => Value::String(field),
    }
}

fn render_csv_row(value: &Value) -> Result<String, AqError> {
    let row = expect_tabular_row("csv", value)?;
    let mut out = String::new();
    for (index, value) in row.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&render_csv_field(value)?);
    }
    Ok(out)
}

fn render_csv_field(value: &Value) -> Result<String, AqError> {
    match value {
        Value::Null => Ok(String::new()),
        Value::String(_) | Value::DateTime(_) | Value::Date(_) => {
            let escaped = render_scalar_text(value)?.replace('"', "\"\"");
            Ok(format!("\"{escaped}\""))
        }
        Value::Bool(_) | Value::Integer(_) | Value::Decimal(_) | Value::Float(_) => {
            render_scalar_text(value)
        }
        other => Err(AqError::UnsupportedOutputFormat(format!(
            "{} is not valid in a csv row",
            value_kind(other)
        ))),
    }
}

fn render_tsv_row(value: &Value) -> Result<String, AqError> {
    let row = expect_tabular_row("tsv", value)?;
    let mut out = String::new();
    for (index, value) in row.iter().enumerate() {
        if index > 0 {
            out.push('\t');
        }
        out.push_str(&render_tsv_field(value)?);
    }
    Ok(out)
}

fn render_tsv_field(value: &Value) -> Result<String, AqError> {
    match value {
        Value::Null => Ok(String::new()),
        Value::String(_) | Value::DateTime(_) | Value::Date(_) => {
            let mut out = String::new();
            for ch in render_scalar_text(value)?.chars() {
                match ch {
                    '\t' => out.push_str("\\t"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\\' => out.push_str("\\\\"),
                    other => out.push(other),
                }
            }
            Ok(out)
        }
        Value::Bool(_) | Value::Integer(_) | Value::Decimal(_) | Value::Float(_) => {
            render_scalar_text(value)
        }
        other => Err(AqError::UnsupportedOutputFormat(format!(
            "{} is not valid in a tsv row",
            value_kind(other)
        ))),
    }
}

fn expect_tabular_row<'a>(format: &str, value: &'a Value) -> Result<&'a [Value], AqError> {
    match value.untagged() {
        Value::Array(values) => Ok(values),
        other => Err(AqError::UnsupportedOutputFormat(format!(
            "{format} output requires each result to be an array, got {}",
            value_kind(other)
        ))),
    }
}

fn render_scalar_text(value: &Value) -> Result<String, AqError> {
    if let Some(value) = value.rendered_string() {
        return Ok(value);
    }
    match value.untagged() {
        Value::Null | Value::Bool(_) | Value::Integer(_) | Value::Decimal(_) | Value::Float(_) => {
            serde_json::to_string(&value.to_json()?).map_err(|error| {
                AqError::UnsupportedOutputFormat(format!("failed to render scalar value: {error}"))
            })
        }
        other => Err(AqError::UnsupportedOutputFormat(format!(
            "{} is not valid in a scalar field",
            value_kind(other)
        ))),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableRowFamily {
    Object,
    Array,
    Scalar,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableAlignment {
    Left,
    Right,
}

fn render_table(values: &[Value], options: RenderOptions) -> Result<String, AqError> {
    let rows = table_rows(values, options.sort_keys);
    if rows.is_empty() {
        return Ok(String::new());
    }

    match detect_table_row_family(&rows)? {
        TableRowFamily::Object => render_object_table(&rows),
        TableRowFamily::Array => render_array_table(&rows),
        TableRowFamily::Scalar => render_scalar_table(&rows),
    }
}

fn table_rows(values: &[Value], sort_keys: bool) -> Vec<Value> {
    let prepared = values
        .iter()
        .map(|value| prepare_output_value(value, sort_keys).into_owned())
        .collect::<Vec<_>>();

    if prepared.len() == 1 {
        if let Value::Array(rows) = prepared[0].untagged() {
            if should_expand_table_rows(rows) {
                return rows.to_vec();
            }
        }
    }

    prepared
}

fn should_expand_table_rows(rows: &[Value]) -> bool {
    !rows.is_empty()
        && rows.iter().all(|row| {
            matches!(
                row.untagged(),
                Value::Object(_) | Value::Array(_) | Value::Null
            )
        })
        && rows
            .iter()
            .any(|row| matches!(row.untagged(), Value::Object(_) | Value::Array(_)))
}

fn detect_table_row_family(rows: &[Value]) -> Result<TableRowFamily, AqError> {
    let mut family = None;

    for row in rows {
        let row_family = match row.untagged() {
            Value::Object(_) => Some(TableRowFamily::Object),
            Value::Array(_) => Some(TableRowFamily::Array),
            Value::Null => None,
            _ => Some(TableRowFamily::Scalar),
        };

        let Some(row_family) = row_family else {
            continue;
        };

        match family {
            None => family = Some(row_family),
            Some(existing) if existing == row_family => {}
            Some(existing) => {
                return Err(AqError::UnsupportedOutputFormat(format!(
                    "table output requires rows with a consistent shape, got {} alongside {} rows",
                    value_kind(row),
                    table_row_family_name(existing)
                )))
            }
        }
    }

    Ok(family.unwrap_or(TableRowFamily::Scalar))
}

fn table_row_family_name(family: TableRowFamily) -> &'static str {
    match family {
        TableRowFamily::Object => "object",
        TableRowFamily::Array => "array",
        TableRowFamily::Scalar => "scalar",
    }
}

fn render_object_table(rows: &[Value]) -> Result<String, AqError> {
    let mut headers = indexmap::IndexMap::<String, ()>::new();
    for row in rows {
        if let Value::Object(fields) = row.untagged() {
            for key in fields.keys() {
                headers.entry(key.clone()).or_insert(());
            }
        }
    }

    let headers = headers.into_keys().collect::<Vec<_>>();
    let mut rendered_rows = Vec::with_capacity(rows.len());
    let mut column_kinds = vec![None; headers.len()];
    for row in rows {
        let mut cells = vec![String::new(); headers.len()];
        if let Value::Object(fields) = row.untagged() {
            for (index, header) in headers.iter().enumerate() {
                if let Some(value) = fields.get(header) {
                    cells[index] = render_table_cell(value)?;
                    column_kinds[index] = merge_table_column_kind(column_kinds[index], value);
                }
            }
        }
        rendered_rows.push(cells);
    }

    Ok(render_text_table(
        Some(headers),
        rendered_rows,
        table_alignments(&column_kinds),
    ))
}

fn render_array_table(rows: &[Value]) -> Result<String, AqError> {
    let width = rows
        .iter()
        .filter_map(|row| match row.untagged() {
            Value::Array(values) => Some(values.len()),
            Value::Null => Some(0),
            _ => None,
        })
        .max()
        .unwrap_or(0);

    let headers = (0..width)
        .map(|index| index.to_string())
        .collect::<Vec<_>>();
    let mut rendered_rows = Vec::with_capacity(rows.len());
    let mut column_kinds = vec![None; width];
    for row in rows {
        let mut cells = vec![String::new(); width];
        if let Value::Array(values) = row.untagged() {
            for (index, value) in values.iter().enumerate() {
                cells[index] = render_table_cell(value)?;
                column_kinds[index] = merge_table_column_kind(column_kinds[index], value);
            }
        }
        rendered_rows.push(cells);
    }

    Ok(render_text_table(
        Some(headers),
        rendered_rows,
        table_alignments(&column_kinds),
    ))
}

fn render_scalar_table(rows: &[Value]) -> Result<String, AqError> {
    let mut column_kind = None;
    let rendered_rows = rows
        .iter()
        .map(|row| {
            column_kind = merge_table_column_kind(column_kind, row);
            render_table_cell(row).map(|value| vec![value])
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(render_text_table(
        Some(vec!["value".to_string()]),
        rendered_rows,
        vec![table_alignment_for_kind(column_kind)],
    ))
}

fn render_table_cell(value: &Value) -> Result<String, AqError> {
    let text = render_scalar_text(value)?;
    Ok(escape_table_text(&text))
}

fn escape_table_text(text: &str) -> String {
    let mut escaped = String::new();
    for ch in text.chars() {
        match ch {
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            other => escaped.push(other),
        }
    }
    escaped
}

fn render_text_table(
    headers: Option<Vec<String>>,
    rows: Vec<Vec<String>>,
    alignments: Vec<TableAlignment>,
) -> String {
    let column_count = headers
        .as_ref()
        .map(|headers| headers.len())
        .or_else(|| rows.first().map(Vec::len))
        .unwrap_or(0);

    if column_count == 0 {
        return String::new();
    }

    let mut widths = vec![0; column_count];
    if let Some(headers) = &headers {
        for (index, header) in headers.iter().enumerate() {
            widths[index] = display_width(header);
        }
    }
    for row in &rows {
        for (index, cell) in row.iter().enumerate() {
            widths[index] = widths[index].max(display_width(cell));
        }
    }

    let mut lines = Vec::new();
    if let Some(headers) = headers {
        lines.push(render_table_line(&headers, &widths, &alignments));
        lines.push(
            widths
                .iter()
                .map(|width| "-".repeat(*width))
                .collect::<Vec<_>>()
                .join("  "),
        );
    }
    lines.extend(
        rows.iter()
            .map(|row| render_table_line(row, &widths, &alignments)),
    );

    lines.join("\n")
}

fn render_table_line(cells: &[String], widths: &[usize], alignments: &[TableAlignment]) -> String {
    let mut out = String::new();
    for (index, cell) in cells.iter().enumerate() {
        if index > 0 {
            out.push_str("  ");
        }
        let padding = widths[index].saturating_sub(display_width(cell));
        match alignments[index] {
            TableAlignment::Left => {
                out.push_str(cell);
                if index + 1 < cells.len() {
                    write_padding(&mut out, padding);
                }
            }
            TableAlignment::Right => {
                write_padding(&mut out, padding);
                out.push_str(cell);
            }
        }
    }
    out
}

fn write_padding(out: &mut String, count: usize) {
    for _ in 0..count {
        out.push(' ');
    }
}

fn display_width(text: &str) -> usize {
    text.chars().count()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableColumnKind {
    Numeric,
    Other,
}

fn merge_table_column_kind(
    kind: Option<TableColumnKind>,
    value: &Value,
) -> Option<TableColumnKind> {
    match value.untagged() {
        Value::Null => kind,
        Value::Integer(_) | Value::Decimal(_) | Value::Float(_) => {
            kind.or(Some(TableColumnKind::Numeric))
        }
        _ => Some(TableColumnKind::Other),
    }
}

fn table_alignments(kinds: &[Option<TableColumnKind>]) -> Vec<TableAlignment> {
    kinds
        .iter()
        .copied()
        .map(table_alignment_for_kind)
        .collect()
}

fn table_alignment_for_kind(kind: Option<TableColumnKind>) -> TableAlignment {
    match kind {
        Some(TableColumnKind::Numeric) => TableAlignment::Right,
        Some(TableColumnKind::Other) | None => TableAlignment::Left,
    }
}

fn value_kind(value: &Value) -> &'static str {
    match value.untagged() {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Integer(_) | Value::Decimal(_) | Value::Float(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
        Value::Bytes(_) => "bytes",
        Value::DateTime(_) => "datetime",
        Value::Date(_) => "date",
        Value::Tagged { value, .. } => value_kind(value),
    }
}

#[cfg(test)]
mod tests {
    use crate::format::{
        detect_format_for_input, parse_text, parse_text_with_tabular_coercion, read_bytes, render,
        render_json_value, render_jsonl_value, sniff_format, DetectConflictPolicy, Format,
        RenderOptions, TabularCoercion,
    };
    use crate::value::{DecimalValue, Value};
    use std::path::Path;

    #[test]
    fn parses_csv_rows_with_quotes_and_embedded_newlines() {
        let values = parse_text(
            "\"name\",\"note\"\n\"alice\",\"line 1\nline 2\"\n",
            Format::Csv,
        )
        .expect("csv should parse");
        assert_eq!(
            values,
            vec![
                Value::array(vec![
                    Value::String("name".to_string()),
                    Value::String("note".to_string())
                ]),
                Value::array(vec![
                    Value::String("alice".to_string()),
                    Value::String("line 1\nline 2".to_string())
                ])
            ]
        );
    }

    #[test]
    fn parses_tsv_escapes() {
        let values = parse_text("alice\ta\\tb\tline\\n2\tbackslash\\\\x\n", Format::Tsv)
            .expect("tsv should parse");
        assert_eq!(
            values,
            vec![Value::array(vec![
                Value::String("alice".to_string()),
                Value::String("a\tb".to_string()),
                Value::String("line\n2".to_string()),
                Value::String("backslash\\x".to_string())
            ])]
        );
    }

    #[test]
    fn infers_scalar_csv_fields_when_requested() {
        let values = parse_text_with_tabular_coercion(
            include_str!("../tests/fixtures/infer_scalars.csv"),
            Format::Csv,
            TabularCoercion::InferScalars,
        )
        .expect("csv should parse");
        assert_eq!(
            values,
            vec![Value::array(vec![
                Value::Integer(1),
                Value::Bool(true),
                Value::Null,
                Value::from_json(serde_json::json!(1.25)).expect("value should parse"),
                Value::String("{}".to_string()),
                Value::String("[1]".to_string()),
                Value::String("x".to_string()),
            ])]
        );
    }

    #[test]
    fn infers_scalar_tsv_fields_when_requested() {
        let values = parse_text_with_tabular_coercion(
            include_str!("../tests/fixtures/infer_scalars.tsv"),
            Format::Tsv,
            TabularCoercion::InferScalars,
        )
        .expect("tsv should parse");
        assert_eq!(
            values,
            vec![Value::array(vec![
                Value::Integer(1),
                Value::Bool(true),
                Value::Null,
                Value::from_json(serde_json::json!(1.25)).expect("value should parse"),
                Value::String("{}".to_string()),
                Value::String("[1]".to_string()),
                Value::String("x".to_string()),
            ])]
        );
    }

    #[test]
    fn parses_json_with_utf8_bom() {
        let values =
            parse_text("\u{FEFF}\"byte order mark\"\n", Format::Json).expect("json should parse");
        assert_eq!(values, vec![Value::String("byte order mark".to_string())]);
    }

    #[test]
    fn rejects_unterminated_csv_quotes() {
        let error = parse_text("\"alice", Format::Csv).expect_err("csv should fail");
        assert!(error.to_string().contains("unterminated quoted field"));
    }

    #[test]
    fn preserves_yaml_tags_on_parse_and_render() {
        let values = parse_text("value: !Thing x\n", Format::Yaml).expect("yaml should parse");
        assert_eq!(
            values,
            vec![Value::object(crate::value::ObjectMap::from_iter([(
                "value".to_string(),
                Value::Tagged {
                    tag: "!Thing".to_string(),
                    value: Box::new(Value::String("x".to_string())),
                }
            )]))]
        );

        let rendered = crate::format::render(
            &values,
            Format::Yaml,
            crate::format::RenderOptions::default(),
        )
        .expect("yaml should render");
        assert!(rendered.contains("!Thing"));
    }

    #[test]
    fn sniffs_tabular_formats_conservatively() {
        assert_eq!(
            detect_format_for_input(
                None,
                "{\"name\":\"alice\"}\n{\"name\":\"bob\"}\n",
                DetectConflictPolicy::Sniff
            ),
            Format::Jsonl
        );
        assert_eq!(
            detect_format_for_input(None, "a,b\nc,d\n", DetectConflictPolicy::Sniff),
            Format::Csv
        );
        assert_eq!(
            detect_format_for_input(None, "a\tb\nc\td\n", DetectConflictPolicy::Sniff),
            Format::Tsv
        );
        assert_eq!(
            detect_format_for_input(
                None,
                "name: alice\nrole: admin\n",
                DetectConflictPolicy::Sniff
            ),
            Format::Yaml
        );
    }

    #[test]
    fn does_not_sniff_blank_input_as_toml() {
        assert!(sniff_format(" \n\t\r\n").is_none());
    }

    #[test]
    fn parses_sniffed_json_after_bom_and_whitespace() {
        let documents = read_bytes(
            None,
            "\u{FEFF}  {\"name\":\"alice\"}\n".as_bytes(),
            None,
            false,
            DetectConflictPolicy::WarnFallback,
            TabularCoercion::Strings,
        )
        .expect("json should parse");
        assert_eq!(documents.len(), 1);
        assert_eq!(documents[0].format, Format::Json);
        assert_eq!(
            documents[0].value,
            Value::object(crate::value::ObjectMap::from_iter([(
                "name".to_string(),
                Value::String("alice".to_string())
            )]))
        );
    }

    #[test]
    fn direct_json_output_matches_value_conversion() {
        let datetime = chrono::DateTime::parse_from_rfc3339("2026-09-23T12:34:56Z")
            .expect("datetime should parse")
            .with_timezone(&chrono::Utc);
        let date = chrono::NaiveDate::from_ymd_opt(2026, 9, 23).expect("date should parse");
        let value = Value::object(crate::value::ObjectMap::from_iter([
            (
                "numbers".to_string(),
                Value::array(vec![
                    Value::Decimal(
                        DecimalValue::parse("123456789012345678901234567890.125")
                            .expect("decimal should parse"),
                    ),
                    Value::Float(-0.0),
                    Value::Float(f64::NAN),
                    Value::Float(f64::INFINITY),
                ]),
            ),
            ("bytes".to_string(), Value::Bytes(vec![0, 127, 255])),
            (
                "text".to_string(),
                Value::String("quote\" and newline\n".to_string()),
            ),
            ("datetime".to_string(), Value::DateTime(datetime)),
            ("date".to_string(), Value::Date(date)),
            (
                "tagged".to_string(),
                Value::Tagged {
                    tag: "!Example".to_string(),
                    value: Box::new(Value::array(vec![Value::Null, Value::Bool(true)])),
                },
            ),
        ]));

        for sort_keys in [false, true] {
            let prepared = if sort_keys {
                value.sort_object_keys(true)
            } else {
                value.clone()
            };
            let json = prepared.to_json().expect("value should convert to JSON");
            let compact = RenderOptions {
                compact: true,
                sort_keys,
                ..RenderOptions::default()
            };
            assert_eq!(
                render_json_value(&value, compact).expect("JSON should render"),
                serde_json::to_string(&json).expect("JSON should serialize")
            );
            assert_eq!(
                render_jsonl_value(&value, compact).expect("JSONL should render"),
                serde_json::to_string(&json).expect("JSON should serialize")
            );
            assert_eq!(
                render_json_value(
                    &value,
                    RenderOptions {
                        sort_keys,
                        ..RenderOptions::default()
                    }
                )
                .expect("pretty JSON should render"),
                serde_json::to_string_pretty(&json).expect("JSON should serialize")
            );
        }

        let rendered = render(
            &[value.clone(), Value::Null],
            Format::Jsonl,
            RenderOptions::default(),
        )
        .expect("JSONL results should render");
        let expected = format!(
            "{}\nnull\n",
            serde_json::to_string(&value.to_json().expect("value should convert to JSON"))
                .expect("JSON should serialize")
        );
        assert_eq!(rendered, expected);
    }

    #[test]
    fn keeps_single_json_record_jsonl_extensions_without_conflict() {
        let path = Path::new("data.jsonl");
        let input = "{\"name\":\"alice\"}\n";
        assert_eq!(
            detect_format_for_input(Some(path), input, DetectConflictPolicy::WarnFallback),
            Format::Jsonl
        );
        assert_eq!(
            detect_format_for_input(Some(path), input, DetectConflictPolicy::Sniff),
            Format::Jsonl
        );
    }

    #[test]
    fn sniffs_toml_section_headers_as_toml_instead_of_json() {
        let path = Path::new("Cargo.toml");
        let input = "[package]\nname = \"aq\"\nversion = \"0.1.0\"\n";
        assert_eq!(
            detect_format_for_input(Some(path), input, DetectConflictPolicy::WarnFallback),
            Format::Toml
        );
        assert_eq!(
            detect_format_for_input(Some(path), input, DetectConflictPolicy::Sniff),
            Format::Toml
        );
    }

    #[test]
    fn renders_object_table_output() {
        let rendered = render(
            &[
                Value::object(crate::value::ObjectMap::from_iter([
                    ("name".to_string(), Value::String("alice".to_string())),
                    ("role".to_string(), Value::String("admin".to_string())),
                ])),
                Value::object(crate::value::ObjectMap::from_iter([
                    ("name".to_string(), Value::String("bob".to_string())),
                    ("role".to_string(), Value::String("ops".to_string())),
                ])),
            ],
            Format::Table,
            RenderOptions::default(),
        )
        .expect("table should render");
        assert_eq!(
            rendered,
            "name   role\n-----  -----\nalice  admin\nbob    ops\n"
        );
    }

    #[test]
    fn renders_single_array_of_objects_as_table_rows() {
        let rendered = render(
            &[Value::array(vec![
                Value::object(crate::value::ObjectMap::from_iter([
                    ("name".to_string(), Value::String("alice".to_string())),
                    ("role".to_string(), Value::String("admin".to_string())),
                ])),
                Value::object(crate::value::ObjectMap::from_iter([
                    ("name".to_string(), Value::String("bob".to_string())),
                    ("role".to_string(), Value::String("ops".to_string())),
                ])),
            ])],
            Format::Table,
            RenderOptions::default(),
        )
        .expect("table should render");
        assert_eq!(
            rendered,
            "name   role\n-----  -----\nalice  admin\nbob    ops\n"
        );
    }

    #[test]
    fn renders_array_table_output_with_escaped_cells() {
        let rendered = render(
            &[
                Value::array(vec![
                    Value::String("alice".to_string()),
                    Value::String("line 1\nline 2".to_string()),
                ]),
                Value::array(vec![Value::String("bob".to_string()), Value::Null]),
            ],
            Format::Table,
            RenderOptions::default(),
        )
        .expect("table should render");
        assert_eq!(
            rendered,
            "0      1\n-----  --------------\nalice  line 1\\nline 2\nbob    null\n"
        );
    }

    #[test]
    fn right_aligns_numeric_table_columns() {
        let rendered = render(
            &[
                Value::object(crate::value::ObjectMap::from_iter([
                    ("name".to_string(), Value::String("alice".to_string())),
                    ("count".to_string(), Value::Integer(12)),
                    ("score".to_string(), Value::Float(3.5)),
                ])),
                Value::object(crate::value::ObjectMap::from_iter([
                    ("name".to_string(), Value::String("bob".to_string())),
                    ("count".to_string(), Value::Integer(2)),
                    ("score".to_string(), Value::Integer(42)),
                ])),
            ],
            Format::Table,
            RenderOptions::default(),
        )
        .expect("table should render");
        assert_eq!(
            rendered,
            "name   count  score\n-----  -----  -----\nalice     12    3.5\nbob        2     42\n"
        );
    }

    #[test]
    fn rejects_table_raw_output_modes() {
        let error = render(
            &[Value::String("alice".to_string())],
            Format::Table,
            RenderOptions {
                raw_output: true,
                ..RenderOptions::default()
            },
        )
        .expect_err("table raw output should fail");
        assert!(error
            .to_string()
            .contains("table output does not support --raw-output"));
    }
}
