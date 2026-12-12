use std::borrow::Cow;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use clap::ValueEnum;

use crate::error::AqError;
use crate::value::{
    integral_float, looks_like_yaml_core_number, parse_json_documents, parse_json_str,
    parse_json_str_projected, render_json_float, JsonDocumentReader, Value,
    JSON_DEPTH_LIMIT_MESSAGE, JSON_ESCAPE_BYTE,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Format {
    Json,
    #[value(alias = "ndjson")]
    Jsonl,
    Toml,
    #[value(alias = "yml")]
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
    /// CSV rows in `offset..end` of `text`, parsed on demand and splittable
    /// at unquoted record boundaries.
    Csv {
        text: Arc<String>,
        offset: usize,
        end: usize,
        coercion: TabularCoercion,
        last_width: usize,
    },
    /// TSV rows in `offset..end` of `text`, parsed on demand and splittable
    /// at every newline.
    Tsv {
        text: Arc<String>,
        offset: usize,
        end: usize,
        line_number: usize,
        coercion: TabularCoercion,
        last_width: usize,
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
                let end = memchr::memchr(b'\n', &text.as_bytes()[start..*chunk_end])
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
            Documents::Csv {
                text,
                offset,
                end,
                coercion,
                last_width,
            } => parse_next_csv_row(text, offset, *end, *coercion, last_width),
            Documents::Tsv {
                text,
                offset,
                end,
                line_number,
                coercion,
                last_width,
            } => parse_next_tsv_row(text, offset, *end, line_number, *coercion, last_width),
        }
    }

    fn next_value_projected<S: AsRef<str>>(
        &mut self,
        allowed_keys: Option<&[S]>,
    ) -> Option<Result<(Value, usize), AqError>> {
        let Some(keys) = allowed_keys else {
            return self.next_value();
        };
        if let Documents::Jsonl {
            text,
            offset,
            end: chunk_end,
            line_number,
        } = self
        {
            loop {
                if *offset >= *chunk_end {
                    return None;
                }
                let start = *offset;
                let end = memchr::memchr(b'\n', &text.as_bytes()[start..*chunk_end])
                    .map_or(*chunk_end, |index| start + index);
                *offset = end + 1;
                *line_number += 1;
                let line = text[start..end].trim();
                if line.is_empty() {
                    continue;
                }
                return Some(
                    parse_json_str_projected(line, keys)
                        .map(|value| (value, end - start))
                        .map_err(|error| AqError::ParseInput {
                            format: "jsonl",
                            message: format!("line {line_number}: {error}"),
                        }),
                );
            }
        }
        self.next_value()
    }

    fn into_text(self) -> Option<String> {
        match self {
            Documents::Parsed(..) => None,
            Documents::Json(reader) => Some(reader.into_text()),
            Documents::Jsonl { text, .. }
            | Documents::Csv { text, .. }
            | Documents::Tsv { text, .. } => {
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
                match Self::open_streaming(bytes, format, tabular_coercion)? {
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
    fn open_streaming(
        bytes: Vec<u8>,
        format: Format,
        tabular_coercion: TabularCoercion,
    ) -> Result<Result<Self, Vec<u8>>, AqError> {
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
            Format::Csv => Documents::Csv {
                end: text.len(),
                text: Arc::new(text),
                offset: bom_len,
                coercion: tabular_coercion,
                last_width: 0,
            },
            Format::Tsv => Documents::Tsv {
                end: text.len(),
                text: Arc::new(text),
                offset: bom_len,
                line_number: 0,
                coercion: tabular_coercion,
                last_width: 0,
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

    /// Whether this input can be split into independent parallel chunks.
    pub fn is_parallel_splittable(&self) -> bool {
        matches!(
            self.documents,
            Documents::Jsonl { .. } | Documents::Csv { .. } | Documents::Tsv { .. }
        )
    }

    /// The bytes of input not yet read.
    pub fn remaining_len(&self) -> usize {
        match &self.documents {
            Documents::Jsonl { offset, end, .. }
            | Documents::Csv { offset, end, .. }
            | Documents::Tsv { offset, end, .. } => end.saturating_sub(*offset),
            Documents::Json(_) | Documents::Parsed(..) => 0,
        }
    }

    /// Splits JSONL, CSV, or TSV input into readers over runs of whole records
    /// of about `chunk_len` bytes, which together yield what this reader would,
    /// in order. Other inputs come back as a single reader.
    pub fn split_parallel(self, chunk_len: usize) -> Vec<DocumentReader> {
        let step = chunk_len.max(1);
        match self.documents {
            Documents::Jsonl {
                text,
                offset,
                end,
                line_number,
            } => {
                let bytes = text.as_bytes();
                let mut readers = Vec::new();
                let mut start = offset;
                let mut first_line = line_number;
                let mut peeked = self.peeked;
                while start < end || peeked.is_some() {
                    let target = start.saturating_add(step).min(end);
                    let chunk_end = if target < end {
                        memchr::memchr(b'\n', &bytes[target..end])
                            .map_or(end, |index| target + index + 1)
                    } else {
                        end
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
                    first_line += memchr::memchr_iter(b'\n', &bytes[start..chunk_end]).count();
                    start = chunk_end;
                }
                readers
            }
            Documents::Tsv {
                text,
                offset,
                end,
                line_number,
                coercion,
                last_width,
            } => {
                let bytes = text.as_bytes();
                let mut readers = Vec::new();
                let mut start = offset;
                let mut first_line = line_number;
                let mut peeked = self.peeked;
                while start < end || peeked.is_some() {
                    let target = start.saturating_add(step).min(end);
                    let chunk_end = if target < end {
                        memchr::memchr(b'\n', &bytes[target..end])
                            .map_or(end, |index| target + index + 1)
                    } else {
                        end
                    };
                    readers.push(DocumentReader {
                        format: self.format,
                        source: self.source.clone(),
                        peeked: peeked.take(),
                        documents: Documents::Tsv {
                            text: Arc::clone(&text),
                            offset: start,
                            end: chunk_end,
                            line_number: first_line,
                            coercion,
                            last_width,
                        },
                    });
                    first_line += memchr::memchr_iter(b'\n', &bytes[start..chunk_end]).count();
                    start = chunk_end;
                }
                readers
            }
            Documents::Csv {
                text,
                offset,
                end,
                coercion,
                last_width,
            } => {
                let bytes = text.as_bytes();
                if offset >= end || memchr::memchr(b'\n', &bytes[offset..end]).is_none() {
                    return vec![DocumentReader {
                        format: self.format,
                        source: self.source,
                        peeked: self.peeked,
                        documents: Documents::Csv {
                            text,
                            offset,
                            end,
                            coercion,
                            last_width,
                        },
                    }];
                }
                let mut readers = Vec::new();
                let mut peeked = self.peeked;
                if memchr::memchr(b'"', &bytes[offset..end]).is_none() {
                    // No quotes anywhere in the remaining CSV: every '\n' ends a record.
                    let mut start = offset;
                    while start < end || peeked.is_some() {
                        let target = start.saturating_add(step).min(end);
                        let chunk_end = if target < end {
                            memchr::memchr(b'\n', &bytes[target..end])
                                .map_or(end, |index| target + index + 1)
                        } else {
                            end
                        };
                        readers.push(DocumentReader {
                            format: self.format,
                            source: self.source.clone(),
                            peeked: peeked.take(),
                            documents: Documents::Csv {
                                text: Arc::clone(&text),
                                offset: start,
                                end: chunk_end,
                                coercion,
                                last_width,
                            },
                        });
                        start = chunk_end;
                    }
                } else {
                    // Quotes present: scan quote parity so we only split at unquoted newlines.
                    let mut start = offset;
                    let mut next_target = start.saturating_add(step).min(end);
                    let mut in_quotes = false;
                    let mut pos = offset;
                    while pos < end {
                        let Some(rel) = memchr::memchr2(b'"', b'\n', &bytes[pos..end]) else {
                            break;
                        };
                        let idx = pos + rel;
                        if bytes[idx] == b'"' {
                            in_quotes = !in_quotes;
                        } else if !in_quotes && idx + 1 >= next_target {
                            let chunk_end = idx + 1;
                            readers.push(DocumentReader {
                                format: self.format,
                                source: self.source.clone(),
                                peeked: peeked.take(),
                                documents: Documents::Csv {
                                    text: Arc::clone(&text),
                                    offset: start,
                                    end: chunk_end,
                                    coercion,
                                    last_width,
                                },
                            });
                            start = chunk_end;
                            next_target = start.saturating_add(step).min(end);
                        }
                        pos = idx + 1;
                    }
                    if start < end || peeked.is_some() {
                        readers.push(DocumentReader {
                            format: self.format,
                            source: self.source,
                            peeked: peeked.take(),
                            documents: Documents::Csv {
                                text,
                                offset: start,
                                end,
                                coercion,
                                last_width,
                            },
                        });
                    }
                }
                readers
            }
            other => vec![DocumentReader {
                format: self.format,
                source: self.source,
                peeked: self.peeked,
                documents: other,
            }],
        }
    }
}

impl DocumentReader {
    pub(crate) fn next_projected<S: AsRef<str>>(
        &mut self,
        allowed_keys: Option<&[S]>,
    ) -> Option<Result<(Value, usize), AqError>> {
        if let Some(peeked) = self.peeked.take() {
            return Some(Ok(peeked));
        }
        self.documents.next_value_projected(allowed_keys)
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
        return matches!(
            format,
            Format::Json | Format::Jsonl | Format::Csv | Format::Tsv
        )
        .then_some(format);
    }
    match detect_format_from_extension(path) {
        Some(format) if detect_conflicts != DetectConflictPolicy::Sniff => match format {
            Format::Json | Format::Jsonl => Some(format),
            Format::Csv | Format::Tsv => {
                if detect_conflicts == DetectConflictPolicy::Extension {
                    return Some(format);
                }
                // Under WarnFallback, if a .csv/.tsv file opens with '{' or '[',
                // let whole-input detection check whether it's actually JSON.
                let trimmed = bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(bytes);
                let first = trimmed.iter().copied().find(|b| !b.is_ascii_whitespace());
                if matches!(first, Some(b'{' | b'[')) {
                    None
                } else {
                    Some(format)
                }
            }
            _ => None,
        },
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
        Format::Toml => Ok(vec![Value::from_toml_str(input)?]),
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
            let mut buf = Vec::new();
            let mut sort_scratch = Vec::new();
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    buf.extend_from_slice(b"---\n");
                }
                append_yaml_value(&mut buf, value, options.sort_keys, &mut sort_scratch)?;
            }
            let rendered = String::from_utf8(buf)
                .map_err(|error| AqError::UnsupportedOutputFormat(error.to_string()))?;
            out.push_str(&rendered);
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
        Format::Yaml => |value, options| render_yaml_value(value, options.sort_keys),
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

const PARALLEL_SERIALIZE_MIN_ITEMS: usize = 2000;

fn append_json_value(
    out: &mut Vec<u8>,
    value: &Value,
    options: RenderOptions,
    compact: bool,
) -> Result<(), AqError> {
    let is_compact = compact || options.compact;
    if let Value::Array(values) = value.untagged() {
        if values.len() >= PARALLEL_SERIALIZE_MIN_ITEMS {
            let workers = std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1)
                .min(16);
            if workers > 1 {
                let slice: &[Value] = values;
                let chunk_len = slice.len().div_ceil(workers);
                let sort_keys = options.sort_keys;
                let ascii = options.ascii_output;
                let indent = options.json_indent;
                let chunks: Result<Vec<Vec<u8>>, AqError> = std::thread::scope(|scope| {
                    let handles: Vec<_> = slice
                        .chunks(chunk_len)
                        .map(|chunk| {
                            scope.spawn(move || {
                                let mut buf = Vec::with_capacity(chunk.len() * 64);
                                let mut sort_scratch = Vec::new();
                                if is_compact {
                                    for (i, item) in chunk.iter().enumerate() {
                                        if i > 0 {
                                            buf.push(b',');
                                        }
                                        write_json_compact(
                                            &mut buf,
                                            item,
                                            sort_keys,
                                            ascii,
                                            &mut sort_scratch,
                                        )?;
                                    }
                                } else {
                                    for (i, item) in chunk.iter().enumerate() {
                                        if i > 0 {
                                            buf.extend_from_slice(b",\n");
                                        }
                                        write_json_indent(&mut buf, indent, 1);
                                        write_json_pretty(
                                            &mut buf,
                                            item,
                                            sort_keys,
                                            ascii,
                                            indent,
                                            1,
                                            &mut sort_scratch,
                                        )?;
                                    }
                                }
                                Ok(buf)
                            })
                        })
                        .collect();
                    handles
                        .into_iter()
                        .map(|h| h.join().expect("json serialize worker should not panic"))
                        .collect()
                });
                let chunks = chunks?;
                let total_bytes: usize = chunks.iter().map(Vec::len).sum();
                out.reserve(total_bytes + chunks.len() * 2 + 4);
                if is_compact {
                    out.push(b'[');
                    for (i, chunk) in chunks.iter().enumerate() {
                        if i > 0 {
                            out.push(b',');
                        }
                        out.extend_from_slice(chunk);
                    }
                    out.push(b']');
                } else {
                    out.extend_from_slice(b"[\n");
                    for (i, chunk) in chunks.iter().enumerate() {
                        if i > 0 {
                            out.extend_from_slice(b",\n");
                        }
                        out.extend_from_slice(chunk);
                    }
                    out.extend_from_slice(b"\n]");
                }
                return Ok(());
            }
        }
    }
    let mut sort_scratch = Vec::new();
    if is_compact {
        write_json_compact(
            out,
            value,
            options.sort_keys,
            options.ascii_output,
            &mut sort_scratch,
        )
    } else {
        write_json_pretty(
            out,
            value,
            options.sort_keys,
            options.ascii_output,
            options.json_indent,
            0,
            &mut sort_scratch,
        )
    }
}

#[inline]
fn write_json_indent(out: &mut Vec<u8>, indent: JsonIndent, depth: usize) {
    static SPACES: [u8; 256] = [b' '; 256];
    static TABS: [u8; 64] = [b'\t'; 64];
    match indent {
        JsonIndent::Spaces(width) => {
            let mut remaining = usize::from(width) * depth;
            while remaining > 0 {
                let chunk = remaining.min(SPACES.len());
                out.extend_from_slice(&SPACES[..chunk]);
                remaining -= chunk;
            }
        }
        JsonIndent::Tab => {
            let mut remaining = depth;
            while remaining > 0 {
                let chunk = remaining.min(TABS.len());
                out.extend_from_slice(&TABS[..chunk]);
                remaining -= chunk;
            }
        }
    }
}

#[inline]
fn write_json_f64_bytes(out: &mut Vec<u8>, value: f64) {
    if value.is_finite() {
        if let Some(integer) = integral_float(value) {
            let mut buf = itoa::Buffer::new();
            out.extend_from_slice(buf.format(integer).as_bytes());
        } else if value == 0.0 && value.is_sign_negative() {
            out.extend_from_slice(b"-0");
        } else {
            let mut buf = zmij::Buffer::new();
            out.extend_from_slice(buf.format_finite(value).as_bytes());
        }
    } else if value.is_nan() {
        out.extend_from_slice(b"null");
    } else if value.is_sign_negative() {
        out.extend_from_slice(b"-1.7976931348623157e+308");
    } else {
        out.extend_from_slice(b"1.7976931348623157e+308");
    }
}

fn write_json_str_bytes(out: &mut Vec<u8>, text: &str, ascii: bool) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let bytes = text.as_bytes();
    let len = bytes.len();
    out.reserve(len + 2);
    out.push(b'"');
    let mut start = 0;
    let mut i = 0;
    if !ascii {
        while i < len {
            while i < len && JSON_ESCAPE_BYTE[bytes[i] as usize] == 0 {
                i += 1;
            }
            if i >= len {
                break;
            }
            let byte = bytes[i];
            out.extend_from_slice(&bytes[start..i]);
            match byte {
                b'"' => out.extend_from_slice(b"\\\""),
                b'\\' => out.extend_from_slice(b"\\\\"),
                b'\n' => out.extend_from_slice(b"\\n"),
                b'\r' => out.extend_from_slice(b"\\r"),
                b'\t' => out.extend_from_slice(b"\\t"),
                0x08 => out.extend_from_slice(b"\\b"),
                0x0c => out.extend_from_slice(b"\\f"),
                _ => {
                    let esc = [
                        b'\\',
                        b'u',
                        b'0',
                        b'0',
                        HEX[(byte >> 4) as usize],
                        HEX[(byte & 0x0f) as usize],
                    ];
                    out.extend_from_slice(&esc);
                }
            }
            i += 1;
            start = i;
        }
    } else {
        while i < len {
            let byte = bytes[i];
            if byte < 0x80 && JSON_ESCAPE_BYTE[byte as usize] == 0 {
                i += 1;
                continue;
            }
            out.extend_from_slice(&bytes[start..i]);
            if byte >= 0x80 {
                let ch = text[i..].chars().next().unwrap();
                let mut units = [0u16; 2];
                for &mut unit in ch.encode_utf16(&mut units) {
                    let esc = [
                        b'\\',
                        b'u',
                        HEX[((unit >> 12) & 0x0f) as usize],
                        HEX[((unit >> 8) & 0x0f) as usize],
                        HEX[((unit >> 4) & 0x0f) as usize],
                        HEX[(unit & 0x0f) as usize],
                    ];
                    out.extend_from_slice(&esc);
                }
                i += ch.len_utf8();
            } else {
                match byte {
                    b'"' => out.extend_from_slice(b"\\\""),
                    b'\\' => out.extend_from_slice(b"\\\\"),
                    b'\n' => out.extend_from_slice(b"\\n"),
                    b'\r' => out.extend_from_slice(b"\\r"),
                    b'\t' => out.extend_from_slice(b"\\t"),
                    0x08 => out.extend_from_slice(b"\\b"),
                    0x0c => out.extend_from_slice(b"\\f"),
                    _ => {
                        let esc = [
                            b'\\',
                            b'u',
                            b'0',
                            b'0',
                            HEX[(byte >> 4) as usize],
                            HEX[(byte & 0x0f) as usize],
                        ];
                        out.extend_from_slice(&esc);
                    }
                }
                i += 1;
            }
            start = i;
        }
    }
    out.extend_from_slice(&bytes[start..]);
    out.push(b'"');
}

fn write_json_compact<'a>(
    out: &mut Vec<u8>,
    value: &'a Value,
    sort_keys: bool,
    ascii: bool,
    sort_scratch: &mut Vec<(&'a str, &'a Value)>,
) -> Result<(), AqError> {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Integer(n) => {
            let mut buf = itoa::Buffer::new();
            out.extend_from_slice(buf.format(*n).as_bytes());
        }
        Value::Decimal(d) => out.extend_from_slice(d.rendered().as_bytes()),
        Value::Float(f) => write_json_f64_bytes(out, *f),
        Value::String(s) => write_json_str_bytes(out, s, ascii),
        Value::Array(values) => {
            out.push(b'[');
            for (index, item) in values.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                write_json_compact(out, item, sort_keys, ascii, sort_scratch)?;
            }
            out.push(b']');
        }
        Value::Object(values) => {
            out.push(b'{');
            if sort_keys && values.len() > 1 {
                let base = sort_scratch.len();
                sort_scratch.extend(values.iter().map(|(k, v)| (k.as_str(), v)));
                sort_scratch[base..].sort_unstable_by(|a, b| a.0.cmp(b.0));
                let end = sort_scratch.len();
                for idx in base..end {
                    if idx > base {
                        out.push(b',');
                    }
                    let (key, val) = sort_scratch[idx];
                    write_json_str_bytes(out, key, ascii);
                    out.push(b':');
                    write_json_compact(out, val, true, ascii, sort_scratch)?;
                }
                sort_scratch.truncate(base);
            } else {
                for (index, (key, val)) in values.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    write_json_str_bytes(out, key, ascii);
                    out.push(b':');
                    write_json_compact(out, val, sort_keys, ascii, sort_scratch)?;
                }
            }
            out.push(b'}');
        }
        Value::Bytes(bytes) => {
            out.push(b'[');
            let mut buf = itoa::Buffer::new();
            for (index, &b) in bytes.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(buf.format(b).as_bytes());
            }
            out.push(b']');
        }
        Value::DateTime(_) | Value::Date(_) => {
            let rendered = value.rendered_string().ok_or_else(|| {
                AqError::UnsupportedOutputFormat("failed to render string-like value".to_string())
            })?;
            write_json_str_bytes(out, &rendered, ascii);
        }
        Value::Tagged(tagged) => {
            write_json_compact(out, &tagged.value, sort_keys, ascii, sort_scratch)?;
        }
    }
    Ok(())
}

fn write_json_pretty<'a>(
    out: &mut Vec<u8>,
    value: &'a Value,
    sort_keys: bool,
    ascii: bool,
    indent: JsonIndent,
    depth: usize,
    sort_scratch: &mut Vec<(&'a str, &'a Value)>,
) -> Result<(), AqError> {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Integer(n) => {
            let mut buf = itoa::Buffer::new();
            out.extend_from_slice(buf.format(*n).as_bytes());
        }
        Value::Decimal(d) => out.extend_from_slice(d.rendered().as_bytes()),
        Value::Float(f) => write_json_f64_bytes(out, *f),
        Value::String(s) => write_json_str_bytes(out, s, ascii),
        Value::Array(values) => {
            if values.is_empty() {
                out.extend_from_slice(b"[]");
            } else {
                out.extend_from_slice(b"[\n");
                let child_depth = depth + 1;
                for (index, item) in values.iter().enumerate() {
                    if index > 0 {
                        out.extend_from_slice(b",\n");
                    }
                    write_json_indent(out, indent, child_depth);
                    write_json_pretty(
                        out,
                        item,
                        sort_keys,
                        ascii,
                        indent,
                        child_depth,
                        sort_scratch,
                    )?;
                }
                out.push(b'\n');
                write_json_indent(out, indent, depth);
                out.push(b']');
            }
        }
        Value::Object(values) => {
            if values.is_empty() {
                out.extend_from_slice(b"{}");
            } else {
                out.extend_from_slice(b"{\n");
                let child_depth = depth + 1;
                if sort_keys && values.len() > 1 {
                    let base = sort_scratch.len();
                    sort_scratch.extend(values.iter().map(|(k, v)| (k.as_str(), v)));
                    sort_scratch[base..].sort_unstable_by(|a, b| a.0.cmp(b.0));
                    let end = sort_scratch.len();
                    for idx in base..end {
                        if idx > base {
                            out.extend_from_slice(b",\n");
                        }
                        let (key, val) = sort_scratch[idx];
                        write_json_indent(out, indent, child_depth);
                        write_json_str_bytes(out, key, ascii);
                        out.extend_from_slice(b": ");
                        write_json_pretty(
                            out,
                            val,
                            true,
                            ascii,
                            indent,
                            child_depth,
                            sort_scratch,
                        )?;
                    }
                    sort_scratch.truncate(base);
                } else {
                    for (index, (key, val)) in values.iter().enumerate() {
                        if index > 0 {
                            out.extend_from_slice(b",\n");
                        }
                        write_json_indent(out, indent, child_depth);
                        write_json_str_bytes(out, key, ascii);
                        out.extend_from_slice(b": ");
                        write_json_pretty(
                            out,
                            val,
                            sort_keys,
                            ascii,
                            indent,
                            child_depth,
                            sort_scratch,
                        )?;
                    }
                }
                out.push(b'\n');
                write_json_indent(out, indent, depth);
                out.push(b'}');
            }
        }
        Value::Bytes(bytes) => {
            if bytes.is_empty() {
                out.extend_from_slice(b"[]");
            } else {
                out.extend_from_slice(b"[\n");
                let child_depth = depth + 1;
                let mut buf = itoa::Buffer::new();
                for (index, &b) in bytes.iter().enumerate() {
                    if index > 0 {
                        out.extend_from_slice(b",\n");
                    }
                    write_json_indent(out, indent, child_depth);
                    out.extend_from_slice(buf.format(b).as_bytes());
                }
                out.push(b'\n');
                write_json_indent(out, indent, depth);
                out.push(b']');
            }
        }
        Value::DateTime(_) | Value::Date(_) => {
            let rendered = value.rendered_string().ok_or_else(|| {
                AqError::UnsupportedOutputFormat("failed to render string-like value".to_string())
            })?;
            write_json_str_bytes(out, &rendered, ascii);
        }
        Value::Tagged(tagged) => {
            write_json_pretty(
                out,
                &tagged.value,
                sort_keys,
                ascii,
                indent,
                depth,
                sort_scratch,
            )?;
        }
    }
    Ok(())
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

const YAML_SPACES: &[u8] = b"                                                                ";

#[inline]
fn write_yaml_spaces(out: &mut Vec<u8>, mut count: usize) {
    while count > 0 {
        let chunk = count.min(YAML_SPACES.len());
        out.extend_from_slice(&YAML_SPACES[..chunk]);
        count -= chunk;
    }
}

fn is_yaml_control_or_non_printable(s: &str) -> bool {
    for &b in s.as_bytes() {
        if b < 0x20 || b == 0x7f {
            return true;
        }
    }
    if !s.is_ascii() {
        for ch in s.chars() {
            if matches!(
                ch,
                '\u{0080}'..='\u{009f}' | '\u{2028}' | '\u{2029}' | '\u{feff}'
            ) {
                return true;
            }
        }
    }
    false
}

fn is_yaml_plain_safe(s: &str, in_key: bool) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    if in_key && bytes.len() > 1024 {
        return false;
    }
    let first = bytes[0];
    let last = bytes[bytes.len() - 1];
    if matches!(first, b' ' | b'\t') || matches!(last, b' ' | b'\t') {
        return false;
    }
    match first {
        b',' | b'[' | b']' | b'{' | b'}' | b'#' | b'&' | b'*' | b'!' | b'|' | b'>' | b'\''
        | b'"' | b'%' | b'@' | b'`' => return false,
        b'-' | b'?' | b':' if bytes.len() == 1 || matches!(bytes[1], b' ' | b'\t') => {
            return false;
        }
        _ => {}
    }
    if (s.starts_with("---") || s.starts_with("..."))
        && (bytes.len() == 3 || matches!(bytes[3], b' ' | b'\t'))
    {
        return false;
    }
    if last == b':' {
        return false;
    }
    let mut prev = 0u8;
    for (i, &b) in bytes.iter().enumerate() {
        if b < 0x20 || b == 0x7f {
            return false;
        }
        if b == b':' && i + 1 < bytes.len() && matches!(bytes[i + 1], b' ' | b'\t') {
            return false;
        }
        if b == b'#' && matches!(prev, b' ' | b'\t') {
            return false;
        }
        prev = b;
    }
    if !s.is_ascii() {
        for ch in s.chars() {
            if matches!(
                ch,
                '\u{0080}'..='\u{009f}' | '\u{2028}' | '\u{2029}' | '\u{feff}'
            ) {
                return false;
            }
        }
    }
    match first {
        b'~' if s == "~" => return false,
        b'n' | b'N' if matches!(s, "null" | "Null" | "NULL") => return false,
        b't' | b'T' if matches!(s, "true" | "True" | "TRUE") => return false,
        b'f' | b'F' if matches!(s, "false" | "False" | "FALSE") => return false,
        b'0'..=b'9' | b'+' | b'-' | b'.' if looks_like_yaml_core_number(s) => return false,
        _ => {}
    }
    true
}

fn can_use_yaml_literal_block(s: &str) -> bool {
    if !s.contains('\n') || s.ends_with("\n\n") || s.starts_with('\n') {
        return false;
    }
    let bytes = s.as_bytes();
    if matches!(bytes[0], b' ' | b'\t') {
        return false;
    }
    for &b in bytes {
        if b != b'\n' && (b < 0x20 || b == 0x7f) {
            return false;
        }
    }
    if !s.is_ascii() {
        for ch in s.chars() {
            if matches!(
                ch,
                '\u{0080}'..='\u{009f}' | '\u{2028}' | '\u{2029}' | '\u{feff}'
            ) {
                return false;
            }
        }
    }
    true
}

fn write_yaml_double_quoted(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    for ch in s.chars() {
        match ch {
            '\\' => out.extend_from_slice(b"\\\\"),
            '"' => out.extend_from_slice(b"\\\""),
            '\0' => out.extend_from_slice(b"\\0"),
            '\x07' => out.extend_from_slice(b"\\a"),
            '\x08' => out.extend_from_slice(b"\\b"),
            '\t' => out.extend_from_slice(b"\\t"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\x0b' => out.extend_from_slice(b"\\v"),
            '\x0c' => out.extend_from_slice(b"\\f"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\x1b' => out.extend_from_slice(b"\\e"),
            c if (c as u32) < 0x20 || c == '\x7f' || matches!(c, '\u{0080}'..='\u{009f}') => {
                let code = c as u32;
                let hex = b"0123456789abcdef";
                out.extend_from_slice(&[
                    b'\\',
                    b'x',
                    hex[((code >> 4) & 0xf) as usize],
                    hex[(code & 0xf) as usize],
                ]);
            }
            '\u{2028}' => out.extend_from_slice(b"\\L"),
            '\u{2029}' => out.extend_from_slice(b"\\P"),
            '\u{feff}' => out.extend_from_slice(b"\\ufeff"),
            c => {
                let mut buf = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out.push(b'"');
}

fn write_yaml_string(out: &mut Vec<u8>, s: &str, block_indent: usize, in_key: bool) {
    if is_yaml_plain_safe(s, in_key) {
        out.extend_from_slice(s.as_bytes());
        return;
    }
    if !in_key && can_use_yaml_literal_block(s) {
        if let Some(body) = s.strip_suffix('\n') {
            out.push(b'|');
            for line in body.split('\n') {
                out.push(b'\n');
                if !line.is_empty() {
                    write_yaml_spaces(out, block_indent);
                    out.extend_from_slice(line.as_bytes());
                }
            }
        } else {
            out.extend_from_slice(b"|-");
            for line in s.split('\n') {
                out.push(b'\n');
                if !line.is_empty() {
                    write_yaml_spaces(out, block_indent);
                    out.extend_from_slice(line.as_bytes());
                }
            }
        }
        return;
    }
    if !is_yaml_control_or_non_printable(s) {
        out.push(b'\'');
        let bytes = s.as_bytes();
        let mut start = 0;
        while let Some(rel) = memchr::memchr(b'\'', &bytes[start..]) {
            let idx = start + rel;
            out.extend_from_slice(&bytes[start..idx]);
            out.extend_from_slice(b"''");
            start = idx + 1;
        }
        out.extend_from_slice(&bytes[start..]);
        out.push(b'\'');
        return;
    }
    write_yaml_double_quoted(out, s);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum YamlPos {
    Root,
    AfterDash,
    AfterMapKey,
}

fn yaml_is_nonempty_block(value: &Value) -> bool {
    match value {
        Value::Array(v) => !v.is_empty(),
        Value::Object(v) => !v.is_empty(),
        Value::Bytes(v) => !v.is_empty(),
        Value::Tagged(t) if t.tag == crate::value::TOML_LOCAL_DATETIME_TAG => {
            yaml_is_nonempty_block(&t.value)
        }
        _ => false,
    }
}

fn write_yaml_f64_bytes(out: &mut Vec<u8>, value: f64) {
    if value.is_nan() {
        out.extend_from_slice(b".nan");
    } else if value.is_infinite() {
        out.extend_from_slice(if value.is_sign_negative() {
            b"-.inf"
        } else {
            b".inf"
        });
    } else if let Some(integer) = integral_float(value) {
        let mut buf = itoa::Buffer::new();
        out.extend_from_slice(buf.format(integer).as_bytes());
    } else {
        let mut buf = zmij::Buffer::new();
        out.extend_from_slice(buf.format_finite(value).as_bytes());
    }
}

fn write_yaml_node<'a>(
    out: &mut Vec<u8>,
    value: &'a Value,
    indent: usize,
    pos: YamlPos,
    sort_keys: bool,
    sort_scratch: &mut Vec<(&'a str, &'a Value)>,
) -> Result<(), AqError> {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Integer(n) => {
            let mut buf = itoa::Buffer::new();
            out.extend_from_slice(buf.format(*n).as_bytes());
        }
        Value::Decimal(d) => {
            if let Some(integer) = d.as_i64_exact() {
                let mut buf = itoa::Buffer::new();
                out.extend_from_slice(buf.format(integer).as_bytes());
            } else {
                out.extend_from_slice(d.rendered().as_bytes());
            }
        }
        Value::Float(f) => write_yaml_f64_bytes(out, *f),
        Value::String(s) => {
            let block_indent = match pos {
                YamlPos::AfterMapKey => indent + 2,
                YamlPos::Root | YamlPos::AfterDash => indent,
            };
            write_yaml_string(out, s, block_indent, false);
        }
        Value::DateTime(_) | Value::Date(_) => {
            let rendered = value.rendered_string().ok_or_else(|| {
                AqError::UnsupportedOutputFormat("failed to render string-like value".to_string())
            })?;
            write_yaml_string(out, &rendered, indent + 2, false);
        }
        Value::Array(values) => {
            if values.is_empty() {
                out.extend_from_slice(b"[]");
            } else {
                for (index, item) in values.iter().enumerate() {
                    if index == 0 {
                        match pos {
                            YamlPos::AfterMapKey => {
                                out.push(b'\n');
                                write_yaml_spaces(out, indent);
                            }
                            YamlPos::Root | YamlPos::AfterDash => {}
                        }
                    } else {
                        out.push(b'\n');
                        write_yaml_spaces(out, indent);
                    }
                    out.extend_from_slice(b"- ");
                    write_yaml_node(
                        out,
                        item,
                        indent + 2,
                        YamlPos::AfterDash,
                        sort_keys,
                        sort_scratch,
                    )?;
                }
            }
        }
        Value::Bytes(bytes) => {
            if bytes.is_empty() {
                out.extend_from_slice(b"[]");
            } else {
                let mut buf = itoa::Buffer::new();
                for (index, &byte) in bytes.iter().enumerate() {
                    if index == 0 {
                        if pos == YamlPos::AfterMapKey {
                            out.push(b'\n');
                            write_yaml_spaces(out, indent);
                        }
                    } else {
                        out.push(b'\n');
                        write_yaml_spaces(out, indent);
                    }
                    out.extend_from_slice(b"- ");
                    out.extend_from_slice(buf.format(byte).as_bytes());
                }
            }
        }
        Value::Object(values) => {
            if values.is_empty() {
                out.extend_from_slice(b"{}");
            } else {
                let map_indent = match pos {
                    YamlPos::AfterMapKey => indent + 2,
                    YamlPos::Root | YamlPos::AfterDash => indent,
                };
                if sort_keys {
                    let base = sort_scratch.len();
                    sort_scratch.extend(values.iter().map(|(k, v)| (k.as_str(), v)));
                    sort_scratch[base..].sort_unstable_by(|a, b| a.0.cmp(b.0));
                    for idx in base..sort_scratch.len() {
                        let (key, val) = sort_scratch[idx];
                        if idx == base {
                            if pos == YamlPos::AfterMapKey {
                                out.push(b'\n');
                                write_yaml_spaces(out, map_indent);
                            }
                        } else {
                            out.push(b'\n');
                            write_yaml_spaces(out, map_indent);
                        }
                        write_yaml_map_entry(out, key, val, map_indent, true, sort_scratch)?;
                    }
                    sort_scratch.truncate(base);
                } else {
                    for (index, (key, val)) in values.iter().enumerate() {
                        if index == 0 {
                            if pos == YamlPos::AfterMapKey {
                                out.push(b'\n');
                                write_yaml_spaces(out, map_indent);
                            }
                        } else {
                            out.push(b'\n');
                            write_yaml_spaces(out, map_indent);
                        }
                        write_yaml_map_entry(out, key, val, map_indent, false, sort_scratch)?;
                    }
                }
            }
        }
        Value::Tagged(tagged) if tagged.tag == crate::value::TOML_LOCAL_DATETIME_TAG => {
            write_yaml_node(out, &tagged.value, indent, pos, sort_keys, sort_scratch)?;
        }
        Value::Tagged(tagged) => {
            if !tagged.tag.starts_with('!') {
                out.push(b'!');
            }
            out.extend_from_slice(tagged.tag.as_bytes());
            if yaml_is_nonempty_block(&tagged.value) {
                match pos {
                    YamlPos::AfterMapKey => {
                        write_yaml_node(
                            out,
                            &tagged.value,
                            indent,
                            YamlPos::AfterMapKey,
                            sort_keys,
                            sort_scratch,
                        )?;
                    }
                    YamlPos::Root | YamlPos::AfterDash => {
                        out.push(b'\n');
                        write_yaml_spaces(out, indent);
                        write_yaml_node(
                            out,
                            &tagged.value,
                            indent,
                            YamlPos::Root,
                            sort_keys,
                            sort_scratch,
                        )?;
                    }
                }
            } else {
                out.push(b' ');
                write_yaml_node(
                    out,
                    &tagged.value,
                    indent,
                    YamlPos::Root,
                    sort_keys,
                    sort_scratch,
                )?;
            }
        }
    }
    Ok(())
}

fn write_yaml_map_entry<'a>(
    out: &mut Vec<u8>,
    key: &str,
    val: &'a Value,
    map_indent: usize,
    sort_keys: bool,
    sort_scratch: &mut Vec<(&'a str, &'a Value)>,
) -> Result<(), AqError> {
    write_yaml_string(out, key, map_indent + 2, true);
    out.push(b':');
    if yaml_is_nonempty_block(val) {
        write_yaml_node(
            out,
            val,
            map_indent,
            YamlPos::AfterMapKey,
            sort_keys,
            sort_scratch,
        )
    } else {
        out.push(b' ');
        write_yaml_node(
            out,
            val,
            map_indent,
            YamlPos::AfterMapKey,
            sort_keys,
            sort_scratch,
        )
    }
}

fn append_yaml_value<'a>(
    out: &mut Vec<u8>,
    value: &'a Value,
    sort_keys: bool,
    sort_scratch: &mut Vec<(&'a str, &'a Value)>,
) -> Result<(), AqError> {
    if let Value::Decimal(value) = value.untagged() {
        out.extend_from_slice(value.rendered().as_bytes());
        out.push(b'\n');
        return Ok(());
    }
    if let Value::Array(values) = value {
        if values.len() >= PARALLEL_SERIALIZE_MIN_ITEMS {
            let workers = std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1)
                .min(16);
            if workers > 1 {
                let slice: &[Value] = values;
                let chunk_len = slice.len().div_ceil(workers);
                let chunks: Result<Vec<Vec<u8>>, AqError> = std::thread::scope(|scope| {
                    let handles: Vec<_> = slice
                        .chunks(chunk_len)
                        .map(|chunk| {
                            scope.spawn(move || {
                                let mut buf = Vec::with_capacity(chunk.len() * 64);
                                let mut scratch = Vec::new();
                                for (i, item) in chunk.iter().enumerate() {
                                    if i > 0 {
                                        buf.push(b'\n');
                                    }
                                    buf.extend_from_slice(b"- ");
                                    write_yaml_node(
                                        &mut buf,
                                        item,
                                        2,
                                        YamlPos::AfterDash,
                                        sort_keys,
                                        &mut scratch,
                                    )?;
                                }
                                Ok(buf)
                            })
                        })
                        .collect();
                    handles
                        .into_iter()
                        .map(|h| h.join().expect("yaml serialize worker should not panic"))
                        .collect()
                });
                let chunks = chunks?;
                let total_bytes: usize = chunks.iter().map(Vec::len).sum();
                out.reserve(total_bytes + chunks.len() + 2);
                for (i, chunk) in chunks.iter().enumerate() {
                    if i > 0 {
                        out.push(b'\n');
                    }
                    out.extend_from_slice(chunk);
                }
                out.push(b'\n');
                return Ok(());
            }
        }
    }
    write_yaml_node(out, value, 0, YamlPos::Root, sort_keys, sort_scratch)?;
    out.push(b'\n');
    Ok(())
}

fn render_yaml_value(value: &Value, sort_keys: bool) -> Result<String, AqError> {
    let mut out = Vec::new();
    let mut sort_scratch = Vec::new();
    append_yaml_value(&mut out, value, sort_keys, &mut sort_scratch)?;
    String::from_utf8(out).map_err(|error| AqError::UnsupportedOutputFormat(error.to_string()))
}

fn prepare_output_value(value: &Value, sort_keys: bool) -> Cow<'_, Value> {
    if sort_keys {
        Cow::Owned(value.sort_object_keys(true))
    } else {
        Cow::Borrowed(value)
    }
}

fn parse_next_csv_row(
    input: &str,
    offset: &mut usize,
    end: usize,
    tabular_coercion: TabularCoercion,
    last_width: &mut usize,
) -> Option<Result<(Value, usize), AqError>> {
    let bytes = input.as_bytes();
    let mut pos = *offset;

    while pos < end {
        if bytes[pos] == b'\n' {
            pos += 1;
            continue;
        }
        if bytes[pos] == b'\r' {
            pos += if pos + 1 < end && bytes[pos + 1] == b'\n' {
                2
            } else {
                1
            };
            continue;
        }
        break;
    }
    if pos >= end {
        *offset = end;
        return None;
    }

    let row_start = pos;
    let mut row = Vec::with_capacity(*last_width);
    loop {
        if pos < end && bytes[pos] == b'"' {
            pos += 1;
            let start = pos;
            let mut field: Option<String> = None;
            let mut closed = false;
            while pos < end {
                if bytes[pos] == b'"' {
                    if pos + 1 < end && bytes[pos + 1] == b'"' {
                        let buf = field.get_or_insert_with(|| input[start..pos].to_string());
                        buf.push('"');
                        pos += 2;
                        continue;
                    }
                    closed = true;
                    break;
                }
                if let Some(buf) = &mut field {
                    let ch = input[pos..].chars().next().unwrap_or('\0');
                    buf.push(ch);
                    pos += ch.len_utf8();
                } else {
                    pos += 1;
                }
            }
            if !closed {
                *offset = end;
                return Some(Err(AqError::ParseInput {
                    format: "csv",
                    message: "unterminated quoted field".to_string(),
                }));
            }
            let text = field.unwrap_or_else(|| input[start..pos].to_string());
            pos += 1; // skip closing '"'
            row.push(coerce_tabular_field(text, tabular_coercion));
            if pos < end {
                match bytes[pos] {
                    b',' => {
                        pos += 1;
                        continue;
                    }
                    b'\n' => {
                        pos += 1;
                        break;
                    }
                    b'\r' => {
                        pos += if pos + 1 < end && bytes[pos + 1] == b'\n' {
                            2
                        } else {
                            1
                        };
                        break;
                    }
                    _ => {
                        *offset = end;
                        return Some(Err(AqError::ParseInput {
                            format: "csv",
                            message: "unexpected characters after closing quote".to_string(),
                        }));
                    }
                }
            } else {
                break;
            }
        } else {
            let start = pos;
            while pos < end {
                match bytes[pos] {
                    b',' | b'\n' | b'\r' => break,
                    b'"' => {
                        *offset = end;
                        return Some(Err(AqError::ParseInput {
                            format: "csv",
                            message: "unexpected quote in unquoted field".to_string(),
                        }));
                    }
                    _ => pos += 1,
                }
            }
            row.push(coerce_tabular_slice(&input[start..pos], tabular_coercion));
            if pos < end {
                match bytes[pos] {
                    b',' => {
                        pos += 1;
                        continue;
                    }
                    b'\n' => {
                        pos += 1;
                        break;
                    }
                    b'\r' => {
                        pos += if pos + 1 < end && bytes[pos + 1] == b'\n' {
                            2
                        } else {
                            1
                        };
                        break;
                    }
                    _ => unreachable!(),
                }
            } else {
                break;
            }
        }
    }

    *offset = pos;
    *last_width = row.len();
    Some(Ok((Value::array(row), pos - row_start)))
}

fn parse_csv_documents(
    input: &str,
    tabular_coercion: TabularCoercion,
) -> Result<Vec<Value>, AqError> {
    let mut rows = Vec::new();
    let mut offset = 0;
    let mut last_width = 0;
    let end = input.len();
    while let Some(row) =
        parse_next_csv_row(input, &mut offset, end, tabular_coercion, &mut last_width)
    {
        rows.push(row?.0);
    }
    Ok(rows)
}

fn parse_next_tsv_row(
    input: &str,
    offset: &mut usize,
    end: usize,
    line_number: &mut usize,
    tabular_coercion: TabularCoercion,
    last_width: &mut usize,
) -> Option<Result<(Value, usize), AqError>> {
    let bytes = input.as_bytes();
    loop {
        if *offset >= end {
            return None;
        }
        let start = *offset;
        let line_end = memchr::memchr(b'\n', &bytes[start..end]).map_or(end, |index| start + index);
        *offset = (line_end + 1).min(end);
        *line_number += 1;
        let line = input[start..line_end].trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        let mut row = Vec::with_capacity(*last_width);
        for field in line.split('\t') {
            if memchr::memchr(b'\\', field.as_bytes()).is_none() {
                row.push(coerce_tabular_slice(field, tabular_coercion));
            } else {
                match parse_tsv_field(field, *line_number) {
                    Ok(unescaped) => row.push(coerce_tabular_field(unescaped, tabular_coercion)),
                    Err(error) => return Some(Err(error)),
                }
            }
        }
        *last_width = row.len();
        return Some(Ok((Value::array(row), line_end - start)));
    }
}

fn parse_tsv_documents(
    input: &str,
    tabular_coercion: TabularCoercion,
) -> Result<Vec<Value>, AqError> {
    let mut rows = Vec::new();
    let mut offset = 0;
    let mut line_number = 0;
    let mut last_width = 0;
    let end = input.len();
    while let Some(row) = parse_next_tsv_row(
        input,
        &mut offset,
        end,
        &mut line_number,
        tabular_coercion,
        &mut last_width,
    ) {
        rows.push(row?.0);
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

fn coerce_tabular_slice(field: &str, tabular_coercion: TabularCoercion) -> Value {
    match tabular_coercion {
        TabularCoercion::Strings => Value::String(field.to_string()),
        TabularCoercion::InferScalars => infer_tabular_scalar_slice(field),
    }
}

fn coerce_tabular_field(field: String, tabular_coercion: TabularCoercion) -> Value {
    match tabular_coercion {
        TabularCoercion::Strings => Value::String(field),
        TabularCoercion::InferScalars => infer_tabular_scalar(field),
    }
}

fn infer_tabular_scalar_slice(field: &str) -> Value {
    if let Some(value) = try_infer_scalar(field) {
        return value;
    }
    Value::String(field.to_string())
}

fn infer_tabular_scalar(field: String) -> Value {
    if let Some(value) = try_infer_scalar(&field) {
        return value;
    }
    Value::String(field)
}

fn try_infer_scalar(field: &str) -> Option<Value> {
    let trimmed = field.trim();
    let first = *trimmed.as_bytes().first()?;
    match first {
        b't' => (trimmed == "true").then_some(Value::Bool(true)),
        b'f' => (trimmed == "false").then_some(Value::Bool(false)),
        b'n' => (trimmed == "null").then_some(Value::Null),
        b'-' | b'0'..=b'9' => {
            let bytes = trimmed.as_bytes();
            let is_plain_int = !bytes.contains(&b'.')
                && !bytes.contains(&b'e')
                && !bytes.contains(&b'E')
                && trimmed != "-0"
                && !((bytes[0] == b'0' && bytes.len() > 1)
                    || (bytes[0] == b'-' && bytes.len() > 2 && bytes[1] == b'0'));
            if is_plain_int {
                if let Ok(integer) = trimmed.parse::<i64>() {
                    return Some(Value::Integer(integer));
                }
            }
            let value = parse_json_str(trimmed).ok()?;
            match value.untagged() {
                Value::Null
                | Value::Bool(_)
                | Value::Integer(_)
                | Value::Decimal(_)
                | Value::Float(_) => Some(value),
                _ => None,
            }
        }
        _ => None,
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
    match value.untagged() {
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
    match value.untagged() {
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
        Value::Null => Ok("null".to_string()),
        Value::Bool(v) => Ok(if *v { "true" } else { "false" }.to_string()),
        Value::Integer(v) => Ok(v.to_string()),
        Value::Decimal(v) => Ok(v.rendered().to_string()),
        Value::Float(v) => Ok(render_json_float(*v)),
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
                if !headers.contains_key(key.as_str()) {
                    headers.insert(key.to_string(), ());
                }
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
                if let Some(value) = fields.get(header.as_str()) {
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
        Value::Tagged(tagged) => value_kind(&tagged.value),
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
                "value".into(),
                Value::tagged("!Thing", Value::String("x".to_string()))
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
                "name".into(),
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
                "numbers".into(),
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
            ("bytes".into(), Value::Bytes(vec![0, 127, 255])),
            (
                "text".into(),
                Value::String("quote\" and newline\n".to_string()),
            ),
            ("datetime".into(), Value::DateTime(datetime)),
            ("date".into(), Value::Date(date)),
            (
                "tagged".into(),
                Value::tagged(
                    "!Example",
                    Value::array(vec![Value::Null, Value::Bool(true)]),
                ),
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
                    ("name".into(), Value::String("alice".to_string())),
                    ("role".into(), Value::String("admin".to_string())),
                ])),
                Value::object(crate::value::ObjectMap::from_iter([
                    ("name".into(), Value::String("bob".to_string())),
                    ("role".into(), Value::String("ops".to_string())),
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
                    ("name".into(), Value::String("alice".to_string())),
                    ("role".into(), Value::String("admin".to_string())),
                ])),
                Value::object(crate::value::ObjectMap::from_iter([
                    ("name".into(), Value::String("bob".to_string())),
                    ("role".into(), Value::String("ops".to_string())),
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
                    ("name".into(), Value::String("alice".to_string())),
                    ("count".into(), Value::Integer(12)),
                    ("score".into(), Value::Float(3.5)),
                ])),
                Value::object(crate::value::ObjectMap::from_iter([
                    ("name".into(), Value::String("bob".to_string())),
                    ("count".into(), Value::Integer(2)),
                    ("score".into(), Value::Integer(42)),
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

    #[test]
    fn pure_rust_yaml_roundtrips_edge_cases() {
        let original = Value::object(crate::value::ObjectMap::from_iter([
            ("empty".into(), Value::String(String::new())),
            ("null_str".into(), Value::String("null".to_string())),
            ("bool_str".into(), Value::String("true".to_string())),
            ("num_str".into(), Value::String("0x10".to_string())),
            ("doc_sep".into(), Value::String("---".to_string())),
            ("colon_space".into(), Value::String("a: b".to_string())),
            ("single_quote".into(), Value::String("it's: ok".to_string())),
            (
                "multiline_clip".into(),
                Value::String("line1\nline2\n".to_string()),
            ),
            (
                "multiline_strip".into(),
                Value::String("line1\nline2".to_string()),
            ),
            (
                "multiline_keep".into(),
                Value::String("line1\n\n".to_string()),
            ),
            ("control".into(), Value::String("a\tb\rc\0d".to_string())),
            (
                "tagged_map".into(),
                Value::tagged(
                    "!Thing",
                    Value::object(crate::value::ObjectMap::from_iter([
                        ("b".into(), Value::Integer(2)),
                        ("a".into(), Value::Integer(1)),
                    ])),
                ),
            ),
            (
                "tagged_seq".into(),
                Value::tagged(
                    "!List",
                    Value::array(vec![Value::Integer(1), Value::Integer(2)]),
                ),
            ),
            (
                "nested_seq".into(),
                Value::array(vec![
                    Value::array(vec![Value::Integer(1), Value::Integer(2)]),
                    Value::array(vec![]),
                ]),
            ),
        ]));

        let rendered = render(
            std::slice::from_ref(&original),
            Format::Yaml,
            RenderOptions::default(),
        )
        .expect("yaml should render");
        let parsed = parse_text(&rendered, Format::Yaml).expect("yaml should re-parse");
        assert_eq!(parsed, vec![original.clone()]);

        let sorted = render(
            std::slice::from_ref(&original),
            Format::Yaml,
            RenderOptions {
                sort_keys: true,
                ..RenderOptions::default()
            },
        )
        .expect("sorted yaml should render");
        assert!(sorted.find("bool_str:").unwrap() < sorted.find("colon_space:").unwrap());

        let aliased = parse_text("base: &b\n  x: 1\ncopy: *b\n", Format::Yaml)
            .expect("aliases should resolve");
        assert_eq!(aliased.len(), 1);
        assert!(parse_text("loop: &l [*l]\n", Format::Yaml).is_err());
        assert!(parse_text("a: 1\na: 2\n", Format::Yaml).is_err());
        assert!(parse_text("? [1, 2]\n: v\n", Format::Yaml).is_err());
    }
}
