use std::path::PathBuf;

use crate::format::Format;
use crate::value::Value;

#[derive(Debug, thiserror::Error)]
pub enum AqError {
    #[error("{0}")]
    Message(String),
    #[error("{}", format_io_error(.path.as_deref(), .source))]
    Io {
        path: Option<PathBuf>,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse {format} input: {message}")]
    ParseInput {
        format: &'static str,
        message: String,
    },
    #[error("invalid expression: {0}")]
    InvalidExpression(String),
    #[cfg(feature = "starlark")]
    #[error("invalid starlark: {0}")]
    InvalidStarlark(String),
    #[error("query error: {0}")]
    Query(String),
    #[error("break")]
    Break,
    #[error("break")]
    BreakLabel(String),
    #[cfg(feature = "starlark")]
    #[error("starlark error: {0}")]
    Starlark(String),
    #[error("{}", format_thrown_value(.0))]
    Thrown(Value),
    #[error("cannot emit a multi-result stream as {format}")]
    OutputShape { format: Format },
    #[error("unsupported output format {0}")]
    UnsupportedOutputFormat(String),
    #[error(
        "cannot combine --null-input with file arguments under --starlark, --line-stream, or --in-place"
    )]
    NullInputWithFiles,
    /// `halt` or `halt_error`: stop everything, write `message` to stderr
    /// as is, and exit with `code`.
    #[error("{message}")]
    Halt { code: i32, message: String },
}

impl AqError {
    pub fn exit_code(&self) -> i32 {
        match self {
            AqError::Halt { code, .. } => *code,
            AqError::InvalidExpression(_) => 3,
            #[cfg(feature = "starlark")]
            AqError::InvalidStarlark(_) => 3,
            AqError::Io { .. } => 2,
            AqError::ParseInput { .. }
            | AqError::Query(_)
            | AqError::Thrown(_)
            | AqError::Break
            | AqError::BreakLabel(_) => 5,
            _ => 1,
        }
    }

    /// Errors that `try`, `?`, and `?//` pass through: breaking out of a
    /// label, and halting.
    pub fn is_uncatchable(&self) -> bool {
        matches!(self, AqError::BreakLabel(_) | AqError::Halt { .. })
    }

    pub fn is_stdout_broken_pipe(&self) -> bool {
        matches!(
            self,
            AqError::Io { path: None, source } if source.kind() == std::io::ErrorKind::BrokenPipe
        )
    }

    pub fn into_catch_value(self) -> Value {
        match self {
            AqError::Message(message) | AqError::Query(message) => Value::String(message),
            #[cfg(feature = "starlark")]
            AqError::InvalidStarlark(message) | AqError::Starlark(message) => {
                Value::String(message)
            }
            AqError::Break | AqError::BreakLabel(_) => Value::String("break".to_string()),
            AqError::Thrown(value) => value,
            other => Value::String(other.to_string()),
        }
    }

    pub fn io(path: Option<PathBuf>, source: std::io::Error) -> Self {
        Self::Io { path, source }
    }

    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }
}

fn format_io_error(path: Option<&std::path::Path>, source: &std::io::Error) -> String {
    match path {
        Some(path) => format!("I/O error for {}: {source}", path.display()),
        None => format!("I/O error: {source}"),
    }
}

fn format_thrown_value(value: &Value) -> String {
    match value {
        Value::String(value) => value.clone(),
        _ => {
            let rendered = value
                .to_json()
                .ok()
                .and_then(|value| serde_json::to_string(&value).ok())
                .unwrap_or_else(|| "<unrenderable value>".to_string());
            format!("(not a string): {rendered}")
        }
    }
}
