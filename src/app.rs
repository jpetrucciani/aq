#[cfg(feature = "starlark")]
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::Write;
use std::io::{BufRead, BufReader, IsTerminal};
use std::path::{Path, PathBuf};
#[cfg(feature = "starlark")]
use std::sync::Arc;
use std::sync::{mpsc, Condvar, Mutex};
use std::thread;

use clap::builder::{PossibleValuesParser, TypedValueParser};
use clap::{CommandFactory, Parser, ValueEnum, ValueHint};
use clap_complete::{generate, Shell};
use indexmap::IndexMap;
#[cfg(feature = "starlark")]
use reedline::{
    default_emacs_keybindings, Completer, DescriptionMode, Emacs, FileBackedHistory, IdeMenu,
    KeyCode, KeyModifiers, MenuBuilder, Prompt, PromptEditMode, PromptHistorySearch,
    PromptHistorySearchStatus, Reedline, ReedlineEvent, ReedlineMenu, Signal, Span, Suggestion,
    ValidationResult as ReedlineValidationResult, Validator,
};

use crate::color::colorize;
use crate::error::AqError;
use crate::format::{
    append_json_line, default_output_format, detect_format_for_input, detect_format_from_path,
    read_path_with_tabular_coercion, render, DetectConflictPolicy, DocumentReader, Format,
    InputDocument, JsonIndent, OutputTerminator, RenderOptions, TabularCoercion,
};
use crate::inplace::StagedWrite;
use crate::query::{
    evaluate_with_bindings_and_context, evaluate_with_bindings_and_context_streaming,
    parse_with_options, query_is_per_input, query_supports_top_level_json_array_streaming,
    static_root_object_fields, stream_events, try_evaluate_top_level_json_array,
    validate_streaming_query, EvaluationContext, ParseOptions, SourcedInput, StreamFailure,
};
#[cfg(feature = "starlark")]
use crate::starlark::{
    aq_helper_completion_detail, evaluate_file, evaluate_inline,
    starlark_top_level_builtin_completion_detail, starlark_top_level_builtin_description,
    starlark_top_level_builtin_signature, StarlarkCapabilities, StarlarkContext,
    StarlarkReplSession, StarlarkReplValue, STARLARK_TOP_LEVEL_BUILTINS,
};
use crate::value::{parse_json_str, parse_json_str_projected, CompactString, ObjectMap, Value};

const LONG_ABOUT: &str = "\
Read JSON, JSONL, TOML, YAML, CSV, or TSV, evaluate a jq-style query or
Starlark program, and render the results in the requested output format.";
const ENV_HELP: &str = "\
Environment:
  AQ_FLAGS                  Shell-like default flags prepended before argv
  AQ_DETECT_CONFLICTS       warn-fallback, extension, or sniff
  AQ_STARLARK_REPL_HISTORY  History file path for -P/--starlark-repl (empty disables)
  NO_COLOR                  Disable automatic syntax coloring on TTY output";
const LONG_HELP_FOOTER: &str = "\
Examples:
  aq '.name' config.yaml
  aq '.name' -
  aq -o yaml . config.json
  cat app.conf | aq -p yaml -o json .
  aq -f filter.jq data.json
  aq --slurp 'map(.id)' *.json
  aq --line-stream 'select(.status >= 500)' logs.jsonl
  aq -n --starlark '1 + 2'
  aq --starlark 'aq.slug(data[\"name\"])' user.json
  aq -n -P

Environment:
  AQ_FLAGS                  Shell-like default flags prepended before argv
  AQ_DETECT_CONFLICTS       warn-fallback, extension, or sniff
  AQ_STARLARK_REPL_HISTORY  History file path for -P/--starlark-repl (empty disables)
  NO_COLOR                  Disable automatic syntax coloring on TTY output";
const CLI_WORKER_STACK_SIZE: usize = 256 * 1024 * 1024;

#[derive(Debug, Default, Parser)]
#[command(
    name = "aq",
    version,
    about = "jq-compatible query tool for JSON, JSONL, YAML, TOML, CSV, and TSV",
    long_about = LONG_ABOUT,
    args_override_self = true,
    after_help = ENV_HELP,
    after_long_help = LONG_HELP_FOOTER
)]
pub struct Cli {
    #[arg(
        short = 'p',
        long,
        value_name = "FMT",
        value_parser = input_format_parser(),
        help_heading = "Input",
        help = "Read input as FMT instead of detecting it from the file extension and content"
    )]
    input_format: Option<Format>,
    #[arg(
        short = 'f',
        long,
        value_name = "FILE",
        value_hint = ValueHint::FilePath,
        help_heading = "Input",
        help = "Read the query from FILE, as jq does; EXPRESSION is then the first input file"
    )]
    from_file: Option<PathBuf>,
    #[arg(
        short = 'o',
        long,
        value_name = "FMT",
        value_enum,
        help_heading = "Output",
        help = "Write results as FMT; defaults to the input format when all inputs share one, else JSON"
    )]
    output_format: Option<Format>,
    #[arg(
        short = 's',
        long,
        help_heading = "Input",
        help = "Read all input documents into one array before evaluation"
    )]
    slurp: bool,
    #[arg(
        short = 'c',
        long,
        visible_alias = "compact-output",
        help_heading = "Output",
        help = "Use compact rendering when the output format supports it"
    )]
    compact: bool,
    #[arg(
        short = 'C',
        long,
        visible_alias = "color",
        overrides_with = "monochrome_output",
        help_heading = "Output",
        help = "Force colorized output"
    )]
    color_output: bool,
    #[arg(
        short = 'M',
        long,
        visible_alias = "no-color",
        overrides_with = "color_output",
        help_heading = "Output",
        help = "Disable colorized output"
    )]
    monochrome_output: bool,
    #[arg(
        short = 'r',
        long,
        help_heading = "Output",
        help = "Write string results without JSON quoting"
    )]
    raw_output: bool,
    #[arg(
        short = 'j',
        long,
        conflicts_with = "raw_output0",
        help_heading = "Output",
        help = "Suppress the trailing newline between outputs"
    )]
    join_output: bool,
    #[arg(
        long,
        conflicts_with = "join_output",
        help_heading = "Output",
        help = "Write string results without JSON quoting and terminate each result with NUL"
    )]
    raw_output0: bool,
    #[arg(
        short = 'R',
        long,
        help_heading = "Input",
        help = "Read each input line as a raw string instead of parsing structured data"
    )]
    raw_input: bool,
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        default_value_t = TabularCoercion::Strings,
        help_heading = "Input",
        help = "Keep CSV and TSV fields as strings, or infer numbers, booleans, and nulls"
    )]
    tabular_coercion: TabularCoercion,
    #[arg(
        short = 'S',
        long,
        help_heading = "Output",
        help = "Sort object keys before rendering"
    )]
    sort_keys: bool,
    #[arg(
        long,
        overrides_with = "indent",
        help_heading = "Output",
        help = "Indent JSON output with tabs"
    )]
    tab: bool,
    #[arg(
        long,
        value_name = "N",
        value_parser = clap::value_parser!(i8).range(-1..=7),
        overrides_with = "tab",
        help_heading = "Output",
        help = "Indent JSON output with N spaces (-1..=7, default 2; -1 for tabs)"
    )]
    indent: Option<i8>,
    #[arg(
        short = 'i',
        long,
        help_heading = "Advanced",
        help = "Rewrite file arguments atomically; comment and formatting preservation is not guaranteed"
    )]
    in_place: bool,
    #[arg(
        long,
        visible_alias = "completions",
        value_name = "SHELL",
        value_enum,
        help_heading = "Advanced",
        help = "Print a shell completion script and exit"
    )]
    generate_completions: Option<CompletionShell>,
    #[arg(
        short = 'n',
        long,
        help_heading = "Input",
        help = "Run the expression once with null instead of reading input documents"
    )]
    null_input: bool,
    #[arg(
        long,
        value_names = ["NAME", "VALUE"],
        num_args = 2,
        action = clap::ArgAction::Append,
        help_heading = "Query Variables",
        help = "Bind a string variable, available as $NAME"
    )]
    arg: Vec<String>,
    #[arg(
        long,
        conflicts_with = "jsonargs",
        help_heading = "Query Variables",
        help = "Treat remaining FILES as positional string arguments in $ARGS.positional"
    )]
    args: bool,
    #[arg(
        long,
        value_names = ["NAME", "JSON"],
        num_args = 2,
        action = clap::ArgAction::Append,
        help_heading = "Query Variables",
        help = "Bind a JSON variable, available as $NAME"
    )]
    argjson: Vec<String>,
    #[arg(
        long,
        conflicts_with = "args",
        help_heading = "Query Variables",
        help = "Treat remaining FILES as positional JSON arguments in $ARGS.positional"
    )]
    jsonargs: bool,
    #[arg(
        long,
        value_names = ["NAME", "PATH"],
        num_args = 2,
        action = clap::ArgAction::Append,
        help_heading = "Query Variables",
        help = "Bind a string variable from a file's raw text contents"
    )]
    rawfile: Vec<String>,
    #[arg(
        long,
        value_names = ["NAME", "PATH"],
        num_args = 2,
        action = clap::ArgAction::Append,
        help_heading = "Query Variables",
        help = "Bind a variable to all parsed documents from a file as an array"
    )]
    slurpfile: Vec<String>,
    #[arg(
        long,
        short = 'L',
        value_name = "DIR",
        value_hint = ValueHint::DirPath,
        action = clap::ArgAction::Append,
        help_heading = "Advanced",
        help = "Add a directory to the jq-style module search path"
    )]
    library_path: Vec<PathBuf>,
    #[arg(
        long,
        help_heading = "Starlark",
        help = "Evaluate EXPRESSION as Starlark with top-level data bound to the input value"
    )]
    starlark: bool,
    #[arg(
        short = 'F',
        long,
        value_name = "FILE",
        value_hint = ValueHint::FilePath,
        help_heading = "Starlark",
        help = "Run a Starlark file by calling main(data); EXPRESSION is then the first input file"
    )]
    starlark_file: Option<PathBuf>,
    #[arg(
        short = 'P',
        long,
        help_heading = "Starlark",
        help = "Start a persistent Starlark REPL; EXPRESSION is then the first input file",
        long_help = "Start a persistent Starlark REPL with line editing, history, menu completion, Ctrl-C cancel, and Ctrl-D exit on a tty; EXPRESSION is then the first input file"
    )]
    starlark_repl: bool,
    #[arg(
        long,
        help_heading = "Starlark",
        help = "Allow Starlark programs to read and write files"
    )]
    starlark_filesystem: bool,
    #[arg(
        long,
        help_heading = "Starlark",
        help = "Allow Starlark programs to read environment variables"
    )]
    starlark_environment: bool,
    #[arg(
        long,
        help_heading = "Starlark",
        help = "Allow Starlark date, time, and clock helpers"
    )]
    starlark_time: bool,
    #[arg(
        long,
        help_heading = "Starlark",
        help = "Enable all Starlark capability flags"
    )]
    starlark_unsafe: bool,
    #[arg(
        long,
        help_heading = "Input",
        help = "Parse input as a stream of [path, leaf] events, as jq does (see tostream)"
    )]
    stream: bool,
    #[arg(
        long,
        help_heading = "Input",
        help = "Evaluate each JSONL line (or --raw-input line) as it arrives, for unbounded input"
    )]
    line_stream: bool,
    #[arg(
        long,
        help_heading = "Advanced",
        help = "Print the parsed query AST and exit"
    )]
    explain: bool,
    #[arg(
        short = 'a',
        long,
        help_heading = "Output",
        help = "Escape every non-ASCII character in JSON output, as jq does"
    )]
    ascii_output: bool,
    #[arg(
        long,
        help_heading = "Output",
        help = "Write an ASCII RS (0x1e) before each JSON result (RFC 7464 text sequences)"
    )]
    seq: bool,
    #[arg(long, help_heading = "Output", help = "Flush output after each result")]
    unbuffered: bool,
    #[arg(
        short = 'b',
        long,
        hide = true,
        help = "Accepted for jq compatibility; output is never newline-translated"
    )]
    binary: bool,
    #[arg(
        short = 'e',
        long,
        help_heading = "Advanced",
        help = "Exit 0 if the last output is truthy, 1 if it is false or null, 4 if there was no output"
    )]
    exit_status: bool,
    #[arg(
        long,
        value_name = "POLICY",
        value_enum,
        help_heading = "Advanced",
        help = "Choose how extension-vs-content format conflicts are resolved (default warn-fallback, env AQ_DETECT_CONFLICTS)"
    )]
    detect_conflicts: Option<DetectConflictPolicy>,
    /// jq-style query to run, defaults to `.` when omitted.
    #[arg(allow_hyphen_values = true, value_hint = ValueHint::Other)]
    expression: Option<String>,
    /// Input files. Reads stdin when omitted. Use `-` to read stdin explicitly.
    #[arg(value_hint = ValueHint::FilePath)]
    files: Vec<PathBuf>,
}

/// Accepts every format except output-only `table`.
fn input_format_parser() -> impl TypedValueParser<Value = Format> {
    PossibleValuesParser::new(
        Format::value_variants()
            .iter()
            .filter(|format| **format != Format::Table)
            .filter_map(ValueEnum::to_possible_value),
    )
    .try_map(|raw| Format::from_str(&raw, true))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum CompletionShell {
    Bash,
    Elvish,
    Fish,
    #[value(name = "powershell")]
    PowerShell,
    Zsh,
}

impl CompletionShell {
    fn into_shell(self) -> Shell {
        match self {
            CompletionShell::Bash => Shell::Bash,
            CompletionShell::Elvish => Shell::Elvish,
            CompletionShell::Fish => Shell::Fish,
            CompletionShell::PowerShell => Shell::PowerShell,
            CompletionShell::Zsh => Shell::Zsh,
        }
    }
}

impl Cli {
    fn has_starlark_capability_flags(&self) -> bool {
        self.starlark_filesystem
            || self.starlark_environment
            || self.starlark_time
            || self.starlark_unsafe
    }

    fn has_query_variable_flags(&self) -> bool {
        self.args
            || self.jsonargs
            || !self.arg.is_empty()
            || !self.argjson.is_empty()
            || !self.rawfile.is_empty()
            || !self.slurpfile.is_empty()
    }

    fn raw_output_mode(&self) -> OutputTerminator {
        if self.raw_output0 {
            OutputTerminator::Nul
        } else if self.join_output {
            OutputTerminator::None
        } else {
            OutputTerminator::Newline
        }
    }

    fn uses_raw_output(&self) -> bool {
        self.raw_output || self.join_output || self.raw_output0
    }

    fn json_indent(&self) -> JsonIndent {
        if self.tab || self.indent == Some(-1) {
            JsonIndent::Tab
        } else {
            JsonIndent::Spaces(self.indent.unwrap_or(2) as u8)
        }
    }

    fn render_options(&self) -> RenderOptions {
        RenderOptions {
            compact: self.compact,
            raw_output: self.uses_raw_output(),
            terminator: self.raw_output_mode(),
            sort_keys: self.sort_keys,
            json_indent: self.json_indent(),
            ascii_output: self.ascii_output,
        }
    }

    fn use_color(&self) -> bool {
        if self.monochrome_output {
            return false;
        }
        if self.color_output {
            return true;
        }
        std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none()
    }

    fn input_files(&self) -> Vec<PathBuf> {
        if self.args || self.jsonargs {
            return Vec::new();
        }
        if self.starlark_file.is_some() || self.starlark_repl {
            let mut files =
                Vec::with_capacity(self.files.len() + usize::from(self.expression.is_some()));
            if let Some(first_file) = &self.expression {
                files.push(PathBuf::from(first_file));
            }
            files.extend(self.files.iter().cloned());
            files
        } else {
            self.files.clone()
        }
    }
}

pub fn run_cli() -> i32 {
    let cli = match parse_cli() {
        Ok(cli) => cli,
        Err(CliParseError::Clap(error)) => {
            let _ = error.print();
            return error.exit_code();
        }
        Err(CliParseError::Env(message)) => {
            eprintln!("{message}");
            return 2;
        }
    };
    let result = if can_run_on_main_thread(&cli) {
        run(cli)
    } else {
        match thread::Builder::new()
            .stack_size(CLI_WORKER_STACK_SIZE)
            .spawn(move || run(cli))
        {
            Ok(handle) => match handle.join() {
                Ok(result) => result,
                Err(_) => {
                    eprintln!("aq worker thread panicked");
                    return 1;
                }
            },
            Err(error) => {
                eprintln!("failed to spawn aq worker thread: {error}");
                return 1;
            }
        }
    };
    match result {
        Ok(code) => code,
        Err(error) if error.is_stdout_broken_pipe() => 0,
        Err(AqError::Halt { code, message }) => {
            let mut stderr = std::io::stderr();
            let _ = stderr.write_all(message.as_bytes());
            let _ = stderr.flush();
            code
        }
        Err(error) => {
            eprintln!("{error}");
            error.exit_code()
        }
    }
}

enum CliParseError {
    Clap(clap::Error),
    Env(String),
}

fn has_end_of_options_marker(args: &[OsString]) -> bool {
    let mut i = 1;
    while i < args.len() {
        let Some(arg) = args[i].to_str() else {
            i += 1;
            continue;
        };
        if arg == "--" {
            return true;
        }
        if matches!(arg, "--arg" | "--argjson" | "--rawfile" | "--slurpfile") {
            i += 3;
            continue;
        }
        if matches!(
            arg,
            "-p" | "--input-format"
                | "-f"
                | "--from-file"
                | "-o"
                | "--output-format"
                | "--tabular-coercion"
                | "--indent"
                | "--generate-completions"
                | "--completions"
                | "-L"
                | "--library-path"
                | "-F"
                | "--starlark-file"
                | "--detect-conflicts"
        ) {
            i += 2;
            continue;
        }
        i += 1;
    }
    false
}

fn suggest_similar_flag(unknown: &str) -> Option<String> {
    let needle = unknown.strip_prefix("--")?;
    let command = Cli::command();
    let mut best: Option<(usize, String)> = None;
    for arg in command.get_arguments() {
        let candidates = arg
            .get_long()
            .into_iter()
            .chain(arg.get_visible_aliases().into_iter().flatten());
        for cand in candidates {
            let dist = levenshtein(needle, cand);
            if dist <= 2 && best.as_ref().is_none_or(|(d, _)| dist < *d) {
                best = Some((dist, format!("--{cand}")));
            }
        }
    }
    best.map(|(_, flag)| flag)
}

fn levenshtein(a: &str, b: &str) -> usize {
    let b_chars: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b_chars.len()).collect();
    let mut curr = vec![0; b_chars.len() + 1];
    for (i, ca) in a.chars().enumerate() {
        curr[0] = i + 1;
        for (j, &cb) in b_chars.iter().enumerate() {
            let cost = usize::from(ca != cb);
            curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b_chars.len()]
}

fn parse_cli() -> Result<Cli, CliParseError> {
    let env_args = parse_aq_flags_env().map_err(CliParseError::Env)?;
    let argv = std::env::args_os().collect::<Vec<_>>();
    let mut merged = Vec::with_capacity(argv.len() + env_args.len());
    merged.push(
        argv.first()
            .cloned()
            .unwrap_or_else(|| OsString::from("aq")),
    );
    merged.extend(env_args.into_iter().map(OsString::from));
    merged.extend(argv.into_iter().skip(1));
    if let Some(cli) = try_parse_cli_fast(&merged) {
        return Ok(cli);
    }
    let ended_options = has_end_of_options_marker(&merged);
    let cli = Cli::try_parse_from(merged).map_err(CliParseError::Clap)?;
    // The expression may start with `-`, as in jq's `-1 * 0`, but something
    // shaped like a flag is an unknown flag, not a program.
    if let Some(expression) = cli.expression.as_deref() {
        let mut chars = expression.chars();
        let looks_like_flag = chars.next() == Some('-')
            && chars
                .next()
                .is_some_and(|next| next == '-' || next.is_ascii_alphabetic());
        if looks_like_flag && !ended_options {
            let mut message = format!("unexpected argument '{expression}' found");
            if let Some(suggestion) = suggest_similar_flag(expression) {
                message.push_str(&format!(
                    "\n\n  tip: a similar argument exists: '{suggestion}'"
                ));
            }
            return Err(CliParseError::Clap(
                Cli::command().error(clap::error::ErrorKind::UnknownArgument, message),
            ));
        }
    }
    Ok(cli)
}

fn parse_format_fast(raw: &str, allow_table: bool) -> Option<Format> {
    match raw {
        "json" => Some(Format::Json),
        "jsonl" | "ndjson" => Some(Format::Jsonl),
        "toml" => Some(Format::Toml),
        "yaml" | "yml" => Some(Format::Yaml),
        "csv" => Some(Format::Csv),
        "tsv" => Some(Format::Tsv),
        "table" if allow_table => Some(Format::Table),
        _ => None,
    }
}

/// Fast-path parser for common short-flag CLI invocations, avoiding `clap`'s
/// full command-graph construction on startup-sensitive runs. Returns `None`
/// for anything complex so `clap` handles help, errors, and long options.
fn try_parse_cli_fast(merged: &[OsString]) -> Option<Cli> {
    let mut cli = Cli::default();
    let mut i = 1;
    while i < merged.len() {
        let arg = merged[i].to_str()?;
        if cli.expression.is_none() && arg.starts_with('-') {
            if arg.len() < 2 || arg.starts_with("--") {
                return None;
            }
            let bytes = &arg.as_bytes()[1..];
            if !bytes[0].is_ascii_alphabetic() {
                return None;
            }
            for (pos, &b) in bytes.iter().enumerate() {
                let is_last = pos + 1 == bytes.len();
                match b {
                    b'c' => cli.compact = true,
                    b'r' => cli.raw_output = true,
                    b'n' => cli.null_input = true,
                    b's' => cli.slurp = true,
                    b'S' => cli.sort_keys = true,
                    b'e' => cli.exit_status = true,
                    b'a' => cli.ascii_output = true,
                    b'R' => cli.raw_input = true,
                    b'j' => cli.join_output = true,
                    b'b' => cli.binary = true,
                    b'C' => {
                        cli.color_output = true;
                        cli.monochrome_output = false;
                    }
                    b'M' => {
                        cli.monochrome_output = true;
                        cli.color_output = false;
                    }
                    b'p' if is_last => {
                        i += 1;
                        let val = merged.get(i)?.to_str()?;
                        cli.input_format = Some(parse_format_fast(val, false)?);
                    }
                    b'o' if is_last => {
                        i += 1;
                        let val = merged.get(i)?.to_str()?;
                        cli.output_format = Some(parse_format_fast(val, true)?);
                    }
                    _ => return None,
                }
            }
        } else if cli.expression.is_none() {
            cli.expression = Some(arg.to_string());
        } else {
            if arg.starts_with('-') && arg != "-" {
                return None;
            }
            cli.files.push(PathBuf::from(arg));
        }
        i += 1;
    }
    Some(cli)
}

/// True when the invocation is guaranteed not to need a 256 MiB worker stack,
/// avoiding OS thread creation and a second mimalloc heap on small runs.
#[cfg(unix)]
fn can_run_on_main_thread(cli: &Cli) -> bool {
    if cli.starlark
        || cli.starlark_file.is_some()
        || cli.starlark_repl
        || cli.from_file.is_some()
        || !cli.library_path.is_empty()
        || cli.generate_completions.is_some()
        || !cli.slurpfile.is_empty()
        || !cli.rawfile.is_empty()
        || !cli.argjson.is_empty()
    {
        return false;
    }
    if let Some(expr) = cli.expression.as_deref() {
        if expr.len() > 512
            || expr.contains("def ")
            || expr.contains("def\t")
            || expr.contains("def\n")
            || expr.contains("walk")
            || expr.contains("recurse")
            || expr.contains("..")
            || expr.contains("while")
            || expr.contains("until")
            || expr.contains("repeat")
            || expr.contains("fromjson")
            || expr.contains("tojson")
            || expr.contains("import")
            || expr.contains("include")
        {
            return false;
        }
    }
    if cli.null_input {
        return true;
    }
    if cli.files.is_empty() {
        return false;
    }
    cli.files.iter().all(|path| {
        path.as_os_str() != "-"
            && std::fs::metadata(path)
                .map(|meta| meta.is_file() && meta.len() < 4096)
                .unwrap_or(false)
    })
}

#[cfg(not(unix))]
fn can_run_on_main_thread(_cli: &Cli) -> bool {
    false
}

fn parse_aq_flags_env() -> Result<Vec<String>, String> {
    let raw = match std::env::var("AQ_FLAGS") {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(Vec::new()),
        Err(error) => return Err(format!("failed to read AQ_FLAGS: {error}")),
    };
    split_shell_like_words(&raw).map_err(|error| format!("failed to parse AQ_FLAGS: {error}"))
}

fn split_shell_like_words(input: &str) -> Result<Vec<String>, String> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum QuoteMode {
        None,
        Single,
        Double,
    }

    let mut out = Vec::new();
    let mut current = String::new();
    let mut mode = QuoteMode::None;
    let mut escaped = false;
    let mut token_started = false;

    for ch in input.chars() {
        match mode {
            QuoteMode::None => {
                if escaped {
                    current.push(ch);
                    escaped = false;
                    token_started = true;
                    continue;
                }

                match ch {
                    '\\' => {
                        escaped = true;
                        token_started = true;
                    }
                    '\'' => {
                        mode = QuoteMode::Single;
                        token_started = true;
                    }
                    '"' => {
                        mode = QuoteMode::Double;
                        token_started = true;
                    }
                    _ if ch.is_whitespace() => {
                        if token_started {
                            out.push(std::mem::take(&mut current));
                            token_started = false;
                        }
                    }
                    _ => {
                        current.push(ch);
                        token_started = true;
                    }
                }
            }
            QuoteMode::Single => {
                if ch == '\'' {
                    mode = QuoteMode::None;
                } else {
                    current.push(ch);
                }
            }
            QuoteMode::Double => {
                if escaped {
                    current.push(unescape_shell_char(ch));
                    escaped = false;
                } else {
                    match ch {
                        '\\' => escaped = true,
                        '"' => mode = QuoteMode::None,
                        _ => current.push(ch),
                    }
                }
            }
        }
    }

    if escaped {
        return Err("trailing escape".to_string());
    }
    match mode {
        QuoteMode::None => {}
        QuoteMode::Single => return Err("unterminated single quote".to_string()),
        QuoteMode::Double => return Err("unterminated double quote".to_string()),
    }
    if token_started {
        out.push(current);
    }
    Ok(out)
}

fn unescape_shell_char(ch: char) -> char {
    match ch {
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        other => other,
    }
}

pub fn run(cli: Cli) -> Result<i32, AqError> {
    if let Some(shell) = cli.generate_completions {
        let mut command = Cli::command();
        let mut script = Vec::new();
        generate(shell.into_shell(), &mut command, "aq", &mut script);
        write_stdout(&script)?;
        return Ok(0);
    }

    let starlark_mode = cli.starlark || cli.starlark_file.is_some() || cli.starlark_repl;
    if starlark_mode && cli.from_file.is_some() {
        return Err(AqError::message(
            "cannot combine -f/--from-file with --starlark, --starlark-file, or --starlark-repl",
        ));
    }
    let cli = resolve_from_file(cli)?;

    let starlark_entrypoints = usize::from(cli.starlark)
        + usize::from(cli.starlark_file.is_some())
        + usize::from(cli.starlark_repl);
    if starlark_entrypoints > 1 {
        return Err(AqError::message(
            "cannot combine --starlark, --starlark-file, and --starlark-repl",
        ));
    }
    if cli.has_starlark_capability_flags() && !starlark_mode {
        return Err(AqError::message(
            "starlark capability flags require --starlark, --starlark-file, or --starlark-repl",
        ));
    }
    if starlark_mode && cli.has_query_variable_flags() {
        return Err(AqError::message(
            "--args, --jsonargs, --arg, --argjson, --rawfile, and --slurpfile are not supported with --starlark",
        ));
    }
    if starlark_mode && !cli.library_path.is_empty() {
        return Err(AqError::message(
            "--library-path is not supported with --starlark",
        ));
    }
    if cli.exit_status && (cli.line_stream || cli.in_place) {
        return Err(AqError::message(
            "-e/--exit-status is not supported with --line-stream or --in-place",
        ));
    }

    let input_files = cli.input_files();
    // Like jq, `-n` with files leaves them readable through `input`/`inputs`;
    // the other modes have no way to reach them.
    if cli.null_input
        && !input_files.is_empty()
        && (starlark_mode || cli.line_stream || cli.in_place)
    {
        return Err(AqError::NullInputWithFiles);
    }

    let detect_conflicts = resolve_detect_conflicts(cli.detect_conflicts)?;
    let query_bindings = build_query_bindings(&cli, detect_conflicts)?;
    if cli.in_place {
        validate_in_place_mode(&cli, &input_files)?;
    }
    if starlark_mode {
        #[cfg(feature = "starlark")]
        {
            if cli.starlark_repl {
                return run_starlark_repl(&cli, &input_files, detect_conflicts);
            }
            return run_starlark(&cli, &input_files, detect_conflicts);
        }
        #[cfg(not(feature = "starlark"))]
        {
            let _ = detect_conflicts;
            return Err(AqError::message(
                "this build does not include starlark support",
            ));
        }
    }

    let expression = cli.expression.clone().unwrap_or_else(|| ".".to_string());
    let current_dir = std::env::current_dir().map_err(|error| {
        AqError::message(format!("failed to resolve current directory: {error}"))
    })?;
    let parse_options =
        ParseOptions::with_module_search_paths(current_dir, cli.library_path.clone());
    let query = parse_with_options(&expression, &parse_options)?;
    if cli.explain {
        write_stdout(format!("{query:#?}\n").as_bytes())?;
        return Ok(0);
    }
    if cli.line_stream {
        validate_stream_output_format(&cli)?;
        validate_streaming_query(&query)?;
        return run_streaming(&cli, &query, &query_bindings, detect_conflicts);
    }
    if cli.in_place {
        return run_query_in_place(
            &cli,
            &query,
            &query_bindings,
            &input_files,
            detect_conflicts,
        );
    }

    let reads_inputs = validate_streaming_query(&query).is_err();
    if let Some(code) = try_run_top_level_json_array_fast(
        &cli,
        &expression,
        &parse_options,
        &query,
        &query_bindings,
        &input_files,
        detect_conflicts,
        reads_inputs,
    )? {
        return Ok(code);
    }
    let readers = open_query_inputs(&cli, &input_files, detect_conflicts, reads_inputs)?;
    let input_formats: Vec<Format> = readers.iter().filter_map(DocumentReader::format).collect();
    let output_format = cli
        .output_format
        .unwrap_or_else(|| default_output_format(&input_formats));
    let mut output = ResultWriter::new(&cli, output_format);
    let evaluated = match parallel_workers(&cli, &query, &readers, output_format) {
        Some(workers) => evaluate_inputs_parallel(
            &ParallelQuery {
                expression: &expression,
                parse_options: &parse_options,
                bindings: &query_bindings,
                cli: &cli,
                format: output_format,
            },
            readers,
            workers,
            &mut output,
        ),
        None => evaluate_inputs(&query, &query_bindings, readers, &cli, &mut output),
    };
    let code = output.exit_status();
    let succeeded = evaluated.is_ok() && output.last_input_failed != Some(true);
    let finished = output.finish(succeeded);
    evaluated?;
    finished?;
    Ok(code)
}

#[cfg(feature = "starlark")]
const STARLARK_REPL_PROMPT: &str = "aq> ";
#[cfg(feature = "starlark")]
const STARLARK_REPL_CONTINUATION_PROMPT: &str = "... ";
#[cfg(feature = "starlark")]
const STARLARK_REPL_COMPLETION_MENU: &str = "aq_starlark_completion_menu";
#[cfg(feature = "starlark")]
const STARLARK_REPL_HISTORY_SIZE: usize = 1_000;
#[cfg(feature = "starlark")]
const STARLARK_REPL_COMMANDS: &[(&str, &str, &str)] = &[
    (":help", ":help", "show repl commands"),
    (":quit", ":quit", "exit the repl"),
    (":exit", ":exit", "exit the repl"),
    (
        ":data",
        ":data [EXPR]",
        "print current data or evaluate EXPR and replace it",
    ),
    (
        ":type",
        ":type EXPR",
        "evaluate EXPR and print its Starlark type without changing ans",
    ),
    (
        ":doc",
        ":doc NAME",
        "show a signature and summary for a helper, command, constant, or binding",
    ),
    (
        ":constants",
        ":constants",
        "print well-known repl constants and literals",
    ),
    (
        ":capabilities",
        ":capabilities",
        "print enabled Starlark capabilities",
    ),
    (":globals", ":globals", "print current top-level names"),
    (":aq", ":aq [PREFIX]", "list aq helper names"),
    (
        ":load",
        ":load PATH",
        "evaluate a Starlark file inside the session",
    ),
    (
        ":format",
        ":format [FORMAT]",
        "print or change the output format",
    ),
    (":pwd", ":pwd", "print the current base directory"),
    (
        ":reset",
        ":reset",
        "restore the original session data and bindings",
    ),
];
#[cfg(feature = "starlark")]
const STARLARK_REPL_FORMATS: &[(&str, &str)] = &[
    ("json", "render aq-compatible values as JSON"),
    (
        "jsonl",
        "render aq-compatible values as newline-delimited JSON",
    ),
    ("toml", "render aq-compatible values as TOML"),
    ("yaml", "render aq-compatible values as YAML"),
    ("csv", "render aq-compatible values as CSV"),
    ("tsv", "render aq-compatible values as TSV"),
    ("table", "render aq-compatible values as a terminal table"),
];
#[cfg(feature = "starlark")]
const STARLARK_REPL_KEYWORDS: &[&str] = &[
    "None", "True", "False", "and", "as", "break", "continue", "def", "elif", "else", "for", "if",
    "in", "lambda", "load", "not", "or", "pass", "return",
];
#[cfg(feature = "starlark")]
const STARLARK_REPL_CONSTANTS: &[(&str, &str, &str)] = &[
    (
        "data",
        "binding",
        "current input value for this repl session",
    ),
    (
        "aq",
        "namespace",
        "aq helper namespace for builtins and utility functions",
    ),
    (
        "ans",
        "binding",
        "most recent non-None result, available after the first result",
    ),
    (
        "prev",
        "binding",
        "previous ans value, available after the second result",
    ),
    (
        "_",
        "binding",
        "alias for ans, available after the first result",
    ),
    ("None", "literal", "Starlark null literal"),
    ("True", "literal", "Starlark true literal"),
    ("False", "literal", "Starlark false literal"),
];

#[cfg(feature = "starlark")]
fn starlark_repl_special_name_description(name: &str) -> Option<String> {
    match name {
        "data" => Some("current input value for this repl session".to_string()),
        "aq" => Some("aq helper namespace for builtins and utility functions".to_string()),
        "ans" => Some("most recent non-None result, available after the first result".to_string()),
        "prev" => Some("previous ans value, available after the second result".to_string()),
        "_" => Some("alias for ans, available after the first result".to_string()),
        "None" => Some("Starlark null literal".to_string()),
        "True" => Some("Starlark true literal".to_string()),
        "False" => Some("Starlark false literal".to_string()),
        _ => None,
    }
}

#[cfg(feature = "starlark")]
fn starlark_repl_top_level_builtin_doc_value(name: &str) -> Option<StarlarkReplValue> {
    let signature = starlark_top_level_builtin_signature(name)?;
    let description = starlark_top_level_builtin_description(name)?;
    let mut fields = ObjectMap::default();
    fields.insert("name".into(), Value::String(name.to_string()));
    fields.insert("kind".into(), Value::String("builtin".to_string()));
    fields.insert("signature".into(), Value::String(signature.to_string()));
    fields.insert("description".into(), Value::String(description.to_string()));
    Some(StarlarkReplValue::Aq(Value::object(fields)))
}

#[cfg(feature = "starlark")]
fn starlark_repl_command_detail(name: &str) -> Option<String> {
    STARLARK_REPL_COMMANDS
        .iter()
        .find(|(command, _, _)| *command == name)
        .map(|(_, signature, description)| format!("{signature}\n{description}"))
}

#[cfg(feature = "starlark")]
fn starlark_repl_command_doc_value(name: &str) -> Option<StarlarkReplValue> {
    STARLARK_REPL_COMMANDS
        .iter()
        .find(|(command, _, _)| *command == name)
        .map(|(command, signature, description)| {
            let mut fields = ObjectMap::default();
            fields.insert("name".into(), Value::String((*command).to_string()));
            fields.insert("kind".into(), Value::String("command".to_string()));
            fields.insert("signature".into(), Value::String((*signature).to_string()));
            fields.insert(
                "description".into(),
                Value::String((*description).to_string()),
            );
            StarlarkReplValue::Aq(Value::object(fields))
        })
}

#[cfg(feature = "starlark")]
fn starlark_repl_capabilities_value(session: &StarlarkReplSession) -> StarlarkReplValue {
    let capabilities = session.capabilities();
    let mut fields = ObjectMap::default();
    fields.insert("filesystem".into(), Value::Bool(capabilities.filesystem));
    fields.insert("environment".into(), Value::Bool(capabilities.environment));
    fields.insert("time".into(), Value::Bool(capabilities.time));
    StarlarkReplValue::Aq(Value::object(fields))
}

#[cfg(feature = "starlark")]
fn starlark_repl_helper_requirement(name: &str) -> Option<&'static str> {
    match name {
        "base_dir" | "copy" | "exists" | "glob" | "hash_file" | "is_dir" | "is_file"
        | "list_dir" | "mkdir" | "read" | "read_all" | "read_all_as" | "read_as" | "read_glob"
        | "read_glob_all" | "read_glob_all_as" | "read_glob_as" | "read_text"
        | "read_text_glob" | "relative_path" | "remove" | "rename" | "resolve_path"
        | "rewrite_text" | "rewrite_text_glob" | "stat" | "walk_files" | "write" | "write_all"
        | "write_batch" | "write_batch_all" | "write_text" | "write_text_batch" => {
            Some("filesystem")
        }
        "env" => Some("environment"),
        "now" | "timestamp" | "today" => Some("time"),
        _ => None,
    }
}

#[cfg(feature = "starlark")]
fn starlark_repl_helper_doc_value(name: &str) -> Option<StarlarkReplValue> {
    let helper_name = name.strip_prefix("aq.").unwrap_or(name);
    let signature = crate::starlark::aq_helper_signature(helper_name)?;
    let description = crate::starlark::aq_helper_description(helper_name)?;
    let mut fields = ObjectMap::default();
    fields.insert("name".into(), Value::String(format!("aq.{helper_name}")));
    fields.insert("kind".into(), Value::String("helper".to_string()));
    fields.insert("signature".into(), Value::String(signature.to_string()));
    fields.insert("description".into(), Value::String(description.to_string()));
    if let Some(requirement) = starlark_repl_helper_requirement(helper_name) {
        fields.insert("requires".into(), Value::String(requirement.to_string()));
    }
    Some(StarlarkReplValue::Aq(Value::object(fields)))
}

#[cfg(feature = "starlark")]
fn starlark_repl_special_name_doc_value(name: &str) -> Option<StarlarkReplValue> {
    let description = starlark_repl_special_name_description(name)?;
    let kind = match name {
        "aq" => "namespace",
        "None" | "True" | "False" => "literal",
        _ => "binding",
    };
    let mut fields = ObjectMap::default();
    fields.insert("name".into(), Value::String(name.to_string()));
    fields.insert("kind".into(), Value::String(kind.to_string()));
    fields.insert("description".into(), Value::String(description));
    Some(StarlarkReplValue::Aq(Value::object(fields)))
}

#[cfg(feature = "starlark")]
fn starlark_repl_session_name_doc_value(
    session: &StarlarkReplSession,
    name: &str,
) -> Option<StarlarkReplValue> {
    let type_name = session.name_type(name)?;
    let mut fields = ObjectMap::default();
    fields.insert("name".into(), Value::String(name.to_string()));
    fields.insert("kind".into(), Value::String("session".to_string()));
    fields.insert("type".into(), Value::String(type_name));
    fields.insert(
        "description".into(),
        Value::String("session binding or function".to_string()),
    );
    Some(StarlarkReplValue::Aq(Value::object(fields)))
}

#[cfg(feature = "starlark")]
fn starlark_repl_doc_value(session: &StarlarkReplSession, name: &str) -> Option<StarlarkReplValue> {
    starlark_repl_command_doc_value(name)
        .or_else(|| starlark_repl_top_level_builtin_doc_value(name))
        .or_else(|| starlark_repl_special_name_doc_value(name))
        .or_else(|| starlark_repl_session_name_doc_value(session, name))
        .or_else(|| starlark_repl_helper_doc_value(name))
}

#[cfg(feature = "starlark")]
fn starlark_repl_data_summary(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(_) => "bool".to_string(),
        Value::Integer(_) | Value::Decimal(_) | Value::Float(_) => "number".to_string(),
        Value::String(_) => "string".to_string(),
        Value::Array(values) => format!("array[{}]", values.len()),
        Value::Object(fields) => format!("object[{}]", fields.len()),
        Value::Bytes(bytes) => format!("bytes[{}]", bytes.len()),
        Value::DateTime(_) => "datetime".to_string(),
        Value::Date(_) => "date".to_string(),
        Value::Tagged(tagged) => format!("tagged:{}", tagged.tag),
    }
}

#[cfg(feature = "starlark")]
fn starlark_repl_banner_line(
    session: &StarlarkReplSession,
    initial_data: &Value,
    output_format: Format,
) -> String {
    let caps = session.capabilities();
    let input_format = session.current_format_name().unwrap_or("none");
    format!(
        "aq Starlark REPL (data={}, input={}, output={}, fs={}, env={}, time={})\nType :help for commands, :aq for helpers, :doc NAME for docs (Ctrl-C cancel, Ctrl-D exit).",
        starlark_repl_data_summary(initial_data),
        input_format,
        output_format,
        if caps.filesystem { "on" } else { "off" },
        if caps.environment { "on" } else { "off" },
        if caps.time { "on" } else { "off" },
    )
}

#[cfg(feature = "starlark")]
fn starlark_repl_constants_value() -> StarlarkReplValue {
    let values = STARLARK_REPL_CONSTANTS
        .iter()
        .map(|(name, kind, description)| {
            let mut fields = ObjectMap::default();
            fields.insert("name".into(), Value::String((*name).to_string()));
            fields.insert("kind".into(), Value::String((*kind).to_string()));
            fields.insert(
                "description".into(),
                Value::String((*description).to_string()),
            );
            Value::object(fields)
        })
        .collect::<Vec<_>>();
    StarlarkReplValue::Aq(Value::array(values))
}

#[cfg(feature = "starlark")]
#[derive(Debug, Clone, PartialEq, Eq)]
struct AqStarlarkReplCompletion {
    value: String,
    display: String,
    description: Option<String>,
    append_whitespace: bool,
}

#[cfg(feature = "starlark")]
impl AqStarlarkReplCompletion {
    fn new(
        value: impl Into<String>,
        display: impl Into<String>,
        description: impl Into<Option<String>>,
        append_whitespace: bool,
    ) -> Self {
        Self {
            value: value.into(),
            display: display.into(),
            description: description.into(),
            append_whitespace,
        }
    }

    fn to_suggestion(&self, start: usize, end: usize) -> Suggestion {
        Suggestion {
            value: self.value.clone(),
            display_override: Some(self.display.clone()),
            description: self.description.clone(),
            style: None,
            extra: None,
            span: Span::new(start, end),
            append_whitespace: self.append_whitespace,
            match_indices: None,
        }
    }
}

#[cfg(feature = "starlark")]
#[derive(Debug, Default)]
struct AqStarlarkReplCompletionState {
    base_dir: PathBuf,
    allow_filesystem: bool,
    session_names: Vec<String>,
    aq_names: Vec<String>,
}

#[cfg(feature = "starlark")]
impl AqStarlarkReplCompletionState {
    fn refresh_from_session(&mut self, session: &StarlarkReplSession) {
        self.base_dir = session.base_dir().to_path_buf();
        self.allow_filesystem = session.capabilities().filesystem;
        self.session_names = session.names();
        self.aq_names = session.aq_names().to_vec();
    }
}

#[cfg(feature = "starlark")]
#[derive(Debug, Clone)]
struct AqStarlarkReplCompleter {
    state: Arc<Mutex<AqStarlarkReplCompletionState>>,
}

#[cfg(feature = "starlark")]
impl AqStarlarkReplCompleter {
    fn new(state: Arc<Mutex<AqStarlarkReplCompletionState>>) -> Self {
        Self { state }
    }

    fn complete_candidates(
        &self,
        line: &str,
        pos: usize,
    ) -> (usize, Vec<AqStarlarkReplCompletion>) {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.complete_candidates(line, pos)
    }
}

#[cfg(feature = "starlark")]
impl AqStarlarkReplCompletionState {
    fn complete_candidates(
        &self,
        line: &str,
        pos: usize,
    ) -> (usize, Vec<AqStarlarkReplCompletion>) {
        let prefix = &line[..pos];
        if prefix.trim_start().starts_with(':') {
            return self.complete_command_line(prefix);
        }
        self.complete_starlark_line(prefix)
    }

    fn complete_command_line(&self, prefix: &str) -> (usize, Vec<AqStarlarkReplCompletion>) {
        let trimmed = prefix.trim_start();
        if let Some(ws_pos) = trimmed.find(char::is_whitespace) {
            let cmd = &trimmed[..ws_pos];
            let after_cmd = &trimmed[ws_pos..];
            let args = after_cmd.trim_start();
            let arg_offset = prefix.len().saturating_sub(args.len());
            return match cmd {
                ":load" => {
                    if !self.allow_filesystem {
                        return (arg_offset, Vec::new());
                    }
                    (arg_offset, complete_path_candidates(&self.base_dir, args))
                }
                ":format" => (
                    arg_offset,
                    complete_described_word_candidates(args, STARLARK_REPL_FORMATS, true),
                ),
                ":doc" => {
                    if let Some(cmd_prefix) = args.strip_prefix(':') {
                        let completions = STARLARK_REPL_COMMANDS
                            .iter()
                            .filter(|(command, _, _)| {
                                command.trim_start_matches(':').starts_with(cmd_prefix)
                            })
                            .map(|(command, _, _)| {
                                AqStarlarkReplCompletion::new(
                                    *command,
                                    *command,
                                    starlark_repl_command_detail(command),
                                    false,
                                )
                            })
                            .collect::<Vec<_>>();
                        return (arg_offset, completions);
                    }
                    let (start, completions) = self.complete_starlark_line(args);
                    (arg_offset + start, completions)
                }
                ":type" | ":data" => {
                    let (start, completions) = self.complete_starlark_line(args);
                    (arg_offset + start, completions)
                }
                ":aq" => {
                    let member_prefix = args.strip_prefix("aq.").unwrap_or(args);
                    let completions = self
                        .aq_names
                        .iter()
                        .filter(|name| name.starts_with(member_prefix))
                        .map(|name| {
                            AqStarlarkReplCompletion::new(
                                name.clone(),
                                format!("aq.{name}"),
                                aq_helper_completion_detail(name),
                                false,
                            )
                        })
                        .collect::<Vec<_>>();
                    (arg_offset, completions)
                }
                _ => (arg_offset, Vec::new()),
            };
        }

        let start = find_completion_start(prefix);
        let token = &prefix[start..];
        let completions = STARLARK_REPL_COMMANDS
            .iter()
            .filter(|(command, _, _)| command.trim_start_matches(':').starts_with(token))
            .map(|(command, _, _)| {
                AqStarlarkReplCompletion::new(
                    command.trim_start_matches(':'),
                    *command,
                    starlark_repl_command_detail(command),
                    true,
                )
            })
            .collect::<Vec<_>>();
        (start, completions)
    }

    fn complete_starlark_line(&self, prefix: &str) -> (usize, Vec<AqStarlarkReplCompletion>) {
        let start = find_completion_start(prefix);
        let token = &prefix[start..];
        if let Some(member_prefix) = token.strip_prefix("aq.") {
            let completions = self
                .aq_names
                .iter()
                .filter(|name| name.starts_with(member_prefix))
                .map(|name| {
                    AqStarlarkReplCompletion::new(
                        format!("aq.{name}"),
                        format!("aq.{name}"),
                        aq_helper_completion_detail(name),
                        false,
                    )
                })
                .collect::<Vec<_>>();
            return (start, completions);
        }

        let mut completions = self
            .session_names
            .iter()
            .map(|name| {
                AqStarlarkReplCompletion::new(
                    name.clone(),
                    name.clone(),
                    starlark_repl_special_name_description(name)
                        .or_else(|| Some("session binding or function".to_string())),
                    false,
                )
            })
            .chain(STARLARK_REPL_KEYWORDS.iter().map(|keyword| {
                AqStarlarkReplCompletion::new(
                    *keyword,
                    *keyword,
                    starlark_repl_special_name_description(keyword)
                        .or_else(|| Some("Starlark keyword".to_string())),
                    false,
                )
            }))
            .chain(STARLARK_TOP_LEVEL_BUILTINS.iter().map(|(name, _, _)| {
                AqStarlarkReplCompletion::new(
                    *name,
                    *name,
                    starlark_top_level_builtin_completion_detail(name),
                    false,
                )
            }))
            .chain(std::iter::once(AqStarlarkReplCompletion::new(
                "aq",
                "aq",
                starlark_repl_special_name_description("aq"),
                false,
            )))
            .collect::<Vec<_>>();
        completions.sort_by(|left, right| left.value.cmp(&right.value));
        completions.dedup_by(|left, right| left.value == right.value);
        (
            start,
            completions
                .into_iter()
                .filter(|candidate| candidate.value.starts_with(token))
                .collect(),
        )
    }
}

#[cfg(feature = "starlark")]
impl Completer for AqStarlarkReplCompleter {
    fn complete(&mut self, line: &str, pos: usize) -> Vec<Suggestion> {
        let (start, completions) = self.complete_candidates(line, pos);
        completions
            .iter()
            .map(|completion| completion.to_suggestion(start, pos))
            .collect()
    }
}

#[cfg(feature = "starlark")]
struct AqStarlarkReplPrompt;

#[cfg(feature = "starlark")]
impl Prompt for AqStarlarkReplPrompt {
    fn render_prompt_left(&self) -> Cow<'_, str> {
        Cow::Borrowed("")
    }

    fn render_prompt_right(&self) -> Cow<'_, str> {
        Cow::Borrowed("")
    }

    fn render_prompt_indicator(&self, _prompt_mode: PromptEditMode) -> Cow<'_, str> {
        Cow::Borrowed(STARLARK_REPL_PROMPT)
    }

    fn render_prompt_multiline_indicator(&self) -> Cow<'_, str> {
        Cow::Borrowed(STARLARK_REPL_CONTINUATION_PROMPT)
    }

    fn render_prompt_history_search_indicator(
        &self,
        history_search: PromptHistorySearch,
    ) -> Cow<'_, str> {
        let prefix = match history_search.status {
            PromptHistorySearchStatus::Passing => "",
            PromptHistorySearchStatus::Failing => "failing ",
        };
        Cow::Owned(format!(
            "({prefix}reverse-search: {}) ",
            history_search.term
        ))
    }
}

#[cfg(feature = "starlark")]
struct AqStarlarkReplValidator;

#[cfg(feature = "starlark")]
impl Validator for AqStarlarkReplValidator {
    fn validate(&self, line: &str) -> ReedlineValidationResult {
        if line.trim_start().starts_with(':') {
            return ReedlineValidationResult::Complete;
        }
        if repl_needs_more_input_interactive(line) {
            ReedlineValidationResult::Incomplete
        } else {
            ReedlineValidationResult::Complete
        }
    }
}

#[cfg(feature = "starlark")]
fn starlark_repl_edit_mode() -> Box<dyn reedline::EditMode> {
    let mut keybindings = default_emacs_keybindings();
    keybindings.add_binding(
        KeyModifiers::NONE,
        KeyCode::Tab,
        ReedlineEvent::UntilFound(vec![
            ReedlineEvent::Menu(STARLARK_REPL_COMPLETION_MENU.to_string()),
            ReedlineEvent::MenuNext,
        ]),
    );
    keybindings.add_binding(
        KeyModifiers::SHIFT,
        KeyCode::BackTab,
        ReedlineEvent::MenuPrevious,
    );
    Box::new(Emacs::new(keybindings))
}

#[cfg(feature = "starlark")]
fn starlark_repl_menu() -> ReedlineMenu {
    ReedlineMenu::EngineCompleter(Box::new(
        IdeMenu::default()
            .with_name(STARLARK_REPL_COMPLETION_MENU)
            .with_default_border()
            .with_max_completion_height(10)
            .with_min_completion_width(18)
            .with_max_completion_width(40)
            .with_description_mode(DescriptionMode::PreferRight)
            .with_min_description_width(24)
            .with_max_description_width(48)
            .with_description_offset(1)
            .with_correct_cursor_pos(true),
    ))
}

#[cfg(feature = "starlark")]
fn starlark_repl_history() -> Option<Box<dyn reedline::History>> {
    let path = repl_history_path()?;
    if path.as_os_str().is_empty() {
        return None;
    }
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Err(error) = std::fs::create_dir_all(parent) {
                eprintln!(
                    "warning: repl history disabled ({}): {error}",
                    path.display()
                );
                return None;
            }
        }
    }
    let history = match FileBackedHistory::with_file(STARLARK_REPL_HISTORY_SIZE, path.clone()) {
        Ok(history) => history,
        Err(error) => {
            eprintln!(
                "warning: repl history disabled ({}): {error}",
                path.display()
            );
            return None;
        }
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    Some(Box::new(history))
}

fn validate_stream_output_format(cli: &Cli) -> Result<(), AqError> {
    let Some(format) = cli.output_format else {
        return Ok(());
    };

    match format {
        Format::Json | Format::Jsonl | Format::Csv | Format::Tsv => Ok(()),
        Format::Toml | Format::Yaml => Err(AqError::message(format!(
            "--line-stream does not support {format} output because it does not provide unambiguous per-result framing; rerun without --line-stream or choose json, jsonl, csv, or tsv"
        ))),
        Format::Table => Err(AqError::message(
            "--line-stream does not support table output because it needs the full result set to size columns; rerun without --line-stream or choose json, jsonl, csv, or tsv",
        )),
    }
}

#[cfg(feature = "starlark")]
fn exit_status_for_results(cli: &Cli, results: &[Value]) -> i32 {
    if !cli.exit_status {
        return 0;
    }
    match results.last() {
        None => 4,
        Some(Value::Null) | Some(Value::Bool(false)) => 1,
        Some(_) => 0,
    }
}

#[cfg(feature = "starlark")]
fn run_starlark(
    cli: &Cli,
    input_files: &[PathBuf],
    detect_conflicts: DetectConflictPolicy,
) -> Result<i32, AqError> {
    if cli.in_place {
        return run_starlark_in_place(cli, input_files, detect_conflicts);
    }
    if cli.line_stream {
        return Err(AqError::message(
            "--line-stream is not supported with --starlark",
        ));
    }
    if cli.explain {
        return Err(AqError::message(
            "--explain is not supported with --starlark",
        ));
    }

    let capabilities = StarlarkCapabilities::from_flags(
        cli.starlark_filesystem,
        cli.starlark_environment,
        cli.starlark_time,
        cli.starlark_unsafe,
    );
    let base_dir = starlark_base_dir(cli)?;

    let documents = load_documents(cli, input_files, detect_conflicts)?;
    let input_formats: Vec<Format> = documents.iter().map(|document| document.format).collect();

    let results = if cli.slurp {
        let context = StarlarkContext::new(
            capabilities,
            detect_conflicts,
            starlark_format_name(&input_formats),
            base_dir.clone(),
        );
        let array = Value::array(
            documents
                .into_iter()
                .map(|document| document.value)
                .collect(),
        );
        vec![evaluate_starlark_program(cli, &array, &context)?]
    } else {
        let mut out = Vec::new();
        for document in documents {
            let context = StarlarkContext::new(
                capabilities,
                detect_conflicts,
                Some(document.format.to_string()),
                base_dir.clone(),
            );
            out.push(evaluate_starlark_program(cli, &document.value, &context)?);
        }
        out
    };

    let output_format = cli
        .output_format
        .unwrap_or_else(|| default_output_format(&input_formats));
    let json_seq = cli.seq && matches!(output_format, Format::Json | Format::Jsonl);
    if json_seq {
        let mut out = Vec::new();
        for value in &results {
            out.push(0x1e);
            let rendered = render(
                std::slice::from_ref(value),
                output_format,
                cli.render_options(),
            )?;
            let rendered = maybe_colorize_stdout(cli, output_format, rendered);
            out.extend_from_slice(rendered.as_bytes());
        }
        write_stdout(&out)?;
    } else {
        let rendered = render(&results, output_format, cli.render_options())?;
        let rendered = maybe_colorize_stdout(cli, output_format, rendered);
        write_stdout(rendered.as_bytes())?;
    }
    Ok(exit_status_for_results(cli, &results))
}

#[cfg(feature = "starlark")]
fn run_starlark_repl(
    cli: &Cli,
    input_files: &[PathBuf],
    detect_conflicts: DetectConflictPolicy,
) -> Result<i32, AqError> {
    if cli.in_place {
        return Err(AqError::message(
            "--in-place is not supported with --starlark-repl",
        ));
    }
    if cli.line_stream {
        return Err(AqError::message(
            "--line-stream is not supported with --starlark-repl",
        ));
    }
    if cli.explain {
        return Err(AqError::message(
            "--explain is not supported with --starlark-repl",
        ));
    }
    if cli.exit_status {
        return Err(AqError::message(
            "-e/--exit-status is not supported with --starlark-repl",
        ));
    }

    let capabilities = StarlarkCapabilities::from_flags(
        cli.starlark_filesystem,
        cli.starlark_environment,
        cli.starlark_time,
        cli.starlark_unsafe,
    );
    let base_dir = starlark_base_dir(cli)?;
    let repl_input = load_starlark_repl_input(cli, input_files, detect_conflicts)?;
    let context = StarlarkContext::new(
        capabilities,
        detect_conflicts,
        starlark_format_name(&repl_input.input_formats),
        base_dir,
    );
    let output_format = cli.output_format.unwrap_or_else(|| {
        if repl_input.input_formats.is_empty() {
            Format::Json
        } else {
            default_output_format(&repl_input.input_formats)
        }
    });
    let mut session = StarlarkReplSession::new(&repl_input.initial_data, context)?;

    if !repl_input.stdin_consumed
        && std::io::stdin().is_terminal()
        && std::io::stderr().is_terminal()
    {
        return run_starlark_repl_editor_loop(
            cli,
            &mut session,
            &repl_input.initial_data,
            output_format,
        );
    }

    if repl_input.stdin_consumed {
        let mut reader = BufReader::new(open_repl_input_tty()?);
        let mut prompt_writer = open_repl_output_tty()?;
        let _ = prompt_writer.write_all(
            b"note: stdin was piped into `data`; using basic line mode on tty (pass a file path for full line editing and Tab completion).\n",
        );
        return run_starlark_repl_loop(
            cli,
            &mut session,
            &repl_input.initial_data,
            output_format,
            &mut reader,
            &mut prompt_writer,
            true,
        );
    }

    let stdin = std::io::stdin();
    let stderr = std::io::stderr();
    let mut reader = BufReader::new(stdin.lock());
    let mut prompt_writer = stderr.lock();
    run_starlark_repl_loop(
        cli,
        &mut session,
        &repl_input.initial_data,
        output_format,
        &mut reader,
        &mut prompt_writer,
        std::io::stdin().is_terminal(),
    )
}

#[cfg(feature = "starlark")]
struct StarlarkReplInput {
    initial_data: Value,
    input_formats: Vec<Format>,
    stdin_consumed: bool,
}

#[cfg(feature = "starlark")]
fn load_starlark_repl_input(
    cli: &Cli,
    input_files: &[PathBuf],
    detect_conflicts: DetectConflictPolicy,
) -> Result<StarlarkReplInput, AqError> {
    if cli.null_input {
        return Ok(StarlarkReplInput {
            initial_data: Value::Null,
            input_formats: vec![cli.input_format.unwrap_or(Format::Json)],
            stdin_consumed: false,
        });
    }

    let stdin_is_terminal = std::io::stdin().is_terminal();
    if input_files.is_empty() && stdin_is_terminal {
        return Ok(StarlarkReplInput {
            initial_data: if cli.slurp {
                Value::array(Vec::new())
            } else {
                Value::Null
            },
            input_formats: Vec::new(),
            stdin_consumed: false,
        });
    }

    let documents = load_documents(cli, input_files, detect_conflicts)?;
    let stdin_consumed =
        input_files.is_empty() || input_files.iter().any(|file| is_stdin_sentinel(file));

    let input_formats = documents.iter().map(|document| document.format).collect();
    let initial_data = collapse_repl_documents(documents, cli.slurp);
    Ok(StarlarkReplInput {
        initial_data,
        input_formats,
        stdin_consumed,
    })
}

#[cfg(feature = "starlark")]
fn collapse_repl_documents(documents: Vec<InputDocument>, slurp: bool) -> Value {
    if slurp {
        return Value::array(
            documents
                .into_iter()
                .map(|document| document.value)
                .collect(),
        );
    }

    let mut values = documents.into_iter().map(|document| document.value);
    match (values.next(), values.next()) {
        (None, _) => Value::Null,
        (Some(first), None) => first,
        (Some(first), Some(second)) => {
            let mut out = vec![first, second];
            out.extend(values);
            Value::array(out)
        }
    }
}

#[cfg(feature = "starlark")]
fn run_starlark_repl_editor_loop(
    cli: &Cli,
    session: &mut StarlarkReplSession,
    initial_data: &Value,
    output_format: Format,
) -> Result<i32, AqError> {
    let completion_state = Arc::new(Mutex::new(AqStarlarkReplCompletionState::default()));
    completion_state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .refresh_from_session(session);

    let mut editor = Reedline::create()
        .with_validator(Box::new(AqStarlarkReplValidator))
        .with_completer(Box::new(AqStarlarkReplCompleter::new(Arc::clone(
            &completion_state,
        ))))
        .with_menu(starlark_repl_menu())
        .with_edit_mode(starlark_repl_edit_mode());
    if let Some(history) = starlark_repl_history() {
        editor = editor.with_history(history);
    }

    let prompt = AqStarlarkReplPrompt;
    let mut output_format = output_format;
    let mut stderr = std::io::stderr();
    writeln!(
        stderr,
        "{}",
        starlark_repl_banner_line(session, initial_data, output_format)
    )
    .map_err(|error| AqError::io(None, error))?;
    loop {
        completion_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .refresh_from_session(session);
        match editor
            .read_line(&prompt)
            .map_err(|error| AqError::message(format!("repl input failed: {error}")))?
        {
            Signal::Success(line) => {
                let line = line.trim_end();
                if line.trim().is_empty() {
                    continue;
                }
                if line.trim_start().starts_with(':') {
                    match handle_starlark_repl_command(
                        cli,
                        line.trim_start(),
                        session,
                        initial_data,
                        &mut output_format,
                        &mut stderr,
                    ) {
                        Ok(true) => break,
                        Ok(false) => {}
                        Err(error) => {
                            eprintln!("{error}");
                        }
                    }
                    continue;
                }
                match session.evaluate(line) {
                    Ok(Some(value)) => write_starlark_repl_result(cli, output_format, value)?,
                    Ok(None) => {}
                    Err(error) => {
                        eprintln!("{error}");
                    }
                }
            }
            Signal::CtrlC => {
                eprintln!("^C");
                continue;
            }
            Signal::CtrlD => break,
        }
    }
    Ok(0)
}

#[cfg(feature = "starlark")]
fn run_starlark_repl_loop<R: BufRead, W: Write>(
    cli: &Cli,
    session: &mut StarlarkReplSession,
    initial_data: &Value,
    output_format: Format,
    reader: &mut R,
    prompt_writer: &mut W,
    show_prompts: bool,
) -> Result<i32, AqError> {
    let mut buffer = String::new();
    let mut output_format = output_format;

    if show_prompts {
        let banner = starlark_repl_banner_line(session, initial_data, output_format);
        prompt_writer
            .write_all(banner.as_bytes())
            .map_err(|error| AqError::io(None, error))?;
        prompt_writer
            .write_all(b"\n")
            .map_err(|error| AqError::io(None, error))?;
    }

    loop {
        if show_prompts {
            let prompt = if buffer.is_empty() {
                STARLARK_REPL_PROMPT
            } else {
                STARLARK_REPL_CONTINUATION_PROMPT
            };
            prompt_writer
                .write_all(prompt.as_bytes())
                .map_err(|error| AqError::io(None, error))?;
            prompt_writer
                .flush()
                .map_err(|error| AqError::io(None, error))?;
        }

        let mut line = String::new();
        let bytes = reader
            .read_line(&mut line)
            .map_err(|error| AqError::io(None, error))?;
        if bytes == 0 {
            if buffer.trim().is_empty() {
                return Ok(0);
            }
            if repl_needs_more_input(&buffer) {
                prompt_writer
                    .write_all(b"incomplete input\n")
                    .map_err(|error| AqError::io(None, error))?;
                return Ok(0);
            }
        }

        let line = line.trim_end_matches(['\n', '\r']);
        if buffer.is_empty() && line.trim_start().starts_with(':') {
            match handle_starlark_repl_command(
                cli,
                line.trim_start(),
                session,
                initial_data,
                &mut output_format,
                prompt_writer,
            ) {
                Ok(true) => return Ok(0),
                Ok(false) => {}
                Err(error) => {
                    let message = format!("{error}\n");
                    prompt_writer
                        .write_all(message.as_bytes())
                        .map_err(|write_error| AqError::io(None, write_error))?;
                }
            }
            if bytes == 0 {
                return Ok(0);
            }
            continue;
        }

        if !line.is_empty() {
            buffer.push_str(line);
        }
        buffer.push('\n');

        if bytes != 0 && repl_needs_more_input(&buffer) {
            continue;
        }

        match session.evaluate(&buffer) {
            Ok(Some(value)) => write_starlark_repl_result(cli, output_format, value)?,
            Ok(None) => {}
            Err(error) => {
                let message = format!("{error}\n");
                prompt_writer
                    .write_all(message.as_bytes())
                    .map_err(|write_error| AqError::io(None, write_error))?;
            }
        }
        buffer.clear();

        if bytes == 0 {
            return Ok(0);
        }
    }
}

#[cfg(feature = "starlark")]
fn handle_starlark_repl_command<W: Write>(
    cli: &Cli,
    line: &str,
    session: &mut StarlarkReplSession,
    initial_data: &Value,
    output_format: &mut Format,
    prompt_writer: &mut W,
) -> Result<bool, AqError> {
    let (command, args) = split_repl_command(line);
    match command {
        ":quit" | ":exit" => Ok(true),
        ":help" => {
            let mut text = String::new();
            for (_, signature, description) in STARLARK_REPL_COMMANDS {
                use std::fmt::Write as _;
                let _ = writeln!(text, "{signature:<18}{description}");
            }
            prompt_writer
                .write_all(text.as_bytes())
                .map_err(|error| AqError::io(None, error))?;
            Ok(false)
        }
        ":data" => {
            if let Some(source) = args {
                let value = session.set_data_from_source(source)?;
                write_starlark_repl_result(cli, *output_format, value)?;
            } else {
                let value = session.current_data()?;
                write_starlark_repl_result(cli, *output_format, value)?;
            }
            Ok(false)
        }
        ":constants" => {
            write_starlark_repl_result(cli, *output_format, starlark_repl_constants_value())?;
            Ok(false)
        }
        ":capabilities" => {
            write_starlark_repl_result(
                cli,
                *output_format,
                starlark_repl_capabilities_value(session),
            )?;
            Ok(false)
        }
        ":type" => {
            let Some(source) = args else {
                prompt_writer
                    .write_all(b":type requires an expression\n")
                    .map_err(|error| AqError::io(None, error))?;
                return Ok(false);
            };
            let value = StarlarkReplValue::Aq(Value::String(session.evaluate_type(source)?));
            write_starlark_repl_result(cli, *output_format, value)?;
            Ok(false)
        }
        ":doc" => {
            let Some(name) = args else {
                prompt_writer
                    .write_all(b":doc requires a name\n")
                    .map_err(|error| AqError::io(None, error))?;
                return Ok(false);
            };
            let Some(value) = starlark_repl_doc_value(session, name) else {
                let message = format!("no documentation found for {name}\n");
                prompt_writer
                    .write_all(message.as_bytes())
                    .map_err(|error| AqError::io(None, error))?;
                return Ok(false);
            };
            write_starlark_repl_result(cli, *output_format, value)?;
            Ok(false)
        }
        ":globals" => {
            let names = session
                .names()
                .into_iter()
                .map(Value::String)
                .collect::<Vec<_>>();
            write_starlark_repl_result(
                cli,
                *output_format,
                StarlarkReplValue::Aq(Value::array(names)),
            )?;
            Ok(false)
        }
        ":aq" => {
            let prefix = args.map(|raw| raw.strip_prefix("aq.").unwrap_or(raw));
            let names = session
                .aq_names()
                .iter()
                .filter(|name| prefix.is_none_or(|p| name.starts_with(p)))
                .map(|name| Value::String(format!("aq.{name}")))
                .collect::<Vec<_>>();
            write_starlark_repl_result(
                cli,
                *output_format,
                StarlarkReplValue::Aq(Value::array(names)),
            )?;
            Ok(false)
        }
        ":load" => {
            let Some(path) = args else {
                prompt_writer
                    .write_all(b":load requires a path\n")
                    .map_err(|error| AqError::io(None, error))?;
                return Ok(false);
            };
            if let Some(value) = session.evaluate_file_in_session(Path::new(path))? {
                write_starlark_repl_result(cli, *output_format, value)?;
            }
            Ok(false)
        }
        ":format" => {
            if let Some(format) = args {
                *output_format = parse_repl_output_format(format)?;
            }
            let message = format!("output format: {}\n", output_format);
            prompt_writer
                .write_all(message.as_bytes())
                .map_err(|error| AqError::io(None, error))?;
            Ok(false)
        }
        ":pwd" => {
            write_starlark_repl_result(
                cli,
                *output_format,
                StarlarkReplValue::Aq(Value::String(
                    session.base_dir().to_string_lossy().into_owned(),
                )),
            )?;
            Ok(false)
        }
        ":reset" => {
            session.reset(initial_data)?;
            Ok(false)
        }
        _ => {
            let message = format!("unknown repl command: {line}\n");
            prompt_writer
                .write_all(message.as_bytes())
                .map_err(|error| AqError::io(None, error))?;
            Ok(false)
        }
    }
}

#[cfg(feature = "starlark")]
fn split_repl_command(line: &str) -> (&str, Option<&str>) {
    let trimmed = line.trim();
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let command = parts.next().unwrap_or(trimmed);
    let args = parts
        .next()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    (command, args)
}

#[cfg(feature = "starlark")]
fn find_completion_start(prefix: &str) -> usize {
    let mut start = prefix.len();
    for (index, ch) in prefix.char_indices().rev() {
        if ch.is_whitespace() || "([{,:=+-*/%<>!&|^;".contains(ch) {
            break;
        }
        start = index;
    }
    start
}

#[cfg(feature = "starlark")]
fn complete_described_word_candidates(
    prefix: &str,
    candidates: &[(&str, &str)],
    append_whitespace: bool,
) -> Vec<AqStarlarkReplCompletion> {
    let mut completions = candidates
        .iter()
        .filter(|(candidate, _)| candidate.starts_with(prefix))
        .map(|(candidate, description)| {
            AqStarlarkReplCompletion::new(
                *candidate,
                *candidate,
                Some((*description).to_string()),
                append_whitespace,
            )
        })
        .collect::<Vec<_>>();
    completions.sort_by(|left, right| left.value.cmp(&right.value));
    completions.dedup_by(|left, right| left.value == right.value);
    completions
}

#[cfg(feature = "starlark")]
fn complete_path_candidates(base_dir: &Path, raw_prefix: &str) -> Vec<AqStarlarkReplCompletion> {
    let (dir_prefix, file_prefix) = split_path_prefix(raw_prefix);
    let search_dir = if dir_prefix.as_os_str().is_empty() {
        base_dir.to_path_buf()
    } else if dir_prefix.is_absolute() {
        dir_prefix.clone()
    } else {
        base_dir.join(&dir_prefix)
    };
    let Ok(entries) = std::fs::read_dir(&search_dir) else {
        return Vec::new();
    };

    let mut completions = entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let file_name = entry.file_name();
            let file_name = file_name.to_string_lossy();
            if !file_name.starts_with(file_prefix) {
                return None;
            }
            let mut replacement = if dir_prefix.as_os_str().is_empty() {
                file_name.into_owned()
            } else {
                dir_prefix
                    .join(file_name.as_ref())
                    .to_string_lossy()
                    .into_owned()
            };
            if entry.file_type().ok()?.is_dir() {
                replacement.push(std::path::MAIN_SEPARATOR);
            }
            let description = if replacement.ends_with(std::path::MAIN_SEPARATOR) {
                Some("directory".to_string())
            } else {
                Some("path".to_string())
            };
            Some(AqStarlarkReplCompletion::new(
                replacement.clone(),
                replacement,
                description,
                false,
            ))
        })
        .collect::<Vec<_>>();
    completions.sort_by(|left, right| left.value.cmp(&right.value));
    completions
}

#[cfg(feature = "starlark")]
fn split_path_prefix(prefix: &str) -> (PathBuf, &str) {
    if let Some(sep_idx) = prefix.rfind(['/', '\\']) {
        let dir_part = &prefix[..=sep_idx];
        let file_part = &prefix[sep_idx + 1..];
        (PathBuf::from(dir_part), file_part)
    } else {
        (PathBuf::new(), prefix)
    }
}

#[cfg(feature = "starlark")]
fn repl_history_path() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("AQ_STARLARK_REPL_HISTORY") {
        if path.is_empty() {
            return None;
        }
        return Some(PathBuf::from(path));
    }
    if let Some(path) = std::env::var_os("XDG_STATE_HOME") {
        return Some(PathBuf::from(path).join("aq/starlark-history.txt"));
    }
    if let Some(home) = std::env::var_os("HOME") {
        return Some(PathBuf::from(home).join(".local/state/aq/starlark-history.txt"));
    }
    std::env::var_os("USERPROFILE")
        .map(PathBuf::from)
        .map(|path| path.join(".aq/starlark-history.txt"))
}

#[cfg(feature = "starlark")]
fn parse_repl_output_format(raw: &str) -> Result<Format, AqError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "json" => Ok(Format::Json),
        "jsonl" => Ok(Format::Jsonl),
        "toml" => Ok(Format::Toml),
        "yaml" => Ok(Format::Yaml),
        "csv" => Ok(Format::Csv),
        "tsv" => Ok(Format::Tsv),
        "table" => Ok(Format::Table),
        other => Err(AqError::message(format!(
            "unknown repl output format `{other}`"
        ))),
    }
}

#[cfg(feature = "starlark")]
fn write_starlark_repl_result(
    cli: &Cli,
    output_format: Format,
    value: StarlarkReplValue,
) -> Result<(), AqError> {
    let rendered = match value {
        StarlarkReplValue::Aq(value) => {
            let rendered = render(&[value], output_format, cli.render_options())?;
            maybe_colorize_stdout(cli, output_format, rendered)
        }
        StarlarkReplValue::Starlark(text) => append_output_terminator(text, cli.raw_output_mode()),
    };
    write_stdout(rendered.as_bytes())
}

#[cfg(feature = "starlark")]
fn open_repl_input_tty() -> Result<std::fs::File, AqError> {
    #[cfg(unix)]
    {
        std::fs::File::open("/dev/tty").map_err(|error| {
            AqError::message(format!(
                "failed to open /dev/tty for repl commands: {error}"
            ))
        })
    }
    #[cfg(windows)]
    {
        return std::fs::File::open("CONIN$").map_err(|error| {
            AqError::message(format!("failed to open CONIN$ for repl commands: {error}"))
        });
    }
    #[cfg(not(any(unix, windows)))]
    {
        Err(AqError::message(
            "starlark repl needs terminal input on this platform, but no tty helper is implemented",
        ))
    }
}

#[cfg(feature = "starlark")]
fn open_repl_output_tty() -> Result<std::fs::File, AqError> {
    #[cfg(unix)]
    {
        std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/tty")
            .map_err(|error| {
                AqError::message(format!("failed to open /dev/tty for repl output: {error}"))
            })
    }
    #[cfg(windows)]
    {
        return std::fs::OpenOptions::new()
            .write(true)
            .open("CONOUT$")
            .map_err(|error| {
                AqError::message(format!("failed to open CONOUT$ for repl output: {error}"))
            });
    }
    #[cfg(not(any(unix, windows)))]
    {
        Err(AqError::message(
            "starlark repl needs terminal output on this platform, but no tty helper is implemented",
        ))
    }
}

#[cfg(feature = "starlark")]
fn repl_has_unclosed_delimiters_or_string(source: &str) -> bool {
    let mut stack = Vec::new();
    let bytes = source.as_bytes();
    let mut i = 0;
    let mut in_string: Option<(u8, bool)> = None; // (quote_byte, is_triple)
    while i < bytes.len() {
        let b = bytes[i];
        if let Some((quote, is_triple)) = in_string {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if is_triple {
                if b == quote
                    && bytes.get(i + 1) == Some(&quote)
                    && bytes.get(i + 2) == Some(&quote)
                {
                    let mut run = 3;
                    while bytes.get(i + run) == Some(&quote) && run < 5 {
                        run += 1;
                    }
                    in_string = None;
                    i += run;
                    continue;
                }
            } else if b == quote {
                in_string = None;
                i += 1;
                continue;
            }
            i += 1;
            continue;
        }

        match b {
            b'\'' | b'"' => {
                if bytes.get(i + 1) == Some(&b) && bytes.get(i + 2) == Some(&b) {
                    in_string = Some((b, true));
                    i += 3;
                } else {
                    in_string = Some((b, false));
                    i += 1;
                }
            }
            b'#' => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'(' | b'[' | b'{' => {
                stack.push(b);
                i += 1;
            }
            b')' | b']' | b'}' => {
                let _ = stack.pop();
                i += 1;
            }
            _ => i += 1,
        }
    }

    in_string.is_some() || !stack.is_empty()
}

#[cfg(feature = "starlark")]
fn repl_needs_more_input(source: &str) -> bool {
    if repl_has_unclosed_delimiters_or_string(source) {
        return true;
    }

    source
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .is_some_and(|line| line.trim_end().ends_with(':'))
}

#[cfg(feature = "starlark")]
fn repl_needs_more_input_interactive(source: &str) -> bool {
    if repl_has_unclosed_delimiters_or_string(source) {
        return true;
    }

    let first_non_empty = source.lines().find(|line| !line.trim().is_empty());
    let is_block = first_non_empty.is_some_and(|line| line.trim_end().ends_with(':'));
    if !is_block {
        return false;
    }
    // In interactive mode, keep multi-statement blocks (e.g. `def f(x):`) open
    // until the user submits a trailing blank line.
    if source.ends_with("\n\n") || source.ends_with("\r\n\r\n") {
        return false;
    }
    let last_line = source.lines().last().unwrap_or("");
    !last_line.trim().is_empty() || source.lines().filter(|l| !l.trim().is_empty()).count() <= 1
}

#[cfg(feature = "starlark")]
fn evaluate_starlark_program(
    cli: &Cli,
    input: &Value,
    context: &StarlarkContext,
) -> Result<Value, AqError> {
    if let Some(path) = &cli.starlark_file {
        return evaluate_file(path, input, context);
    }

    let source = cli
        .expression
        .as_deref()
        .ok_or_else(|| AqError::message("--starlark requires inline source"))?;
    evaluate_inline(source, input, context)
}

fn build_query_bindings(
    cli: &Cli,
    detect_conflicts: DetectConflictPolicy,
) -> Result<ObjectMap, AqError> {
    let mut bindings = IndexMap::default();

    for pair in cli.arg.as_chunks::<2>().0 {
        let name = parse_query_binding_name(&pair[0])?;
        bindings.insert(name, Value::String(pair[1].clone()));
    }

    for pair in cli.argjson.as_chunks::<2>().0 {
        let name = parse_query_binding_name(&pair[0])?;
        let parsed = parse_json_str(&pair[1]).map_err(|error| {
            AqError::message(format!(
                "--argjson {name} failed to parse JSON value: {error}"
            ))
        })?;
        bindings.insert(name, parsed);
    }

    for pair in cli.rawfile.as_chunks::<2>().0 {
        let name = parse_query_binding_name(&pair[0])?;
        let path = PathBuf::from(&pair[1]);
        let contents = std::fs::read_to_string(&path)
            .map_err(|error| AqError::io(Some(path.clone()), error))?;
        bindings.insert(name, Value::String(contents));
    }

    for pair in cli.slurpfile.as_chunks::<2>().0 {
        let name = parse_query_binding_name(&pair[0])?;
        let path = PathBuf::from(&pair[1]);
        let documents = read_path_with_tabular_coercion(
            &path,
            cli.input_format,
            false,
            detect_conflicts,
            cli.tabular_coercion,
        )?;
        bindings.insert(
            name,
            Value::array(
                documents
                    .into_iter()
                    .map(|document| document.value)
                    .collect(),
            ),
        );
    }

    let positional = if cli.args {
        cli.files
            .iter()
            .map(|value| Value::String(value.to_string_lossy().into_owned()))
            .collect::<Vec<_>>()
    } else if cli.jsonargs {
        let mut values = Vec::with_capacity(cli.files.len());
        for raw in &cli.files {
            let raw = raw.to_string_lossy();
            let parsed = parse_json_str(&raw).map_err(|error| {
                AqError::message(format!(
                    "--jsonargs failed to parse JSON value `{raw}`: {error}"
                ))
            })?;
            values.push(parsed);
        }
        values
    } else {
        Vec::new()
    };

    let named_bindings = bindings.clone();
    let mut args = ObjectMap::default();
    args.insert("named".into(), Value::object(named_bindings));
    args.insert("positional".into(), Value::array(positional));
    bindings.insert("ARGS".into(), Value::object(args));

    Ok(bindings)
}

fn parse_query_binding_name(raw: &str) -> Result<CompactString, AqError> {
    let mut chars = raw.chars();
    let Some(first) = chars.next() else {
        return Err(AqError::message("query variable names cannot be empty"));
    };
    if !is_query_identifier_start(first) {
        return Err(AqError::message(format!(
            "invalid query variable name `{raw}`"
        )));
    }
    if !chars.all(is_query_identifier_continue) {
        return Err(AqError::message(format!(
            "invalid query variable name `{raw}`"
        )));
    }
    Ok(CompactString::new(raw))
}

fn is_query_identifier_start(value: char) -> bool {
    value == '_' || value.is_ascii_alphabetic()
}

fn is_query_identifier_continue(value: char) -> bool {
    value == '_' || value.is_ascii_alphanumeric()
}

fn validate_in_place_mode(cli: &Cli, input_files: &[PathBuf]) -> Result<(), AqError> {
    if input_files.is_empty() {
        return Err(AqError::message(
            "--in-place requires one or more file arguments",
        ));
    }
    if input_files.iter().any(|path| is_stdin_sentinel(path)) {
        return Err(AqError::message(
            "--in-place does not support `-`; rewrite a real file path instead",
        ));
    }
    if cli.null_input {
        return Err(AqError::message(
            "--in-place cannot be combined with --null-input",
        ));
    }
    if cli.line_stream {
        return Err(AqError::message(
            "--in-place cannot be combined with --line-stream",
        ));
    }
    if cli.explain {
        return Err(AqError::message(
            "--in-place cannot be combined with --explain",
        ));
    }
    if cli.raw_input {
        return Err(AqError::message("--in-place does not support --raw-input"));
    }
    if cli.uses_raw_output() {
        return Err(AqError::message(
            "--in-place does not support --raw-output, --raw-output0, or --join-output",
        ));
    }
    Ok(())
}

fn run_query_in_place(
    cli: &Cli,
    query: &crate::query::Query,
    bindings: &ObjectMap,
    input_files: &[PathBuf],
    detect_conflicts: DetectConflictPolicy,
) -> Result<i32, AqError> {
    let mut staged = Vec::with_capacity(input_files.len());
    for file in input_files {
        let documents = read_path_with_tabular_coercion(
            file,
            cli.input_format,
            cli.raw_input,
            detect_conflicts,
            cli.tabular_coercion,
        )?;
        let input_formats: Vec<Format> = documents.iter().map(|document| document.format).collect();
        let results = evaluate_documents(query, bindings, documents, cli.slurp, false)?;
        staged.push(stage_rewrite(file, cli, &results, &input_formats)?);
    }
    commit_rewrites(staged)
}

#[cfg(feature = "starlark")]
fn run_starlark_in_place(
    cli: &Cli,
    input_files: &[PathBuf],
    detect_conflicts: DetectConflictPolicy,
) -> Result<i32, AqError> {
    let capabilities = StarlarkCapabilities::from_flags(
        cli.starlark_filesystem,
        cli.starlark_environment,
        cli.starlark_time,
        cli.starlark_unsafe,
    );
    let base_dir = starlark_base_dir(cli)?;

    let mut staged = Vec::with_capacity(input_files.len());
    for file in input_files {
        let documents = read_path_with_tabular_coercion(
            file,
            cli.input_format,
            cli.raw_input,
            detect_conflicts,
            cli.tabular_coercion,
        )?;
        let input_formats: Vec<Format> = documents.iter().map(|document| document.format).collect();
        let results =
            evaluate_starlark_documents(cli, documents, capabilities, detect_conflicts, &base_dir)?;
        staged.push(stage_rewrite(file, cli, &results, &input_formats)?);
    }
    commit_rewrites(staged)
}

/// Commits staged in-place rewrites only after every file has evaluated, rendered, and been
/// written to its temporary file, so an error in any file leaves all of them untouched.
fn commit_rewrites(staged: Vec<StagedWrite>) -> Result<i32, AqError> {
    for write in staged {
        write.commit()?;
    }
    Ok(0)
}

fn stage_rewrite(
    path: &Path,
    cli: &Cli,
    results: &[Value],
    input_formats: &[Format],
) -> Result<StagedWrite, AqError> {
    let output_format = cli.output_format.unwrap_or_else(|| {
        if input_formats.is_empty() {
            cli.input_format
                .or_else(|| detect_format_from_path(path))
                .unwrap_or(Format::Json)
        } else {
            default_output_format(input_formats)
        }
    });
    validate_in_place_output(path, results, output_format)?;
    let rendered = render(results, output_format, cli.render_options())?;
    StagedWrite::new(path, rendered.as_bytes())
}

fn validate_in_place_output(path: &Path, results: &[Value], format: Format) -> Result<(), AqError> {
    match format {
        Format::Json if results.len() != 1 => Err(AqError::message(
            "--in-place requires exactly one result when writing json",
        )),
        Format::Toml if results.len() != 1 => Err(AqError::message(
            "--in-place requires exactly one result when writing toml",
        )),
        Format::Table => Err(AqError::message("--in-place does not support table output")),
        _ if results.is_empty() => Err(AqError::message(format!(
            "--in-place produced no results for {}; the file was left unchanged",
            path.display()
        ))),
        Format::Json | Format::Jsonl | Format::Toml | Format::Yaml | Format::Csv | Format::Tsv => {
            Ok(())
        }
    }
}

fn evaluate_documents(
    query: &crate::query::Query,
    bindings: &ObjectMap,
    documents: Vec<InputDocument>,
    slurp: bool,
    null_input: bool,
) -> Result<Vec<Value>, AqError> {
    let context =
        EvaluationContext::with_inputs(logical_input_stream(documents, slurp).into_iter().map(Ok));
    if null_input {
        return Ok(
            evaluate_with_bindings_and_context(query, &Value::Null, bindings, &context)?.into_vec(),
        );
    }

    let mut out = Vec::new();
    while let Some(input) = context.pop_next_input()? {
        out.extend(
            evaluate_with_bindings_and_context(query, &input, bindings, &context)?.into_vec(),
        );
    }
    Ok(out)
}

fn is_stdin_sentinel(path: &Path) -> bool {
    path.as_os_str() == "-"
}

/// Keeps a container's storage alive until the process exits. Freeing the
/// millions of small allocations behind a large document costs more than
/// evaluating most queries over it, and the OS reclaims it for free.
fn retain_until_exit(value: &Value) {
    if matches!(value, Value::Array(_) | Value::Object(_)) {
        std::mem::forget(value.clone());
    }
}

/// Applies `-f FILE`: the query comes from FILE, and the positional slot that
/// would have held the query is the first input file. `-f` once named the
/// input format, so `-f json` (with no file called `json`) still does that,
/// with a warning pointing at `-p`.
fn resolve_from_file(mut cli: Cli) -> Result<Cli, AqError> {
    let Some(path) = cli.from_file.take() else {
        return Ok(cli);
    };
    if !path.exists() {
        let format = path
            .to_str()
            .and_then(|name| Format::from_str(name, true).ok())
            .filter(|format| *format != Format::Table);
        if let Some(format) = format {
            eprintln!(
                "aq: warning: `-f {}` for the input format is deprecated; use `-p {}`",
                path.display(),
                path.display()
            );
            cli.input_format.get_or_insert(format);
            return Ok(cli);
        }
    }
    let program =
        std::fs::read_to_string(&path).map_err(|error| AqError::io(Some(path.clone()), error))?;
    if let Some(first_file) = cli.expression.take() {
        cli.files.insert(0, PathBuf::from(first_file));
    }
    cli.expression = Some(program);
    Ok(cli)
}

/// Inputs whose source text is at least this large are kept until exit; see
/// `retain_until_exit`. Smaller ones, such as JSONL records, are freed as soon
/// as they are evaluated.
const RETAIN_INPUT_BYTES: usize = 1024 * 1024;

/// Fast path for single-file strict JSON array queries (`length`,
/// `first(.[] | ...)`, `limit(N; .[] | ...)`, `[.[] | ...] | length`) that can
/// stream or skip elements without building the whole array in memory.
/// Returns `Ok(None)` to fall back to the general reader path.
#[allow(clippy::too_many_arguments)]
fn try_run_top_level_json_array_fast(
    cli: &Cli,
    expression: &str,
    parse_options: &ParseOptions,
    query: &crate::query::Query,
    bindings: &ObjectMap,
    input_files: &[PathBuf],
    detect_conflicts: DetectConflictPolicy,
    reads_inputs: bool,
) -> Result<Option<i32>, AqError> {
    if cli.null_input
        || cli.slurp
        || cli.stream
        || cli.raw_input
        || cli.in_place
        || reads_inputs
        || input_files.len() != 1
        || input_files[0].as_os_str() == "-"
        || !query_supports_top_level_json_array_streaming(query)
    {
        return Ok(None);
    }
    let path = &input_files[0];
    let is_json = match cli.input_format {
        Some(Format::Json) => true,
        Some(_) => false,
        None => {
            detect_conflicts != DetectConflictPolicy::Sniff
                && detect_format_from_path(path) == Some(Format::Json)
        }
    };
    if !is_json {
        return Ok(None);
    }
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(_) => return Ok(None),
    };
    let trimmed = bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(&bytes);
    let first = trimmed.iter().copied().find(|b| !b.is_ascii_whitespace());
    if first != Some(b'[') {
        return Ok(None);
    }
    let Ok(text) = std::str::from_utf8(&bytes) else {
        return Ok(None);
    };
    let context = EvaluationContext::default();
    let Some(evaluated) = try_evaluate_top_level_json_array(
        expression,
        parse_options,
        query,
        text,
        bindings,
        &context,
    ) else {
        return Ok(None);
    };
    let output_format = cli.output_format.unwrap_or(Format::Json);
    let mut output = ResultWriter::new(cli, output_format);
    let write_result = match evaluated {
        Ok(values) => {
            output.last_input_failed = Some(false);
            let mut res = Ok(());
            for value in values {
                if let Err(err) = output.write(value) {
                    res = Err(err);
                    break;
                }
            }
            res
        }
        Err(error) if error.is_uncatchable() => Err(error),
        Err(error) => {
            output.last_input_failed = Some(true);
            Err(error)
        }
    };
    let code = output.exit_status();
    let succeeded = write_result.is_ok() && output.last_input_failed != Some(true);
    let finished = output.finish(succeeded);
    write_result?;
    finished?;
    Ok(Some(code))
}

/// Evaluates the query against each input as it is read, writing results as
/// they are produced, the way jq does.
fn evaluate_inputs(
    query: &crate::query::Query,
    bindings: &ObjectMap,
    readers: Vec<DocumentReader>,
    cli: &Cli,
    output: &mut ResultWriter<'_>,
) -> Result<(), AqError> {
    let retained_large_inputs = std::rc::Rc::new(std::cell::Cell::new(0usize));
    let projected_keys: Option<std::rc::Rc<Vec<String>>> =
        if !cli.slurp && !cli.stream && !cli.raw_input && !cli.null_input {
            static_root_object_fields(query)
                .map(|ks| std::rc::Rc::new(ks.into_iter().map(str::to_owned).collect()))
        } else {
            None
        };
    let documents = readers.into_iter().flat_map(move |mut reader| {
        let source = reader.source().map(str::to_string);
        let retained = std::rc::Rc::clone(&retained_large_inputs);
        let keys = projected_keys.clone();
        std::iter::from_fn(move || {
            reader
                .next_projected(keys.as_deref().map(Vec::as_slice))
                .map(|document| {
                    document.map(|(value, source_len)| {
                        let count = retained.get();
                        if source_len >= RETAIN_INPUT_BYTES && count < 8 {
                            retain_until_exit(&value);
                            retained.set(count + 1);
                        }
                        (value, source.clone())
                    })
                })
        })
    });
    // jq's `--stream`: each input becomes its `[path, leaf]` events.
    let inputs: Box<dyn Iterator<Item = Result<SourcedInput, AqError>>> = if cli.stream {
        Box::new(documents.flat_map(|document| {
            match document {
                Ok((value, source)) => stream_events(&value)
                    .into_iter()
                    .map(|event| Ok((event, source.clone())))
                    .collect::<Vec<_>>(),
                Err(error) => vec![Err(error)],
            }
        }))
    } else {
        Box::new(documents)
    };
    let context = if cli.slurp {
        let values = inputs
            .map(|input| input.map(|(value, _)| value))
            .collect::<Result<Vec<_>, _>>()?;
        let slurped: SourcedInput = (Value::array(values), None);
        retain_until_exit(&slurped.0);
        EvaluationContext::with_inputs(std::iter::once(Ok(slurped)))
    } else {
        EvaluationContext::with_inputs(inputs)
    };
    if cli.null_input {
        return evaluate_input(query, Value::Null, bindings, &context, output);
    }
    while let Some(input) = context.pop_next_input()? {
        evaluate_input(query, input, bindings, &context, output)?;
    }
    Ok(())
}

/// Evaluates one input. As in jq, a runtime error is reported and evaluation
/// moves on to the next input; only a failure to write output stops the run.
fn evaluate_input(
    query: &crate::query::Query,
    input: Value,
    bindings: &ObjectMap,
    context: &EvaluationContext,
    output: &mut ResultWriter<'_>,
) -> Result<(), AqError> {
    let result = evaluate_with_bindings_and_context_streaming(
        query,
        input,
        bindings,
        context,
        &mut |value| output.write(value),
    );
    match result {
        Ok(()) => {
            output.last_input_failed = Some(false);
            Ok(())
        }
        // `halt` and `halt_error` end the whole run, not just this input.
        Err(StreamFailure::Query(error @ AqError::Halt { .. })) => Err(error),
        Err(StreamFailure::Query(error)) => output.report_input_error(&error),
        Err(StreamFailure::Output(error)) => Err(error),
    }
}

/// JSONL input at least this large is evaluated on several threads when the
/// query treats each input on its own.
const PARALLEL_MIN_BYTES: usize = 2 * 1024 * 1024;
/// About how much input each worker takes at a time.
const PARALLEL_CHUNK_BYTES: usize = 512 * 1024;

/// How many threads to evaluate the inputs on, or `None` to evaluate them in
/// order on this one. JSONL, CSV, and TSV streams into JSON output qualify,
/// when no result depends on another input or on stderr ordering.
fn parallel_workers(
    cli: &Cli,
    query: &crate::query::Query,
    readers: &[DocumentReader],
    format: Format,
) -> Option<usize> {
    if cli.slurp || cli.null_input || !matches!(format, Format::Json | Format::Jsonl) {
        return None;
    }
    if readers.is_empty() || !readers.iter().all(DocumentReader::is_parallel_splittable) {
        return None;
    }
    let total: usize = readers.iter().map(DocumentReader::remaining_len).sum();
    if total < PARALLEL_MIN_BYTES || !query_is_per_input(query) {
        return None;
    }
    let workers = thread::available_parallelism().ok()?.get();
    (workers > 1).then_some(workers)
}

/// What each parallel worker needs to evaluate its chunks. The parsed query
/// holds `Rc`s, so every worker parses its own copy.
struct ParallelQuery<'a> {
    expression: &'a str,
    parse_options: &'a ParseOptions,
    bindings: &'a ObjectMap,
    cli: &'a Cli,
    format: Format,
}

/// One chunk's rendered results, and how its evaluation ended.
struct ChunkOutput {
    rendered: RenderedChunk,
    result: Result<(), AqError>,
}

/// Results rendered into memory by a buffered `ResultWriter`.
struct RenderedChunk {
    bytes: Vec<u8>,
    /// Input errors, each with the length of `bytes` when it was raised.
    errors: Vec<(usize, String)>,
    /// The `-e` status of the last result, if there was one.
    last_status: Option<i32>,
    /// Whether the last input failed, if there were any inputs.
    last_input_failed: Option<bool>,
}

/// Hands out chunks in order, never more than `window` ahead of the chunk
/// being written, so finished output waiting to be written stays bounded.
struct ChunkQueue {
    state: Mutex<ChunkQueueState>,
    ready: Condvar,
    window: usize,
}

struct ChunkQueueState {
    chunks: std::iter::Enumerate<std::vec::IntoIter<DocumentReader>>,
    next: usize,
    written: usize,
    stopped: bool,
}

impl ChunkQueue {
    fn lock(&self) -> std::sync::MutexGuard<'_, ChunkQueueState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn take(&self) -> Option<(usize, DocumentReader)> {
        let mut state = self.lock();
        while !state.stopped && state.next >= state.written + self.window {
            state = self
                .ready
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        if state.stopped {
            return None;
        }
        let chunk = state.chunks.next()?;
        state.next += 1;
        Some(chunk)
    }

    fn mark_written(&self) {
        self.lock().written += 1;
        self.ready.notify_all();
    }

    fn stop(&self) {
        self.lock().stopped = true;
        self.ready.notify_all();
    }
}

/// Evaluates JSONL chunks on `workers` threads and writes their results in
/// input order. Output and errors match `evaluate_inputs`: everything before
/// the first failing input is written, then its error is returned.
fn evaluate_inputs_parallel(
    query: &ParallelQuery<'_>,
    readers: Vec<DocumentReader>,
    workers: usize,
    output: &mut ResultWriter<'_>,
) -> Result<(), AqError> {
    let chunks: Vec<DocumentReader> = readers
        .into_iter()
        .flat_map(|reader| reader.split_parallel(PARALLEL_CHUNK_BYTES))
        .collect();
    let chunk_count = chunks.len();
    let workers = workers.min(chunk_count);
    let queue = ChunkQueue {
        state: Mutex::new(ChunkQueueState {
            chunks: chunks.into_iter().enumerate(),
            next: 0,
            written: 0,
            stopped: false,
        }),
        ready: Condvar::new(),
        window: workers * 2,
    };
    let (sender, receiver) = mpsc::channel::<(usize, ChunkOutput)>();
    thread::scope(|scope| {
        let result = (|| {
            for _ in 0..workers {
                let sender = sender.clone();
                let queue = &queue;
                thread::Builder::new()
                    .stack_size(CLI_WORKER_STACK_SIZE)
                    .spawn_scoped(scope, move || {
                        struct StopOnPanic<'q>(&'q ChunkQueue);
                        impl Drop for StopOnPanic<'_> {
                            fn drop(&mut self) {
                                if std::thread::panicking() {
                                    self.0.stop();
                                }
                            }
                        }
                        let _panic_guard = StopOnPanic(queue);
                        let parsed = parse_with_options(query.expression, query.parse_options);
                        while let Some((index, reader)) = queue.take() {
                            let output = match &parsed {
                                Ok(parsed) => evaluate_chunk_parsed(query, parsed, reader),
                                Err(error) => ChunkOutput {
                                    rendered: ResultWriter::buffered(query.cli, query.format)
                                        .into_chunk(),
                                    result: Err(AqError::message(error.to_string())),
                                },
                            };
                            if sender.send((index, output)).is_err() {
                                break;
                            }
                        }
                    })
                    .map_err(|error| {
                        AqError::message(format!("failed to spawn aq worker thread: {error}"))
                    })?;
            }
            drop(sender);
            let mut finished = BTreeMap::new();
            for next in 0..chunk_count {
                let chunk = loop {
                    if let Some(chunk) = finished.remove(&next) {
                        break chunk;
                    }
                    let (index, chunk) = receiver
                        .recv()
                        .map_err(|_| AqError::message("aq worker thread exited early"))?;
                    finished.insert(index, chunk);
                };
                output.append_chunk(chunk.rendered)?;
                chunk.result?;
                queue.mark_written();
            }
            Ok(())
        })();
        queue.stop();
        result
    })
}

fn evaluate_chunk_parsed(
    query: &ParallelQuery<'_>,
    parsed: &crate::query::Query,
    reader: DocumentReader,
) -> ChunkOutput {
    let mut writer = ResultWriter::buffered(query.cli, query.format);
    let result = evaluate_inputs(parsed, query.bindings, vec![reader], query.cli, &mut writer);
    ChunkOutput {
        rendered: writer.into_chunk(),
        result,
    }
}

/// Writes results as they are produced. TOML and table output need every
/// result before rendering, so those are collected and written at the end.
struct ResultWriter<'a> {
    cli: &'a Cli,
    format: Format,
    options: RenderOptions,
    use_color: bool,
    buffer: Vec<u8>,
    collected: Option<Vec<Value>>,
    wrote_any: bool,
    last_status: i32,
    /// Whether to write to stdout as the buffer fills, rather than keep it.
    flushes: bool,
    /// Input errors held back by a buffered writer; see `RenderedChunk`.
    errors: Vec<(usize, String)>,
    /// Whether the last input evaluated failed, which sets exit status 5.
    last_input_failed: Option<bool>,
}

impl<'a> ResultWriter<'a> {
    const FLUSH_BYTES: usize = 256 * 1024;

    fn new(cli: &'a Cli, format: Format) -> Self {
        Self {
            cli,
            format,
            options: cli.render_options(),
            use_color: cli.use_color(),
            buffer: Vec::with_capacity(Self::FLUSH_BYTES),
            collected: matches!(format, Format::Toml | Format::Table).then(Vec::new),
            wrote_any: false,
            last_status: 4,
            flushes: true,
            errors: Vec::new(),
            last_input_failed: None,
        }
    }

    /// A writer that keeps everything in memory, for a parallel chunk.
    fn buffered(cli: &'a Cli, format: Format) -> Self {
        Self {
            flushes: false,
            ..Self::new(cli, format)
        }
    }

    fn into_chunk(self) -> RenderedChunk {
        RenderedChunk {
            last_status: self.wrote_any.then_some(self.last_status),
            bytes: self.buffer,
            errors: self.errors,
            last_input_failed: self.last_input_failed,
        }
    }

    /// Writes a chunk that `into_chunk` produced, with its errors in place.
    fn append_chunk(&mut self, chunk: RenderedChunk) -> Result<(), AqError> {
        if let Some(status) = chunk.last_status {
            self.last_status = status;
            self.wrote_any = true;
        }
        if chunk.last_input_failed.is_some() {
            self.last_input_failed = chunk.last_input_failed;
        }
        let mut written = 0;
        for (offset, message) in &chunk.errors {
            self.buffer
                .extend_from_slice(&chunk.bytes[written..*offset]);
            written = *offset;
            self.write_error(message)?;
        }
        self.buffer.extend_from_slice(&chunk.bytes[written..]);
        if self.buffer.len() >= Self::FLUSH_BYTES {
            write_stdout(&self.buffer)?;
            self.buffer.clear();
        }
        Ok(())
    }

    /// Reports an input's runtime error after the results before it.
    fn report_input_error(&mut self, error: &AqError) -> Result<(), AqError> {
        self.last_input_failed = Some(true);
        let message = error.to_string();
        if self.flushes {
            self.write_error(&message)
        } else {
            self.errors.push((self.buffer.len(), message));
            Ok(())
        }
    }

    fn write_error(&mut self, message: &str) -> Result<(), AqError> {
        write_stdout(&self.buffer)?;
        self.buffer.clear();
        eprintln!("{message}");
        Ok(())
    }

    fn write(&mut self, value: Value) -> Result<(), AqError> {
        self.last_status = match value {
            Value::Null | Value::Bool(false) => 1,
            _ => 0,
        };
        if let Some(collected) = &mut self.collected {
            self.wrote_any = true;
            collected.push(value);
            return Ok(());
        }
        let start = self.buffer.len();
        let json_output = matches!(self.format, Format::Json | Format::Jsonl);
        // jq's `-a` prints strings as JSON even in raw modes.
        let raw_string = self.options.raw_output
            && !(self.options.ascii_output && json_output)
            && matches!(value.untagged(), Value::String(_));
        if self.cli.seq && json_output && !raw_string {
            self.buffer.push(0x1e);
        }
        let plain_json = json_output && !self.use_color && !self.options.raw_output;
        let ascii_raw_string = self.options.raw_output
            && self.options.ascii_output
            && json_output
            && matches!(value.untagged(), Value::String(_));
        if raw_string && json_output {
            if let Value::String(text) = value.untagged() {
                if self.options.terminator.as_bytes() == b"\0" && text.as_bytes().contains(&0) {
                    return Err(AqError::message(
                        "Cannot dump a string containing NUL with --raw-output0 option",
                    ));
                }
                self.buffer.extend_from_slice(text.as_bytes());
                self.buffer
                    .extend_from_slice(self.options.terminator.as_bytes());
            }
        } else if ascii_raw_string {
            let options = RenderOptions {
                raw_output: false,
                compact: true,
                ..self.options
            };
            append_json_line(&mut self.buffer, &value, options, true)?;
            self.buffer.pop();
            self.buffer
                .extend_from_slice(self.options.terminator.as_bytes());
        } else if plain_json {
            let compact = self.format == Format::Jsonl;
            append_json_line(&mut self.buffer, &value, self.options, compact)?;
        } else if self.options.raw_output
            && json_output
            && !self.use_color
            && !matches!(value.untagged(), Value::DateTime(_) | Value::Date(_))
        {
            let compact = self.format == Format::Jsonl;
            append_json_line(&mut self.buffer, &value, self.options, compact)?;
            if self.options.terminator.as_bytes() != b"\n" {
                self.buffer.pop();
                self.buffer
                    .extend_from_slice(self.options.terminator.as_bytes());
            }
        } else {
            if self.format == Format::Yaml && !self.options.raw_output && self.wrote_any {
                self.buffer.extend_from_slice(b"---\n");
            }
            let rendered = render(std::slice::from_ref(&value), self.format, self.options)?;
            let rendered = if self.use_color {
                colorize(&rendered, self.format)
            } else {
                rendered
            };
            self.buffer.extend_from_slice(rendered.as_bytes());
        }
        self.wrote_any = true;
        if self.buffer.len() - start >= RETAIN_INPUT_BYTES {
            retain_until_exit(&value);
        }
        if self.flushes && (self.cli.unbuffered || self.buffer.len() >= Self::FLUSH_BYTES) {
            write_stdout(&self.buffer)?;
            self.buffer.clear();
        }
        Ok(())
    }

    /// The exit code: 5 when the last input failed, as in jq, and otherwise
    /// the `-e` status of the results written so far.
    fn exit_status(&self) -> i32 {
        if self.last_input_failed == Some(true) {
            5
        } else if self.cli.exit_status {
            self.last_status
        } else {
            0
        }
    }

    /// Writes whatever is pending. After a failed evaluation, collected
    /// results are written only if there are any, as partial output.
    fn finish(mut self, succeeded: bool) -> Result<(), AqError> {
        if let Some(collected) = self.collected.take() {
            if succeeded || !collected.is_empty() {
                let rendered = render(&collected, self.format, self.options)?;
                let rendered = maybe_colorize_stdout(self.cli, self.format, rendered);
                self.buffer.extend_from_slice(rendered.as_bytes());
            }
            std::mem::forget(collected);
        }
        write_stdout(&self.buffer)
    }
}

fn open_query_inputs(
    cli: &Cli,
    input_files: &[PathBuf],
    detect_conflicts: DetectConflictPolicy,
    reads_inputs: bool,
) -> Result<Vec<DocumentReader>, AqError> {
    let open_stdin = || {
        DocumentReader::open_stdin(
            cli.input_format,
            cli.raw_input,
            detect_conflicts,
            cli.tabular_coercion,
        )
    };
    if input_files.is_empty() {
        if cli.null_input && (!reads_inputs || std::io::stdin().is_terminal()) {
            return Ok(Vec::new());
        }
        return Ok(vec![open_stdin()?]);
    }
    let mut stdin_consumed = false;
    input_files
        .iter()
        .map(|file| {
            if !is_stdin_sentinel(file) {
                return DocumentReader::open_path(
                    file,
                    cli.input_format,
                    cli.raw_input,
                    detect_conflicts,
                    cli.tabular_coercion,
                );
            }
            if stdin_consumed {
                return Err(AqError::message(
                    "stdin may be referenced at most once with `-`",
                ));
            }
            stdin_consumed = true;
            open_stdin()
        })
        .collect()
}

fn logical_input_stream(
    documents: Vec<InputDocument>,
    slurp: bool,
) -> Vec<(Value, Option<String>)> {
    if slurp {
        return vec![(
            Value::array(
                documents
                    .into_iter()
                    .map(|document| document.value)
                    .collect(),
            ),
            None,
        )];
    }

    documents
        .into_iter()
        .map(|document| (document.value, document.source))
        .collect()
}

#[cfg(feature = "starlark")]
fn evaluate_starlark_documents(
    cli: &Cli,
    documents: Vec<InputDocument>,
    capabilities: StarlarkCapabilities,
    detect_conflicts: DetectConflictPolicy,
    base_dir: &Path,
) -> Result<Vec<Value>, AqError> {
    let input_formats: Vec<Format> = documents.iter().map(|document| document.format).collect();
    if cli.slurp {
        let context = StarlarkContext::new(
            capabilities,
            detect_conflicts,
            starlark_format_name(&input_formats),
            base_dir.to_path_buf(),
        );
        let array = Value::array(
            documents
                .into_iter()
                .map(|document| document.value)
                .collect(),
        );
        return Ok(vec![evaluate_starlark_program(cli, &array, &context)?]);
    }

    let mut out = Vec::new();
    for document in documents {
        let context = StarlarkContext::new(
            capabilities,
            detect_conflicts,
            Some(document.format.to_string()),
            base_dir.to_path_buf(),
        );
        out.push(evaluate_starlark_program(cli, &document.value, &context)?);
    }
    Ok(out)
}

#[cfg(feature = "starlark")]
fn starlark_format_name(formats: &[Format]) -> Option<String> {
    if formats.is_empty() {
        return None;
    }
    let first = formats[0];
    if formats.iter().all(|format| *format == first) {
        Some(first.to_string())
    } else {
        Some("mixed".to_string())
    }
}

#[cfg(feature = "starlark")]
fn starlark_base_dir(cli: &Cli) -> Result<PathBuf, AqError> {
    if let Some(path) = &cli.starlark_file {
        return Ok(path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf());
    }

    std::env::current_dir().map_err(|error| AqError::io(None, error))
}

fn run_streaming(
    cli: &Cli,
    query: &crate::query::Query,
    bindings: &ObjectMap,
    detect_conflicts: DetectConflictPolicy,
) -> Result<i32, AqError> {
    if cli.slurp {
        return Err(AqError::message(
            "cannot combine --line-stream with --slurp",
        ));
    }

    if cli.null_input {
        return Err(AqError::message(
            "--line-stream does not support --null-input because stream mode requires line-oriented input; rerun without --line-stream",
        ));
    }

    let input_files = cli.input_files();
    let mut stdout = std::io::stdout();
    if input_files.is_empty() {
        let stdin = std::io::stdin();
        let reader = BufReader::with_capacity(64 * 1024, stdin.lock());
        stream_reader(
            reader,
            None,
            cli,
            query,
            bindings,
            detect_conflicts,
            &mut stdout,
        )?;
        return Ok(0);
    }

    let mut stdin_consumed = false;
    for file in &input_files {
        if is_stdin_sentinel(file) {
            if stdin_consumed {
                return Err(AqError::message(
                    "stdin may be referenced at most once with `-`",
                ));
            }
            stdin_consumed = true;
            let stdin = std::io::stdin();
            let reader = BufReader::with_capacity(64 * 1024, stdin.lock());
            stream_reader(
                reader,
                None,
                cli,
                query,
                bindings,
                detect_conflicts,
                &mut stdout,
            )?;
            continue;
        }

        let handle =
            std::fs::File::open(file).map_err(|error| AqError::io(Some(file.clone()), error))?;
        let reader = BufReader::with_capacity(64 * 1024, handle);
        stream_reader(
            reader,
            Some(file.as_path()),
            cli,
            query,
            bindings,
            detect_conflicts,
            &mut stdout,
        )?;
    }
    Ok(0)
}

fn stream_reader<R: BufRead>(
    mut reader: R,
    path: Option<&std::path::Path>,
    cli: &Cli,
    query: &crate::query::Query,
    bindings: &ObjectMap,
    detect_conflicts: DetectConflictPolicy,
    stdout: &mut dyn Write,
) -> Result<(), AqError> {
    let mut first_non_empty = None;
    let mut non_empty_lines = 0usize;
    let mut buffered_lines = Vec::new();
    let mut next_line_number = 1usize;
    loop {
        let mut line = String::new();
        let bytes = reader
            .read_line(&mut line)
            .map_err(|error| AqError::io(path.map(|path| path.to_path_buf()), error))?;
        if bytes == 0 {
            break;
        }
        if !line.trim().is_empty() && first_non_empty.is_none() {
            first_non_empty = Some(line.trim().to_string());
        }
        if !line.trim().is_empty() {
            non_empty_lines += 1;
        }
        buffered_lines.push((next_line_number, line));
        next_line_number += 1;
        if non_empty_lines >= 2 {
            break;
        }
    }

    if !cli.raw_input && first_non_empty.is_none() {
        return Ok(());
    }

    let preview = buffered_lines
        .iter()
        .map(|(_, line)| line.as_str())
        .collect::<String>();
    let input_format = resolve_stream_input_format(path, cli, detect_conflicts, &preview)?;
    let output_format = cli
        .output_format
        .unwrap_or_else(|| default_stream_output_format(cli, input_format));
    let projected_fields = if cli.raw_input {
        None
    } else {
        static_root_object_fields(query)
    };
    let plan = StreamPlan {
        query,
        bindings,
        output_format,
        render_options: cli.render_options(),
        use_color: cli.use_color(),
        unbuffered: cli.unbuffered,
        seq: cli.seq,
        projected_fields,
    };
    let context = EvaluationContext::empty();
    let mut out_buf: Vec<u8> = Vec::with_capacity(64 * 1024);

    for (line_number, line) in buffered_lines {
        stream_line(
            &line,
            path,
            line_number,
            input_format,
            &plan,
            &context,
            &mut out_buf,
            stdout,
        )?;
    }

    let mut line = String::new();
    loop {
        line.clear();
        let bytes = reader
            .read_line(&mut line)
            .map_err(|error| AqError::io(path.map(|path| path.to_path_buf()), error))?;
        if bytes == 0 {
            break;
        }
        stream_line(
            &line,
            path,
            next_line_number,
            input_format,
            &plan,
            &context,
            &mut out_buf,
            stdout,
        )?;
        next_line_number += 1;
    }

    if !out_buf.is_empty() {
        stdout
            .write_all(&out_buf)
            .map_err(|error| AqError::io(None, error))?;
    }

    Ok(())
}

fn resolve_stream_input_format(
    path: Option<&std::path::Path>,
    cli: &Cli,
    detect_conflicts: DetectConflictPolicy,
    preview: &str,
) -> Result<Format, AqError> {
    if cli.raw_input {
        return Ok(Format::Json);
    }

    if let Some(format) = cli.input_format {
        return match format {
            Format::Jsonl => Ok(Format::Jsonl),
            other => Err(AqError::message(unsupported_stream_input_message(
                path, other, preview,
            ))),
        };
    }

    match detect_format_for_input(path, preview, detect_conflicts) {
        Format::Jsonl => Ok(Format::Jsonl),
        other => Err(AqError::message(unsupported_stream_input_message(
            path, other, preview,
        ))),
    }
}

fn unsupported_stream_input_message(
    path: Option<&std::path::Path>,
    detected: Format,
    preview: &str,
) -> String {
    let source = match path {
        Some(path) => format!(" for {}", path.display()),
        None => String::new(),
    };
    let mut message = format!(
        "--line-stream currently supports only jsonl input or --raw-input, not {detected}{source}"
    );
    match detected {
        Format::Json => {
            message.push_str("; rerun without --line-stream for document-at-a-time evaluation")
        }
        Format::Toml | Format::Yaml => {
            message.push_str(&format!(
                "; rerun without --line-stream for document-at-a-time evaluation because {detected} input is document-oriented"
            ));
        }
        Format::Csv | Format::Tsv => {
            message.push_str("; rerun without --line-stream for file-at-a-time tabular evaluation or convert the input to jsonl first");
        }
        Format::Table => {
            message.push_str("; table is an output-only format");
        }
        Format::Jsonl => {}
    }
    if detected == Format::Json && looks_like_single_json_line(preview) {
        message.push_str(" or pass -p jsonl if the input is one JSON value per line");
    }
    message
}

fn looks_like_single_json_line(input: &str) -> bool {
    let mut non_empty_lines = input.lines().map(str::trim).filter(|line| !line.is_empty());
    let Some(line) = non_empty_lines.next() else {
        return false;
    };
    if non_empty_lines.next().is_some() {
        return false;
    }
    parse_json_str(line).is_ok()
}

fn default_stream_output_format(cli: &Cli, input_format: Format) -> Format {
    if cli.raw_input {
        Format::Json
    } else {
        input_format
    }
}

struct StreamPlan<'a> {
    query: &'a crate::query::Query,
    bindings: &'a ObjectMap,
    output_format: Format,
    render_options: RenderOptions,
    use_color: bool,
    unbuffered: bool,
    seq: bool,
    projected_fields: Option<Vec<&'a str>>,
}

#[allow(clippy::too_many_arguments)]
fn stream_line(
    line: &str,
    path: Option<&std::path::Path>,
    line_number: usize,
    input_format: Format,
    plan: &StreamPlan<'_>,
    context: &EvaluationContext,
    out_buf: &mut Vec<u8>,
    stdout: &mut dyn Write,
) -> Result<(), AqError> {
    let trimmed = line.trim_end_matches(['\n', '\r']);
    let value = match input_format {
        Format::Jsonl => {
            if trimmed.trim().is_empty() {
                return Ok(());
            }
            let parsed = match plan.projected_fields.as_deref() {
                Some(keys) => parse_json_str_projected(trimmed, keys),
                None => parse_json_str(trimmed),
            };
            parsed.map_err(|error| AqError::ParseInput {
                format: "jsonl",
                message: stream_jsonl_parse_location(path, line_number, &error),
            })?
        }
        Format::Json => Value::String(trimmed.to_string()),
        Format::Toml => {
            return Err(AqError::message(
                "--line-stream does not support toml input",
            ))
        }
        Format::Yaml => {
            return Err(AqError::message(
                "--line-stream does not support yaml input",
            ))
        }
        Format::Csv => return Err(AqError::message("--line-stream does not support csv input")),
        Format::Tsv => return Err(AqError::message("--line-stream does not support tsv input")),
        Format::Table => {
            return Err(AqError::message(
                "--line-stream does not support table input because table is an output-only format",
            ))
        }
    };

    let json_output = matches!(plan.output_format, Format::Json | Format::Jsonl);
    let fast_json = json_output && !plan.use_color && !plan.render_options.raw_output;
    if fast_json {
        let compact = plan.output_format == Format::Jsonl;
        let eval_res = evaluate_with_bindings_and_context_streaming(
            plan.query,
            value,
            plan.bindings,
            context,
            &mut |result| {
                if plan.seq {
                    out_buf.push(0x1e);
                }
                append_json_line(out_buf, &result, plan.render_options, compact).map_err(|error| {
                    AqError::message(format!(
                        "stream result at {}: {error}",
                        stream_record_location(path, line_number)
                    ))
                })
            },
        );
        if let Err(StreamFailure::Query(error) | StreamFailure::Output(error)) = eval_res {
            return Err(error);
        }
    } else {
        let results =
            evaluate_with_bindings_and_context(plan.query, &value, plan.bindings, context)?
                .into_vec();
        if plan.seq && json_output {
            for result in &results {
                out_buf.push(0x1e);
                let rendered = render(
                    std::slice::from_ref(result),
                    plan.output_format,
                    plan.render_options,
                )
                .map_err(|error| {
                    AqError::message(format!(
                        "stream result at {}: {error}",
                        stream_record_location(path, line_number)
                    ))
                })?;
                let rendered = if plan.use_color {
                    colorize(&rendered, plan.output_format)
                } else {
                    rendered
                };
                out_buf.extend_from_slice(rendered.as_bytes());
            }
        } else {
            let rendered =
                render(&results, plan.output_format, plan.render_options).map_err(|error| {
                    AqError::message(format!(
                        "stream result at {}: {error}",
                        stream_record_location(path, line_number)
                    ))
                })?;
            let rendered = if plan.use_color {
                colorize(&rendered, plan.output_format)
            } else {
                rendered
            };
            out_buf.extend_from_slice(rendered.as_bytes());
        }
    }

    if plan.unbuffered || out_buf.len() >= 64 * 1024 {
        stdout
            .write_all(out_buf)
            .map_err(|error| AqError::io(None, error))?;
        if plan.unbuffered {
            stdout.flush().map_err(|error| AqError::io(None, error))?;
        }
        out_buf.clear();
    }
    Ok(())
}

fn stream_jsonl_parse_location(
    path: Option<&std::path::Path>,
    line_number: usize,
    message: &str,
) -> String {
    let location = stream_record_location(path, line_number);
    format!("{location}: {message}")
}

fn stream_record_location(path: Option<&std::path::Path>, line_number: usize) -> String {
    match path {
        Some(path) => format!("{}: line {line_number}", path.display()),
        None => format!("line {line_number}"),
    }
}

fn write_stdout(bytes: &[u8]) -> Result<(), AqError> {
    std::io::stdout()
        .lock()
        .write_all(bytes)
        .map_err(|error| AqError::io(None, error))
}

fn maybe_colorize_stdout(cli: &Cli, format: Format, rendered: String) -> String {
    if cli.use_color() && !cli.uses_raw_output() {
        colorize(&rendered, format)
    } else {
        rendered
    }
}

#[cfg(feature = "starlark")]
fn append_output_terminator(mut text: String, terminator: OutputTerminator) -> String {
    match terminator {
        OutputTerminator::Newline => text.push('\n'),
        OutputTerminator::Nul => text.push('\0'),
        OutputTerminator::None => {}
    }
    text
}

#[cfg(feature = "starlark")]
fn load_documents(
    cli: &Cli,
    input_files: &[PathBuf],
    detect_conflicts: DetectConflictPolicy,
) -> Result<Vec<InputDocument>, AqError> {
    if cli.null_input {
        return Ok(vec![InputDocument {
            value: Value::Null,
            format: cli.input_format.unwrap_or(Format::Json),
            source: None,
        }]);
    }

    let mut documents = Vec::new();
    for reader in open_query_inputs(cli, input_files, detect_conflicts, false)? {
        let format = reader.format().unwrap_or(Format::Json);
        let source = reader.source().map(str::to_string);
        for document in reader {
            let (value, _) = document?;
            documents.push(InputDocument {
                value,
                format,
                source: source.clone(),
            });
        }
    }
    Ok(documents)
}

fn resolve_detect_conflicts(
    cli_value: Option<DetectConflictPolicy>,
) -> Result<DetectConflictPolicy, AqError> {
    if let Some(value) = cli_value {
        return Ok(value);
    }

    let raw = match std::env::var("AQ_DETECT_CONFLICTS") {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => {
            return Ok(DetectConflictPolicy::WarnFallback);
        }
        Err(error) => {
            return Err(AqError::message(format!(
                "failed to read AQ_DETECT_CONFLICTS: {error}"
            )));
        }
    };

    match raw.trim().to_ascii_lowercase().as_str() {
        "warn-fallback" | "warn_fallback" => Ok(DetectConflictPolicy::WarnFallback),
        "extension" => Ok(DetectConflictPolicy::Extension),
        "sniff" => Ok(DetectConflictPolicy::Sniff),
        other => Err(AqError::message(format!(
            "invalid AQ_DETECT_CONFLICTS value `{other}`"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;

    #[cfg(feature = "starlark")]
    use crate::app::{
        complete_described_word_candidates, complete_path_candidates, find_completion_start,
        repl_has_unclosed_delimiters_or_string, repl_needs_more_input_interactive,
        AqStarlarkReplCompletionState,
    };
    use crate::app::{
        has_end_of_options_marker, parse_format_fast, split_shell_like_words, suggest_similar_flag,
    };
    #[cfg(feature = "starlark")]
    use crate::error::AqError;
    #[cfg(feature = "starlark")]
    use crate::format::DetectConflictPolicy;
    use crate::format::Format;
    #[cfg(feature = "starlark")]
    use crate::starlark::{StarlarkCapabilities, StarlarkContext, StarlarkReplSession};
    #[cfg(feature = "starlark")]
    use crate::value::Value;
    #[cfg(feature = "starlark")]
    fn repl_session() -> Result<StarlarkReplSession, AqError> {
        let context = StarlarkContext::new(
            StarlarkCapabilities::from_flags(false, false, false, false),
            DetectConflictPolicy::WarnFallback,
            None,
            std::env::current_dir().expect("cwd should exist"),
        );
        StarlarkReplSession::new(&Value::Null, context)
    }

    #[cfg(feature = "starlark")]
    #[test]
    fn starlark_repl_completion_finds_namespaces_and_commands() {
        let mut state = AqStarlarkReplCompletionState::default();
        state.refresh_from_session(&repl_session().expect("session should build"));

        let (start, completions) = state.complete_candidates("aq.sl", "aq.sl".len());
        assert_eq!(start, 0);
        assert!(completions.iter().any(|completion| {
            completion.value == "aq.slug"
                && completion
                    .description
                    .as_deref()
                    .is_some_and(|description| {
                        description.contains("aq.slug(text)")
                            && description.contains("normalize text to a URL-safe slug")
                    })
        }));

        let (start, completions) = state.complete_candidates("da", "da".len());
        assert_eq!(start, 0);
        assert!(completions.iter().any(|completion| {
            completion.value == "data"
                && completion.description.as_deref()
                    == Some("current input value for this repl session")
        }));

        let (start, completions) = state.complete_candidates("lo", "lo".len());
        assert_eq!(start, 0);
        assert!(completions.iter().any(|completion| {
            completion.value == "log"
                && completion
                    .description
                    .as_deref()
                    .is_some_and(|description| {
                        description.contains("log(value)")
                            && description.contains("write one Starlark value to stderr")
                    })
        }));

        let (start, completions) = state.complete_candidates(":doc aq.sl", ":doc aq.sl".len());
        assert_eq!(start, 5);
        assert!(completions.iter().any(|completion| {
            completion.value == "aq.slug"
                && completion
                    .description
                    .as_deref()
                    .is_some_and(|description| description.contains("aq.slug(text)"))
        }));

        let (start, completions) = state.complete_candidates(":doc lo", ":doc lo".len());
        assert_eq!(start, 5);
        assert!(completions.iter().any(|completion| {
            completion.value == "log"
                && completion
                    .description
                    .as_deref()
                    .is_some_and(|description| description.contains("log(value)"))
        }));

        let (start, completions) = state.complete_candidates(":fo", ":fo".len());
        assert_eq!(start, 1);
        assert!(completions.iter().any(|completion| {
            completion.value == "format"
                && completion.display == ":format"
                && completion
                    .description
                    .as_deref()
                    .is_some_and(|description| {
                        description.contains(":format [FORMAT]")
                            && description.contains("print or change the output format")
                    })
        }));
    }

    #[cfg(feature = "starlark")]
    #[test]
    fn starlark_repl_completion_handles_paths_and_boundaries() {
        let temp_dir =
            std::env::temp_dir().join(format!("aq-repl-completion-{}", std::process::id()));
        std::fs::create_dir_all(&temp_dir).expect("temp dir should exist");
        let file_path = temp_dir.join("example.star");
        std::fs::write(&file_path, "x = 1\n").expect("temp file should write");

        let completions = complete_path_candidates(&temp_dir, "ex");
        assert!(completions
            .iter()
            .any(|completion| completion.value == "example.star"));
        let _ = std::fs::remove_file(&file_path);
        let _ = std::fs::remove_dir(&temp_dir);

        assert_eq!(find_completion_start("foo(aq.sl"), 4);
        let completions = complete_described_word_candidates(
            "json",
            &[("json", "render aq-compatible values as JSON")],
            true,
        );
        assert!(completions
            .iter()
            .any(|completion| completion.value == "json"));

        // Restricted REPL must not leak directory listings via `:load <TAB>`.
        let mut restricted_state = AqStarlarkReplCompletionState::default();
        restricted_state.refresh_from_session(&repl_session().expect("session should build"));
        let (_, load_completions) = restricted_state.complete_candidates(":load ", ":load ".len());
        assert!(load_completions.is_empty());

        // Subdirectory path completion after trailing `/`.
        let sub_root = std::env::temp_dir().join(format!("aq-repl-subdir-{}", std::process::id()));
        let sub_dir = sub_root.join("sub");
        std::fs::create_dir_all(&sub_dir).expect("sub dir should exist");
        let nested_file = sub_dir.join("helper.star");
        std::fs::write(&nested_file, "x = 1\n").expect("nested file should write");
        let sub_completions = complete_path_candidates(&sub_root, "sub/");
        assert!(
            sub_completions
                .iter()
                .any(|c| c.value == format!("sub{}helper.star", std::path::MAIN_SEPARATOR)),
            "expected sub/helper.star in {sub_completions:?}"
        );
        let _ = std::fs::remove_file(&nested_file);
        let _ = std::fs::remove_dir(&sub_dir);
        let _ = std::fs::remove_dir(&sub_root);

        // Word-boundary, multi-space, zero-arg, `:doc :cmd`, `:aq`, and standard builtins.
        let (_, double_space_quit) =
            restricted_state.complete_candidates(":quit  ", ":quit  ".len());
        assert!(double_space_quit.is_empty());
        let (_, bad_boundary) = restricted_state.complete_candidates(":loadfoo", ":loadfoo".len());
        assert!(bad_boundary.is_empty());
        let (doc_start, doc_cmd) =
            restricted_state.complete_candidates(":doc :lo", ":doc :lo".len());
        assert_eq!(doc_start, 5);
        assert!(doc_cmd.iter().any(|c| c.value == ":load"));
        let (_, aq_completions) = restricted_state.complete_candidates(":aq sl", ":aq sl".len());
        assert!(aq_completions.iter().any(|c| c.value == "slug"));
        let (_, aq_prefixed) = restricted_state.complete_candidates(":aq aq.sl", ":aq aq.sl".len());
        assert!(aq_prefixed.iter().any(|c| c.value == "slug"));
        let (_, std_builtins) = restricted_state.complete_candidates("sor", "sor".len());
        assert!(std_builtins.iter().any(|c| c.value == "sorted"));

        // Multiline validator: triple-quoted strings and interactive multi-statement blocks.
        assert!(repl_has_unclosed_delimiters_or_string(
            "x = \"\"\"hello\n\"world\""
        ));
        assert!(!repl_has_unclosed_delimiters_or_string(
            "x = \"\"\"hello\n\"world\"\"\"\""
        ));
        assert!(repl_needs_more_input_interactive(
            "def f(x):\n    y = x + 1"
        ));
        assert!(!repl_needs_more_input_interactive(
            "def f(x):\n    y = x + 1\n    return y\n\n"
        ));
    }

    #[test]
    fn cli_flag_helpers_handle_typos_aliases_and_end_of_options() {
        assert_eq!(suggest_similar_flag("--slrup").as_deref(), Some("--slurp"));
        assert!(!has_end_of_options_marker(&[
            OsString::from("aq"),
            OsString::from("--arg"),
            OsString::from("x"),
            OsString::from("--"),
            OsString::from("--bogus"),
        ]));
        assert!(has_end_of_options_marker(&[
            OsString::from("aq"),
            OsString::from("--"),
            OsString::from("-1"),
        ]));
        assert_eq!(parse_format_fast("yml", false), Some(Format::Yaml));
        assert_eq!(parse_format_fast("ndjson", false), Some(Format::Jsonl));
        assert_eq!(
            split_shell_like_words(r"--arg x C:\tmp\foo").expect("words should parse"),
            vec!["--arg", "x", "C:tmpfoo"]
        );
    }
}
