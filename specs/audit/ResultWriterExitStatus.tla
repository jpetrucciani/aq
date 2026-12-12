----------------------- MODULE ResultWriterExitStatus -----------------------
\* Models `ResultWriter` (`src/app.rs:2925-3099`) and compares:
\*   1) Serial evaluation (`evaluate_inputs`, `src/app.rs:2655-2732`)
\*   2) 2-chunk parallel evaluation + `into_chunk()` + `append_chunk()`
\*      (`src/app.rs:2967-2998`)
\*   3) Collected format (`Format::Toml` / `Format::Table`) early return at
\*      `src/app.rs:3024-3027` skipping `self.wrote_any = true`.

EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    NumInputs,                \* e.g. 3 inputs in the stream
    CheckCollectedWroteAny,   \* TRUE models actual src/app.rs:3024-3027 for Toml/Table
    BrokenChunkMerge          \* TRUE mutation: overwrite last_status even when chunk wrote nothing

\* Possible outcome of evaluating one input record:
\*   "truthy" -> emits 1 truthy value (exit 0)
\*   "falsy"  -> emits 1 false/null value (exit 1)
\*   "empty"  -> emits 0 values, succeeds
\*   "error"  -> runtime query error (reported, continues; sets last_input_failed = true)
Outcomes == {"truthy", "falsy", "empty", "error"}

VARIABLES
    stream,           \* fixed chosen sequence of NumInputs outcomes
    splitAt,          \* 0..NumInputs: chunk1 = 1..splitAt, chunk2 = splitAt+1..NumInputs
    format,           \* "json" | "toml"
    step,             \* "choose" | "done"
    \* Serial ResultWriter state:
    sWroteAny,
    sLastStatus,
    sLastInputFailed,
    sOutputCount,
    \* Parallel merged ResultWriter state (for json):
    pWroteAny,
    pLastStatus,
    pLastInputFailed

vars == <<stream, splitAt, format, step,
          sWroteAny, sLastStatus, sLastInputFailed, sOutputCount,
          pWroteAny, pLastStatus, pLastInputFailed>>

\* Pure fold of a writer over a slice `seq` of outcomes matching src/app.rs:2722-2729, 3001-3063
RECURSIVE FoldWriter(_, _, _, _, _, _)
FoldWriter(seq, idx, fmt, wroteAny, lastStatus, lastFailed) ==
    IF idx > Len(seq) THEN
        [wroteAny |-> wroteAny, lastStatus |-> lastStatus, lastFailed |-> lastFailed]
    ELSE
        LET ev == seq[idx] IN
        IF ev = "truthy" THEN
            \* src/app.rs:3020-3027, 3063: Toml/Table returns early before `wrote_any = true`
            LET nextWrote == IF fmt = "toml" /\ CheckCollectedWroteAny THEN wroteAny ELSE TRUE IN
            FoldWriter(seq, idx + 1, fmt, nextWrote, 0, "false")
        ELSE IF ev = "falsy" THEN
            LET nextWrote == IF fmt = "toml" /\ CheckCollectedWroteAny THEN wroteAny ELSE TRUE IN
            FoldWriter(seq, idx + 1, fmt, nextWrote, 1, "false")
        ELSE IF ev = "empty" THEN
            FoldWriter(seq, idx + 1, fmt, wroteAny, lastStatus, "false")
        ELSE \* "error"
            FoldWriter(seq, idx + 1, fmt, wroteAny, lastStatus, "true")

\* ResultWriter::exit_status() (src/app.rs:3076-3084) with -e (--exit-status)
ExitCode(lastStatus, lastFailed) ==
    IF lastFailed = "true" THEN 5 ELSE lastStatus

\* Count how many outputs were emitted
CountOutputs(seq) ==
    Cardinality({i \in 1..Len(seq) : seq[i] \in {"truthy", "falsy"}})

\* ResultWriter::into_chunk() + append_chunk() (src/app.rs:2967-2984)
MergeChunks(c1, c2) ==
    LET \* Chunk 1 into fresh writer (wroteAny=FALSE, lastStatus=4, lastFailed="none")
        m1Status == IF c1.wroteAny \/ BrokenChunkMerge THEN c1.lastStatus ELSE 4
        m1Wrote  == c1.wroteAny
        m1Failed == IF c1.lastFailed # "none" THEN c1.lastFailed ELSE "none"
        \* Chunk 2 appended after Chunk 1
        m2Status == IF c2.wroteAny \/ BrokenChunkMerge THEN c2.lastStatus ELSE m1Status
        m2Wrote  == m1Wrote \/ c2.wroteAny
        m2Failed == IF c2.lastFailed # "none" THEN c2.lastFailed ELSE m1Failed
    IN [wroteAny |-> m2Wrote, lastStatus |-> m2Status, lastFailed |-> m2Failed]

TypeOK ==
    /\ step \in {"choose", "done"}
    /\ format \in {"json", "toml"}
    /\ splitAt \in 0..NumInputs
    /\ sWroteAny \in BOOLEAN
    /\ sLastStatus \in {0, 1, 4}
    /\ sLastInputFailed \in {"none", "false", "true"}
    /\ pWroteAny \in BOOLEAN
    /\ pLastStatus \in {0, 1, 4}
    /\ pLastInputFailed \in {"none", "false", "true"}

Init ==
    /\ stream = <<>>
    /\ splitAt = 0
    /\ format = "json"
    /\ step = "choose"
    /\ sWroteAny = FALSE
    /\ sLastStatus = 4
    /\ sLastInputFailed = "none"
    /\ sOutputCount = 0
    /\ pWroteAny = FALSE
    /\ pLastStatus = 4
    /\ pLastInputFailed = "none"

\* Exhaustively test EVERY sequence of length NumInputs, EVERY split point, and BOTH formats
RunAll ==
    /\ step = "choose"
    /\ \E seq \in [1..NumInputs -> Outcomes], k \in 0..NumInputs, fmt \in {"json", "toml"} :
        LET ser == FoldWriter(seq, 1, fmt, FALSE, 4, "none")
            c1  == FoldWriter(SubSeq(seq, 1, k), 1, "json", FALSE, 4, "none")
            c2  == FoldWriter(SubSeq(seq, k + 1, NumInputs), 1, "json", FALSE, 4, "none")
            par == MergeChunks(c1, c2)
        IN
        /\ stream' = seq
        /\ splitAt' = k
        /\ format' = fmt
        /\ step' = "done"
        /\ sWroteAny' = ser.wroteAny
        /\ sLastStatus' = ser.lastStatus
        /\ sLastInputFailed' = ser.lastFailed
        /\ sOutputCount' = CountOutputs(seq)
        /\ pWroteAny' = par.wroteAny
        /\ pLastStatus' = par.lastStatus
        /\ pLastInputFailed' = par.lastFailed

Done ==
    /\ step = "done"
    /\ UNCHANGED vars

Next == RunAll \/ Done
Spec == Init /\ [][Next]_vars

\* ---- Invariants ----

\* For JSON, parallel chunk merge ALWAYS produces the exact same exit code & wrote_any as serial
ParallelMatchesSerial ==
    (step = "done" /\ format = "json") =>
        /\ ExitCode(pLastStatus, pLastInputFailed) = ExitCode(sLastStatus, sLastInputFailed)
        /\ pWroteAny = sWroteAny

\* wrote_any must match whether at least one output value was produced
WroteAnyMatchesOutputs ==
    (step = "done") => (sWroteAny = (sOutputCount > 0))

\* jq -e exit status matches specification:
\* - 5 if last input errored
\* - 4 if no output was produced
\* - 0 if last output was truthy, 1 if last output was falsy
ExitCodeMatchesJqSpec ==
    (step = "done") =>
        LET code == ExitCode(sLastStatus, sLastInputFailed) IN
        IF stream[NumInputs] = "error" THEN code = 5
        ELSE IF sOutputCount = 0 THEN code = 4
        ELSE TRUE

=============================================================================
