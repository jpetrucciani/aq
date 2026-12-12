-------------------------- MODULE QueryControlFlow --------------------------
\* Models `stream_guarded()` (`src/query.rs:2835-2851`), `try`/`catch`
\* (`src/query.rs:3136-3170`), `label`/`break` (`src/query.rs:3171-3199`),
\* and `AqError::is_uncatchable()` (`src/error.rs:70-72`).
\*
\* Pipeline modeled:
\*   label $L1 | (try (body) catch "caught") | downstream
\*
\* Where `body` emits values or raises one of:
\*   "none" | "query_err" | "break_L1" | "break_L2" | "halt"
\* And `downstream` (receiving each emitted value from `try`) either accepts
\* or raises one of:
\*   "none" | "downstream_err" | "break_L1" | "halt"

EXTENDS Naturals

CONSTANTS
    UseStreamGuarded,    \* TRUE = actual src/query.rs:2835-2851; FALSE = naive unguarded emit
    UncatchableCheck     \* TRUE = actual src/error.rs:70-72; FALSE = try catches BreakLabel & Halt

BodyEvents == {"ok", "query_err", "break_L1", "break_L2", "halt"}
DownEvents == {"ok", "downstream_err", "break_L1", "halt"}
Results    == {"pending", "ok", "caught", "query_err", "downstream_err",
               "break_L1", "break_L2", "halt"}

VARIABLES
    step,              \* "init" | "in_body" | "in_downstream" | "after_try" | "done"
    bodyOutcome,       \* chosen event from BodyEvents
    downOutcome,       \* chosen event from DownEvents
    downstreamSaved,   \* "none" | DownEvents (models `let mut downstream = None` in stream_guarded)
    bodyErr,           \* error returned by body (or conflated downstream error if ~UseStreamGuarded)
    tryCaught,         \* BOOLEAN: whether inner `try/catch` caught an error
    topResult          \* final result leaving `label $L1 | ...`

vars == <<step, bodyOutcome, downOutcome, downstreamSaved, bodyErr, tryCaught, topResult>>

TypeOK ==
    /\ step \in {"init", "in_body", "in_downstream", "after_try", "done"}
    /\ bodyOutcome \in BodyEvents
    /\ downOutcome \in DownEvents
    /\ downstreamSaved \in DownEvents \cup {"none"}
    /\ bodyErr \in Results
    /\ tryCaught \in BOOLEAN
    /\ topResult \in Results

Init ==
    /\ step = "init"
    /\ bodyOutcome = "ok"
    /\ downOutcome = "ok"
    /\ downstreamSaved = "none"
    /\ bodyErr = "pending"
    /\ tryCaught = FALSE
    /\ topResult = "pending"

\* Choose non-deterministically any combination of body behavior & downstream behavior
Start ==
    /\ step = "init"
    /\ \E b \in BodyEvents, d \in DownEvents :
        /\ bodyOutcome' = b
        /\ downOutcome' = d
        /\ step' = "in_body"
        /\ UNCHANGED <<downstreamSaved, bodyErr, tryCaught, topResult>>

\* Body either emits a value to downstream (when b = "ok") or fails before/after emitting
RunBody ==
    /\ step = "in_body"
    /\ IF bodyOutcome = "ok"
       THEN /\ step' = "in_downstream"
            /\ UNCHANGED <<bodyOutcome, downOutcome, downstreamSaved, bodyErr, tryCaught, topResult>>
       ELSE /\ bodyErr' = bodyOutcome
            /\ step' = "after_try"
            /\ UNCHANGED <<bodyOutcome, downOutcome, downstreamSaved, tryCaught, topResult>>

\* Downstream sink runs on the value emitted by `body` (src/query.rs:2840-2846)
RunDownstream ==
    /\ step = "in_downstream"
    /\ IF downOutcome = "ok"
       THEN /\ bodyErr' = "ok"
            /\ downstreamSaved' = "none"
            /\ step' = "after_try"
       ELSE IF UseStreamGuarded
       THEN \* stream_guarded saves downstream error and returns Ok(Flow::Stop) to body
            /\ downstreamSaved' = downOutcome
            /\ bodyErr' = "ok"
            /\ step' = "after_try"
       ELSE \* WITHOUT stream_guarded: downstream error leaks as body Err into `try`!
            /\ downstreamSaved' = "none"
            /\ bodyErr' = downOutcome
            /\ step' = "after_try"
    /\ UNCHANGED <<bodyOutcome, downOutcome, tryCaught, topResult>>

\* `stream_guarded` returns outer Err(downstream) bypassing `try`, else `try` inspects bodyErr,
\* then outer `label $L1` intercepts only `break_L1`.
ResolveTryAndLabel ==
    /\ step = "after_try"
    /\ LET afterTry ==
            IF downstreamSaved # "none" THEN
                \* Outer Err from stream_guarded bypasses inner `try` completely
                [res |-> downstreamSaved, caught |-> FALSE]
            ELSE IF bodyErr = "ok" THEN
                [res |-> "ok", caught |-> FALSE]
            ELSE IF UncatchableCheck /\ bodyErr \in {"break_L1", "break_L2", "halt"} THEN
                \* AqError::is_uncatchable() passes BreakLabel & Halt straight through try
                [res |-> bodyErr, caught |-> FALSE]
            ELSE
                \* Catchable error handled by catch handler
                [res |-> "caught", caught |-> TRUE]
       IN
       LET afterLabel ==
            IF afterTry.res = "break_L1" THEN "ok" ELSE afterTry.res
       IN
       /\ tryCaught' = afterTry.caught
       /\ topResult' = afterLabel
       /\ step' = "done"
       /\ UNCHANGED <<bodyOutcome, downOutcome, downstreamSaved, bodyErr>>

Done ==
    /\ step = "done"
    /\ UNCHANGED vars

Next == Start \/ RunBody \/ RunDownstream \/ ResolveTryAndLabel \/ Done
Spec == Init /\ [][Next]_vars

\* ---- Safety Invariants ----

\* Downstream errors/breaks/halts must NEVER be caught by an inner `try`
DownstreamNeverCaughtByInnerTry ==
    (step = "done" /\ bodyOutcome = "ok" /\ downOutcome # "ok") => ~tryCaught

\* Uncatchable errors (`BreakLabel`, `Halt`) must NEVER be caught by `try`
UncatchableNeverCaughtByTry ==
    (step = "done" /\ bodyOutcome \in {"break_L1", "break_L2", "halt"}) => ~tryCaught

\* `halt` from either body or downstream ALWAYS reaches topResult = "halt"
HaltAlwaysReachesTop ==
    (step = "done" /\ (bodyOutcome = "halt" \/ (bodyOutcome = "ok" /\ downOutcome = "halt")))
        => (topResult = "halt")

\* `label $L1` catches ONLY `break_L1` (turns it into "ok"); `break_L2` must escape untouched
LabelCatchesOnlyOwnBreak ==
    /\ (step = "done" /\ (bodyOutcome = "break_L1" \/ (bodyOutcome = "ok" /\ downOutcome = "break_L1")))
        => (topResult = "ok")
    /\ (step = "done" /\ bodyOutcome = "break_L2")
        => (topResult = "break_L2")

\* Normal query error in body IS caught by `try/catch`
NormalBodyErrorCaught ==
    (step = "done" /\ bodyOutcome = "query_err") => (tryCaught /\ topResult = "caught")

=============================================================================
