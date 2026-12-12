------------------------ MODULE CowRetainLifecycle ------------------------
\* Models two Arc-refcount lifecycle mechanisms in `aq`:
\*   1) `retain_until_exit(&value)` (`src/app.rs:2610-2614, 2666-2668`) vs
\*      `Arc::make_mut` during in-place query mutation (`.a = 1`, `del(...)`).
\*   2) Concurrent `ValueVec::drop` / `ValueMap::drop` (`src/value.rs:425-439`)
\*      with `owns_deep_storage` checking `Arc::strong_count == 1` (`src/value.rs:1158-1180`)
\*      across two threads dropping a shared deep container.

EXTENDS Naturals

CONSTANTS
    RetainBeforeEval,     \* TRUE = current src/app.rs:2666-2668; FALSE = retain only after eval
    UseStrongCountGuard   \* TRUE = current src/value.rs:1160,1172; FALSE = unconditional iterative drop

VARIABLES
    \* Part 1: CoW mutation lifecycle on a >=1 MiB unique input container
    cowPhase,             \* "parsed" | "retained" | "mutated" | "done"
    inputRc,              \* Arc strong_count of input container (1..3)
    deepClonedOnMutate,   \* BOOLEAN: Arc::make_mut had to deep-clone because inputRc > 1
    \* Part 2: Two threads dropping a shared deep ValueVec (depth > 2)
    dropRc,               \* Arc strong_count of shared deep child (0..2)
    t1State,              \* "hold" | "checked_skip" | "checked_iter" | "dropped"
    t2State,              \* "hold" | "checked_skip" | "checked_iter" | "dropped"
    recursiveDropOccurred \* BOOLEAN: last dropper fell back to recursive Vec::drop!

vars == <<cowPhase, inputRc, deepClonedOnMutate,
          dropRc, t1State, t2State, recursiveDropOccurred>>

TypeOK ==
    /\ cowPhase \in {"parsed", "retained", "mutated", "done"}
    /\ inputRc \in 1..3
    /\ deepClonedOnMutate \in BOOLEAN
    /\ dropRc \in 0..2
    /\ t1State \in {"hold", "checked_skip", "checked_iter", "dropped"}
    /\ t2State \in {"hold", "checked_skip", "checked_iter", "dropped"}
    /\ recursiveDropOccurred \in BOOLEAN

Init ==
    /\ cowPhase = "parsed"
    /\ inputRc = 1
    /\ deepClonedOnMutate = FALSE
    /\ dropRc = 2
    /\ t1State = "hold"
    /\ t2State = "hold"
    /\ recursiveDropOccurred = FALSE

\* ---- Part 1: retain_until_exit + Arc::make_mut ----

\* Current code calls retain_until_exit(&value) right after parsing (src/app.rs:2666-2668)
RetainBefore ==
    /\ RetainBeforeEval
    /\ cowPhase = "parsed"
    /\ inputRc' = inputRc + 1   \* mem::forget(Arc::clone) bumps rc 1 -> 2!
    /\ cowPhase' = "retained"
    /\ UNCHANGED <<deepClonedOnMutate, dropRc, t1State, t2State, recursiveDropOccurred>>

\* Query mutates the input uniquely via Arc::make_mut (e.g. `.a = 1`, `del(.x)`, `+=`)
MutateInput ==
    /\ ((RetainBeforeEval /\ cowPhase = "retained") \/ (~RetainBeforeEval /\ cowPhase = "parsed"))
    /\ deepClonedOnMutate' = (inputRc > 1)
    /\ cowPhase' = "mutated"
    /\ UNCHANGED <<inputRc, dropRc, t1State, t2State, recursiveDropOccurred>>

\* Fixed code: retain only after evaluation finishes (if result >= 1 MiB)
FinishCow ==
    /\ cowPhase = "mutated"
    /\ inputRc' = IF ~RetainBeforeEval THEN inputRc + 1 ELSE inputRc
    /\ cowPhase' = "done"
    /\ UNCHANGED <<deepClonedOnMutate, dropRc, t1State, t2State, recursiveDropOccurred>>

\* ---- Part 2: Concurrent owns_deep_storage() TOCTOU in ValueVec::drop ----

\* Thread 1 checks owns_deep_storage() (`Arc::strong_count(values) == 1`) (src/value.rs:427, 1172)
T1Check ==
    /\ t1State = "hold"
    /\ IF UseStrongCountGuard
       THEN t1State' = IF dropRc = 1 THEN "checked_iter" ELSE "checked_skip"
       ELSE t1State' = "checked_iter"
    /\ UNCHANGED <<cowPhase, inputRc, deepClonedOnMutate, dropRc, t2State, recursiveDropOccurred>>

\* Thread 2 checks owns_deep_storage()
T2Check ==
    /\ t2State = "hold"
    /\ IF UseStrongCountGuard
       THEN t2State' = IF dropRc = 1 THEN "checked_iter" ELSE "checked_skip"
       ELSE t2State' = "checked_iter"
    /\ UNCHANGED <<cowPhase, inputRc, deepClonedOnMutate, dropRc, t1State, recursiveDropOccurred>>

\* Thread 1 decrements Arc strong_count (either inside drop_iteratively or recursive Vec::drop)
T1Drop ==
    /\ t1State \in {"checked_skip", "checked_iter"}
    /\ dropRc > 0
    /\ LET wasLast == (dropRc = 1) IN
       /\ dropRc' = dropRc - 1
       /\ recursiveDropOccurred' = (recursiveDropOccurred \/ (wasLast /\ t1State = "checked_skip"))
       /\ t1State' = "dropped"
       /\ UNCHANGED <<cowPhase, inputRc, deepClonedOnMutate, t2State>>

\* Thread 2 decrements Arc strong_count
T2Drop ==
    /\ t2State \in {"checked_skip", "checked_iter"}
    /\ dropRc > 0
    /\ LET wasLast == (dropRc = 1) IN
       /\ dropRc' = dropRc - 1
       /\ recursiveDropOccurred' = (recursiveDropOccurred \/ (wasLast /\ t2State = "checked_skip"))
       /\ t2State' = "dropped"
       /\ UNCHANGED <<cowPhase, inputRc, deepClonedOnMutate, t1State>>

Done ==
    /\ cowPhase = "done"
    /\ t1State = "dropped"
    /\ t2State = "dropped"
    /\ UNCHANGED vars

Next ==
    \/ RetainBefore
    \/ MutateInput
    \/ FinishCow
    \/ T1Check
    \/ T2Check
    \/ T1Drop
    \/ T2Drop
    \/ Done

Spec == Init /\ [][Next]_vars

\* ---- Safety Invariants ----

\* Mutating a uniquely-owned input container must NOT trigger a full deep clone
NoUnnecessaryCloneOnUniqueMutate == ~deepClonedOnMutate

\* The thread that drops the final reference of a deep container must ALWAYS drop iteratively
LastDropperUsesIterativeDrop == ~recursiveDropOccurred

=============================================================================
