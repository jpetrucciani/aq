--------------------------- MODULE InPlaceRewrite ---------------------------
\* Models multi-file atomic in-place rewriting:
\*   run_query_in_place()  (src/app.rs:2477-2498)
\*   stage_rewrite()       (src/app.rs:2540-2558)
\*   StagedWrite::new()    (src/inplace.rs:27-53)
\*   StagedWrite::commit() (src/inplace.rs:55-60)
\*   StagedWrite::drop()   (src/inplace.rs:63-69)
\*   commit_rewrites()     (src/app.rs:2533-2538)

EXTENDS Naturals

CONSTANTS
    NumFiles,          \* e.g. 2 (files indexed 1..NumFiles)
    AllowStageFail,    \* TRUE: eval/write/fsync can fail on any file during staging
    AllowCommitFail,   \* TRUE: fs::rename or sync_parent_directory can fail during commit
    DropCleanup        \* TRUE: StagedWrite::drop removes uncommitted temp files

VARIABLES
    disk,              \* [1..NumFiles -> {"v0", "v1"}]
    tempExists,        \* [1..NumFiles -> BOOLEAN]
    stagedStatus,      \* [1..NumFiles -> {"none", "temp_created", "staged", "committed"}]
    cursor,            \* 1..(NumFiles + 1)
    phase,             \* "staging" | "committing" | "rolling_back" | "done_ok" | "done_err"
    stageFailed        \* BOOLEAN: whether failure happened during staging (vs committing)

vars == <<disk, tempExists, stagedStatus, cursor, phase, stageFailed>>

FileRange == 1..NumFiles

TypeOK ==
    /\ disk \in [FileRange -> {"v0", "v1"}]
    /\ tempExists \in [FileRange -> BOOLEAN]
    /\ stagedStatus \in [FileRange -> {"none", "temp_created", "staged", "committed"}]
    /\ cursor \in 1..(NumFiles + 1)
    /\ phase \in {"staging", "committing", "rolling_back", "done_ok", "done_err"}
    /\ stageFailed \in BOOLEAN

Init ==
    /\ disk = [f \in FileRange |-> "v0"]
    /\ tempExists = [f \in FileRange |-> FALSE]
    /\ stagedStatus = [f \in FileRange |-> "none"]
    /\ cursor = 1
    /\ phase = "staging"
    /\ stageFailed = FALSE

\* StagedWrite::new opens O_CREAT|O_EXCL temp file (src/inplace.rs:35-44)
CreateTemp ==
    /\ phase = "staging"
    /\ cursor <= NumFiles
    /\ stagedStatus[cursor] = "none"
    /\ tempExists' = [tempExists EXCEPT ![cursor] = TRUE]
    /\ stagedStatus' = [stagedStatus EXCEPT ![cursor] = "temp_created"]
    /\ UNCHANGED <<disk, cursor, phase, stageFailed>>

\* StagedWrite::new writes & fsyncs temp file, pushes into staged Vec (src/inplace.rs:47-52)
FinishStageFile ==
    /\ phase = "staging"
    /\ cursor <= NumFiles
    /\ stagedStatus[cursor] = "temp_created"
    /\ stagedStatus' = [stagedStatus EXCEPT ![cursor] = "staged"]
    /\ IF cursor = NumFiles
       THEN /\ phase' = "committing"
            /\ cursor' = 1
       ELSE /\ phase' = "staging"
            /\ cursor' = cursor + 1
    /\ UNCHANGED <<disk, tempExists, stageFailed>>

\* Failure during eval/render/write_all/sync_all on `cursor` -> unwinds `staged` Vec
FailStageFile ==
    /\ AllowStageFail
    /\ phase = "staging"
    /\ cursor <= NumFiles
    /\ phase' = "rolling_back"
    /\ stageFailed' = TRUE
    /\ UNCHANGED <<disk, tempExists, stagedStatus, cursor>>

\* StagedWrite::commit renames temp -> target and sets committed = TRUE (src/inplace.rs:55-60)
CommitFileOk ==
    /\ phase = "committing"
    /\ cursor <= NumFiles
    /\ stagedStatus[cursor] = "staged"
    /\ disk' = [disk EXCEPT ![cursor] = "v1"]
    /\ tempExists' = [tempExists EXCEPT ![cursor] = FALSE]
    /\ stagedStatus' = [stagedStatus EXCEPT ![cursor] = "committed"]
    /\ IF cursor = NumFiles
       THEN /\ phase' = "done_ok"
            /\ cursor' = NumFiles + 1
       ELSE /\ phase' = "committing"
            /\ cursor' = cursor + 1
    /\ UNCHANGED stageFailed

\* Failure in fs::rename (before target replaced) -> drops remaining StagedWrites
FailCommitRename ==
    /\ AllowCommitFail
    /\ phase = "committing"
    /\ cursor <= NumFiles
    /\ stagedStatus[cursor] = "staged"
    /\ phase' = "rolling_back"
    /\ UNCHANGED <<disk, tempExists, stagedStatus, cursor, stageFailed>>

\* Failure in sync_parent_directory AFTER fs::rename succeeded (src/inplace.rs:56-59)
FailCommitDirSync ==
    /\ AllowCommitFail
    /\ phase = "committing"
    /\ cursor <= NumFiles
    /\ stagedStatus[cursor] = "staged"
    /\ disk' = [disk EXCEPT ![cursor] = "v1"]
    /\ tempExists' = [tempExists EXCEPT ![cursor] = FALSE]
    /\ stagedStatus' = [stagedStatus EXCEPT ![cursor] = "committed"]
    /\ phase' = "rolling_back"
    /\ UNCHANGED <<cursor, stageFailed>>

\* Rust Drop of remaining uncommitted StagedWrites (src/inplace.rs:63-69)
DropUncommitted ==
    /\ phase = "rolling_back"
    /\ IF DropCleanup
       THEN /\ tempExists' = [f \in FileRange |->
                    IF stagedStatus[f] \in {"temp_created", "staged"}
                    THEN FALSE
                    ELSE tempExists[f]]
            /\ phase' = "done_err"
       ELSE /\ tempExists' = tempExists
            /\ phase' = "done_err"
    /\ UNCHANGED <<disk, stagedStatus, cursor, stageFailed>>

Terminated ==
    /\ phase \in {"done_ok", "done_err"}
    /\ UNCHANGED vars

Next ==
    \/ CreateTemp
    \/ FinishStageFile
    \/ FailStageFile
    \/ CommitFileOk
    \/ FailCommitRename
    \/ FailCommitDirSync
    \/ DropUncommitted
    \/ Terminated

Fairness ==
    /\ WF_vars(CreateTemp)
    /\ WF_vars(FinishStageFile)
    /\ WF_vars(CommitFileOk)
    /\ WF_vars(DropUncommitted)

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---- Safety Invariants ----

\* After clean exit (Ok or Err), no orphan temp files remain on disk
NoTempLeaksAtExit ==
    (phase \in {"done_ok", "done_err"}) => \A f \in FileRange : ~tempExists[f]

\* If staging fails on ANY file, ALL target files remain untouched at "v0"
StageFailurePreservesAllTargets ==
    (phase = "done_err" /\ stageFailed) => \A f \in FileRange : disk[f] = "v0"

\* All-or-nothing multi-file atomicity at exit: either all files are v1 or all are v0
AllOrNothingAtExit ==
    (phase \in {"done_ok", "done_err"}) =>
        (\A f \in FileRange : disk[f] = "v1") \/ (\A f \in FileRange : disk[f] = "v0")

\* ---- Liveness ----

EventuallyFinished == <>(phase \in {"done_ok", "done_err"})

=============================================================================
