--------------------------- MODULE ParallelJsonl ---------------------------
\* Models `ChunkQueue` + `evaluate_inputs_parallel` + `ResultWriter::append_chunk`
\* in `src/app.rs:2792-2921`.
\*
\* Actions map to code:
\*   TakeChunk(w)    -> ChunkQueue::take() (src/app.rs:2812-2826)
\*   FinishChunk(w)  -> evaluate_chunk() + sender.send() (src/app.rs:2874, 2906-2921)
\*   WorkerPanic(w)  -> panic during evaluate_chunk() (src/app.rs:2874)
\*   WorkerExit(w)   -> loop exits when queue.take() returns None (src/app.rs:2873)
\*   RecvChunk       -> receiver.recv() + finished.insert() (src/app.rs:2890-2893)
\*   WriteNextChunk  -> output.append_chunk() + chunk.result? + queue.mark_written() (src/app.rs:2895-2897)
\*   RecvClosed      -> receiver.recv() returns Err (all senders dropped) (src/app.rs:2890-2892)

EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Workers,           \* e.g. {w1, w2}
    NumChunks,         \* e.g. 4 (chunks indexed 1..NumChunks)
    Window,            \* backpressure window (e.g. 2)
    FailChunk,         \* 0 = no chunk fails, or 1..NumChunks = chunk that returns Err
    AllowWorkerPanic,  \* TRUE models panic unwinding in debug/test/lib builds
    PanicGuard,        \* TRUE models RAII guard calling queue.stop() on panic
    SkipReorder        \* TRUE = mutation that emits in arrival order (breaks InOrderOutput)

VARIABLES
    nextToTake,        \* ChunkQueueState.next (1..NumChunks+1)
    written,           \* ChunkQueueState.written (0..NumChunks)
    stopped,           \* ChunkQueueState.stopped (BOOLEAN)
    workerState,       \* [Workers -> {"idle", "working", "done", "panicked"}]
    workerChunk,       \* [Workers -> 0..NumChunks]
    inFlight,          \* set of chunk indices sent to mpsc channel, not yet recv'd
    finished,          \* set of chunk indices in coordinator's BTreeMap
    coordNext,         \* coordinator's `next` loop index (1..NumChunks+1)
    coordState,        \* "running" | "done_ok" | "done_err" | "done_worker_abort"
    emitted,           \* sequence of chunk indices written to stdout
    reportedFailChunk  \* 0 or the chunk index whose Err stopped the coordinator

vars == <<nextToTake, written, stopped, workerState, workerChunk, inFlight,
          finished, coordNext, coordState, emitted, reportedFailChunk>>

ChunkRange == 1..NumChunks

TypeOK ==
    /\ nextToTake \in 1..(NumChunks + 1)
    /\ written \in 0..NumChunks
    /\ stopped \in BOOLEAN
    /\ workerState \in [Workers -> {"idle", "working", "done", "panicked"}]
    /\ workerChunk \in [Workers -> 0..NumChunks]
    /\ inFlight \subseteq ChunkRange
    /\ finished \subseteq ChunkRange
    /\ coordNext \in 1..(NumChunks + 1)
    /\ coordState \in {"running", "done_ok", "done_err", "done_worker_abort"}
    /\ reportedFailChunk \in 0..NumChunks

Init ==
    /\ nextToTake = 1
    /\ written = 0
    /\ stopped = FALSE
    /\ workerState = [w \in Workers |-> "idle"]
    /\ workerChunk = [w \in Workers |-> 0]
    /\ inFlight = {}
    /\ finished = {}
    /\ coordNext = 1
    /\ coordState = "running"
    /\ emitted = <<>>
    /\ reportedFailChunk = 0

\* ChunkQueue::take() (src/app.rs:2812-2826)
TakeChunk(w) ==
    /\ workerState[w] = "idle"
    /\ ~stopped
    /\ (nextToTake - 1) < written + Window
    /\ nextToTake <= NumChunks
    /\ workerState' = [workerState EXCEPT ![w] = "working"]
    /\ workerChunk' = [workerChunk EXCEPT ![w] = nextToTake]
    /\ nextToTake' = nextToTake + 1
    /\ UNCHANGED <<written, stopped, inFlight, finished, coordNext, coordState, emitted, reportedFailChunk>>

\* Worker sees stopped = TRUE or no more chunks -> exits loop and drops its mpsc::Sender
WorkerExit(w) ==
    /\ workerState[w] = "idle"
    /\ (stopped \/ ((nextToTake - 1) < written + Window /\ nextToTake > NumChunks))
    /\ workerState' = [workerState EXCEPT ![w] = "done"]
    /\ UNCHANGED <<nextToTake, written, stopped, workerChunk, inFlight, finished, coordNext, coordState, emitted, reportedFailChunk>>

\* evaluate_chunk() completes and sends result to channel (src/app.rs:2874)
FinishChunk(w) ==
    /\ workerState[w] = "working"
    /\ IF coordState = "running"
       THEN /\ inFlight' = inFlight \cup {workerChunk[w]}
            /\ workerState' = [workerState EXCEPT ![w] = "idle"]
       ELSE /\ inFlight' = inFlight
            /\ workerState' = [workerState EXCEPT ![w] = "done"]
    /\ workerChunk' = [workerChunk EXCEPT ![w] = 0]
    /\ UNCHANGED <<nextToTake, written, stopped, finished, coordNext, coordState, emitted, reportedFailChunk>>

\* Worker panics while running evaluate_chunk() (drops its own Sender, leaves chunk unsent)
WorkerPanic(w) ==
    /\ AllowWorkerPanic
    /\ workerState[w] = "working"
    /\ workerState' = [workerState EXCEPT ![w] = "panicked"]
    /\ workerChunk' = [workerChunk EXCEPT ![w] = 0]
    /\ stopped' = IF PanicGuard THEN TRUE ELSE stopped
    /\ UNCHANGED <<nextToTake, written, inFlight, finished, coordNext, coordState, emitted, reportedFailChunk>>

\* Coordinator receives one chunk from channel into BTreeMap (src/app.rs:2890-2893)
RecvChunk ==
    /\ coordState = "running"
    /\ coordNext <= NumChunks
    /\ ~(coordNext \in finished)
    /\ \E c \in inFlight :
        /\ inFlight' = inFlight \ {c}
        /\ IF SkipReorder
           THEN /\ emitted' = Append(emitted, c)
                /\ finished' = finished
                /\ coordNext' = coordNext + 1
                /\ written' = written + 1
                /\ IF coordNext' > NumChunks
                   THEN /\ coordState' = "done_ok"
                        /\ stopped' = TRUE
                   ELSE /\ coordState' = coordState
                        /\ stopped' = stopped
                /\ reportedFailChunk' = reportedFailChunk
           ELSE /\ finished' = finished \cup {c}
                /\ UNCHANGED <<emitted, coordNext, written, coordState, stopped, reportedFailChunk>>
    /\ UNCHANGED <<nextToTake, workerState, workerChunk>>

\* Coordinator pops `coordNext` from BTreeMap, writes output, checks chunk.result?, calls mark_written()
WriteNextChunk ==
    /\ ~SkipReorder
    /\ coordState = "running"
    /\ coordNext <= NumChunks
    /\ coordNext \in finished
    /\ finished' = finished \ {coordNext}
    /\ emitted' = Append(emitted, coordNext)
    /\ IF coordNext = FailChunk
       THEN /\ coordState' = "done_err"
            /\ stopped' = TRUE
            /\ reportedFailChunk' = coordNext
            /\ coordNext' = coordNext + 1
            /\ written' = written
       ELSE /\ written' = written + 1
            /\ coordNext' = coordNext + 1
            /\ IF coordNext' > NumChunks
               THEN /\ coordState' = "done_ok"
                    /\ stopped' = TRUE
               ELSE /\ coordState' = "running"
                    /\ stopped' = stopped
            /\ reportedFailChunk' = reportedFailChunk
    /\ UNCHANGED <<nextToTake, workerState, workerChunk, inFlight>>

\* Coordinator sees channel closed (all workers exited/panicked and inFlight empty)
RecvClosed ==
    /\ coordState = "running"
    /\ coordNext <= NumChunks
    /\ ~(coordNext \in finished)
    /\ inFlight = {}
    /\ \A w \in Workers : workerState[w] \in {"done", "panicked"}
    /\ coordState' = "done_worker_abort"
    /\ stopped' = TRUE
    /\ UNCHANGED <<nextToTake, written, workerState, workerChunk, inFlight, finished, coordNext, emitted, reportedFailChunk>>

\* Terminal stutter once coordinator and all workers have finished
Terminated ==
    /\ coordState # "running"
    /\ \A w \in Workers : workerState[w] \in {"done", "panicked"}
    /\ UNCHANGED vars

Next ==
    \/ \E w \in Workers : TakeChunk(w) \/ FinishChunk(w) \/ WorkerExit(w) \/ WorkerPanic(w)
    \/ RecvChunk
    \/ WriteNextChunk
    \/ RecvClosed
    \/ Terminated

Fairness ==
    /\ \A w \in Workers :
        /\ WF_vars(TakeChunk(w))
        /\ WF_vars(FinishChunk(w))
        /\ WF_vars(WorkerExit(w))
    /\ WF_vars(RecvChunk)
    /\ WF_vars(WriteNextChunk)
    /\ WF_vars(RecvClosed)

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---- Safety Invariants ----

\* Backpressure window is never exceeded: chunks taken minus chunks written <= Window
BoundedInFlight ==
    (nextToTake - 1) - written <= Window

\* Output is strictly sequential 1, 2, ..., Len(emitted) with no skips or reorders
InOrderOutput ==
    \A i \in 1..Len(emitted) : emitted[i] = i

\* No chunk after FailChunk is ever emitted to stdout
NoOutputAfterFailure ==
    FailChunk = 0 \/ \A i \in 1..Len(emitted) : emitted[i] <= FailChunk

\* If the coordinator stops on an error, it must be FailChunk (the earliest failing chunk)
ErrorMatchesEarliestFailure ==
    (coordState = "done_err") => (reportedFailChunk = FailChunk /\ FailChunk > 0)

\* On clean completion without worker panic, every chunk up to FailChunk (or NumChunks) was emitted
CompleteOnOk ==
    (coordState = "done_ok") => (Len(emitted) = NumChunks /\ FailChunk = 0)

\* ---- Liveness Property ----

EventuallyTerminates ==
    <>(coordState # "running" /\ \A w \in Workers : workerState[w] \in {"done", "panicked"})

=============================================================================
