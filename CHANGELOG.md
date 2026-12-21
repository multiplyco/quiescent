# Changelog

## 0.11.7 - 2026-12-21

- Update Conc to 0.1.4 to fix a memory leak on Clojure and ClojureScript. Repeatedly chaining from a cached task
  could keep every completed reader alive for as long as the source remained cached. The same fix releases
  finished children of long-running tasks and removed entries in gate queues.
- Fix a JVM race in Conc that could make a task or gate see an empty queue while a live entry was available.

## 0.11.6 - 2026-10-30

- Update Pathling to 1.0.0, including traversal and replacement fixes on Clojure and ClojureScript.

- Preserve the originating error when exceptional settlement cancels other tasks, including subsequent cancellation
  cascades. Cancellation remains a control signal: `cancelled?` stays true, execution is stopped, and `catch` and
  `handle` still skip cancelled tasks. The original error is available through `get-ex`, `finally`, and deref.
  Explicit cancellation and cleanup after success still generate cancellation errors. Failure and cancellation
  continue to race under the existing first-settlement-wins rule; this does not prioritize failure over cancellation.

## 0.11.5 - 2026-10-01

- Fix by-name class lookups on executor threads returning a stale version of a redefined `deftype` or `defrecord`.
  The context classloader was a long-lived `DynamicClassLoader` (since 0.8.1), and `RT/classForName` consults
  Clojure's newest-version class cache only for loaders that aren't one; otherwise the JVM answers with the first
  version that loader ever returned. Threads that inherit the loader kept the stale class indefinitely, e.g. Rama's
  threads when a cluster is created on an executor thread, which resolve deserialized types by name. The context
  loader is now `TaskClassLoader`, which isn't a `DynamicClassLoader`. `RT/classForName` and `loadClass` through it
  return the newest version, and it still resolves `clojure.lang.*` and classes compiled mid-session. A direct
  `Class/forName` with this loader is still answered from the JVM's cache.

## 0.11.4 - 2026-09-30

- Fix `qlet` failing to compile with `Can't specify more than 20 params` when the body or a binding depends on more
  than 20 bindings. Past 20 dependencies, the generated fn takes its values as rest args; forms with 20 or fewer
  expand as before.

## 0.11.3 - 2026-09-11

- Update Scoped to 0.1.18, which adds a `skip` sentinel for conditional scoped bindings, and Machine Latch to 0.1.17,
  which also depends on Scoped 0.1.18.

## 0.11.2 - 2026-09-10

- Update Scoped to 0.1.17, which lazily evaluates the default in `ask`, and Machine Latch to 0.1.16,
  which also depends on Scoped 0.1.17.

## 0.11.1 - 2026-09-09

- Fix Closure JSDoc warnings during ClojureScript advanced compilation by replacing leading `@` dereference syntax
  with explicit `deref` calls in docstring examples. No changes to runtime behaviour.

## 0.11.0 - 2026-09-08

- Add `try-gate-task` for immediate gate admission in Clojure and ClojureScript. It reserves a permit before returning
  and runs the body asynchronously; when busy, it returns an already-cancelled task without evaluating or queueing the
  body. It shares `gate-task`'s reentrancy and structured cancellation, and returns permits on success, failure, or
  cancellation. `compel` does not bypass admission.
- Fix reentrancy through multiple gates (`A → B → A`), which could deadlock or reject a nested try. Reentrant gated
  tasks now retain shares of the permit, so compelled nested tasks cannot lose their permit when the original holder
  settles. The permit returns when the last sharer settles; new descendants of a settled scope acquire normally.
- Make queue draining iterative across synchronous completion and cancellation races, avoiding recursive handoff
  that could overflow the stack and lose a permit. Cancelled queued closures are removed promptly, even if no permit
  becomes free. Queued tasks preserve their creator's scope during handoff.
- Settle gated tasks as failures if executor dispatch throws, returning their permits, and skip bodies cancelled
  before executor dispatch. Validate gate capacities consistently across CLJ and CLJS.

## 0.10.0 - 2026-08-14

- **BREAKING**: Gates no longer participate in cancellation. A gate is now a pure coordinator, like `semaphore`: off
  the cancellation tree, no lifecycle of its own, holding no claim on the tasks that run through it. `(cancel gate)`
  now throws (`Gate` no longer implements `ICancellable`), and the internal control-task is gone, along with the
  cancelled-gate state and its silent failure mode where `gate-task` on a dead gate returned an already-cancelled task
  whose `then`/`catch`/`handle` never ran. Gated tasks are unchanged: they remain structured under their creator, so
  cancelling the task that spawned a cohort tears down exactly that cohort — running or queued — releasing permits as
  they settle, while other cohorts sharing the gate, and the gate itself, are untouched. `compel` still detaches.

  Rationale: the old semantics were implicit scope capture, not structured concurrency — the control-task was parented
  under whichever task happened to be running when `(gate n)` was evaluated. A top-level `(def gate (gate n))`
  evaluated through a task-running REPL or a namespace reload therefore died with that evaluation, permanently and
  silently. Binding the gate to a compelled control-task instead was considered and rejected: it fixes the reload trap
  but keeps the cancelled state (and its silent-dead-gate mode) representable, and keeps bulk-cancel-through-the-gate
  as ambient authority over unrelated cohorts. The taxonomy is now uniform: tasks and promises are work — tree
  members, mortal; gates and semaphores are coordinators — off-tree, immortal, GC-managed, safe to `def` globally.
  Holding a gate grants admission width only; cancellation authority flows only through task handles. For a
  cancellable group spanning parents, make the group a task (spawn the fleet under a supervisor task and cancel that).

## 0.9.0 - 2026-08-05

- New `get-ex`: reads a task's exception as a value if it settled exceptionally — whether through failure or
  cancellation — and `nil` otherwise. A non-blocking snapshot in the `get-now` family. Fills the gap left by
  `catch`/`handle`, which by design never run for cancelled tasks: previously there was no way to extract the
  exception from a cancelled task without dereferencing and catching.

## 0.8.1 - 2026-08-01

- Executor threads' context classloader is now a `DynamicClassLoader` wrapping the captured `baseLoader`, instead of
  the raw capture. In an AOT-compiled host the raw capture is the plain application loader, so by-name class lookup
  from inside a task (`Class/forName` via the context loader — e.g. nippy `thaw`) threw `ClassNotFoundException` for
  any class compiled mid-session, such as a `defrecord` eval'd through a REPL against the deployed host. Any
  `DynamicClassLoader` consults Clojure's JVM-global class cache during `loadClass`, so the empty wrapper bridges the
  gap; delegation for already-loaded classes is unchanged, and in a source-loaded JVM the wrapper is an inert extra
  parent hop.

## 0.8.0 - 2026-08-01

- **BREAKING**: `await` is now a pure observer, holding no claim on the task it watches. Previously the quiescence
  proxy behind it carried a teardown link to the awaited task, with two destructive consequences: an expired bound —
  `(await t ms)` is `timeout` over the proxy — cancelled the awaited task through the proxy, and cancelling the task
  returned by `await` (directly, or via a dying scope) did the same. Both silently contradicted `await`'s stated
  purpose of watching a task "while being unaffected by the outcome", and had been so since `await` was introduced.
  It now sits squarely in the observer family with `monitor` and `any-of`: an expired bound settles the observation
  to `false` and leaves the task running; cancelling the observation cancels only the observation. To impose a
  deadline that tears the task down, use `timeout`, which owns what it bounds.
- **Docs**: `await`'s docstring described an API that never existed — blocking, returning a bare boolean — with its
  first line truncated mid-word, all unchanged since the function was introduced. It, the README, and the skill now
  state the real contract: `await` returns a task settling to a boolean; deref it to block (CLJ), chain on it (CLJS);
  it never throws, and now never cancels.

## 0.7.0 - 2026-07-31

- **BREAKING**: `qfor` now resolves its collection expression before mapping, like a `qlet` binding: the collection may
  itself be a task, and any task elements are grounded first, so the body always sees plain values. Previously the body
  received whatever the literal collection contained — including unresolved tasks. Most code degrades gracefully, since
  the chaining functions accept plain values, but bodies that treated elements *as* tasks (cancelling them, checking
  identity) must drop to ordinary Clojure: `(q (mapv f tasks))`. Two subtler shifts: the body now runs only once every
  element has settled, and a failing element fails the whole `qfor` rather than handing the body a failed task.
- **BREAKING**: `qfor` now maps on a virtual thread instead of the calling thread, consistent with how `then` and
  `qlet` treat user code. The body may therefore park (deref, await) — though a blocking body serializes the loop;
  wrap it in `task` to run elements in parallel, as before. A `qfor` of pure synchronous work consequently no longer
  completes before the call returns — await the task, as with any other.
- **Added**: `any-of` — race tasks without owning them. Where `race` cancels its losers once a winner settles, `any-of`
  merely observes: losers keep running, and cancelling the returned task does not propagate to the entrants. Use it for
  tasks that are shared or owned elsewhere. Settlement follows `race`: first non-exceptional result wins, all failures
  combine into one error, all-cancelled entrants cancel the result. Internally this is `race` with a new
  `:cancel-losers?` option. The non-cancelling "all of" needs no function: a data structure already is one.
- **Docs**: documented the tagged-entrant idiom for recovering the winner's identity from a race —
  `(q/race [:a t1] [:b t2])` returns e.g. `[:b value]`, since each vector grounds exactly when its task settles. With
  `race-stateful`, `release` then receives the tagged pair: `#(-> % last Socket/.close)`. A test locks the idiom in.

## 0.6.1 - 2026-07-30

- **Added**: a Claude Code plugin, shipped from this repository, providing a `quiescent` skill that documents the
  semantics a model is most likely to guess wrong — grounding, the structured-concurrency lifetime rules, what `compel`
  does and does not exempt from, and the fact that the side-effect handlers (`ok`, `err`, `done`, `finally`) ignore
  what the handler returns. A companion `quiescent-cljs` skill covers the ClojureScript delta and loads only when the
  work is `.cljs` or `.cljc`. See the README for both per-user and per-project installation.
- **Docs**: `task?` and `promise?` no longer suggest `(satisfies? ITask v)` for testing either — `ITask` is a Java
  interface under Clojure, where `satisfies?` does not apply. Each now states plainly that it returns false for the
  other type. `exceptional?`'s example called `completed-exceptionally?`, a name the function has not had.
- No changes to library behaviour.

## 0.6.0 - 2026-07-27

- **BREAKING**: an exception thrown by a `monitor` side effect is now contained rather than propagated. Previously it
  failed the returned task *and* cancelled the task being monitored — so a diagnostic could destroy the work it was
  only supposed to observe. This was consistent with the side-effect handlers (`ok`, `err`, `done`, `finally`), whose
  exceptions do fail the chain, but the consequence is not comparable: those run once a task has settled, where
  propagating can only affect what happens next, whereas a monitor fires while the task is still running. Worse, the
  side effect runs only when things are slow, so a latent bug in one lay dormant until the system was under load and
  then took out the very work it was added to observe. Nothing reports the exception now either — Quiescent carries
  no logging of its own, and since the side effect is nearly always a log line, a call site could not have handled it
  regardless: there is nothing to write in the `catch` block when logging is what failed. Side effects with
  consequences beyond reporting should handle their own failures.
- **Changed**: `monitor` returns the task it was given, rather than a wrapper around it. It no longer builds on
  `timeout`, which required a `compel` moat purely to disarm the cancellation that `timeout` exists to perform; it is
  now a timer torn down the moment the monitored task settles. Roughly halves the per-call overhead, and makes the
  documented promise that `monitor` cannot affect the outcome structural rather than a matter of care.

## 0.5.1 - 2026-07-27

- **Performance**: `timeout` no longer re-grounds the value of the task it bounds. A settled task's result is already
  grounded — the task boundary guarantees no inner task survives it — but `timeout` was re-applying that value, which
  walked the entire structure a second time looking for tasks that cannot be there. The cost scaled with the size of
  the value: bounding a task that succeeded with a ~10k-node structure cost ~1.4ms per call in overhead alone. The
  settled state is now adopted as-is, so the overhead is flat at a few microseconds regardless of the value's size.
  Values that aren't traversed structurally, such as strings, were never affected by the scaling and gain only the
  smaller saving from a shorter chain.
- **Guaranteed**: a task that has already settled when `timeout` is called now wins outright, whatever the duration —
  including a zero deadline. This held in practice before and is now structural: the task is subscribed before the
  timer is constructed, so an already-settled task claims the result synchronously, with nothing yet in existence to
  contest it.
- **Changed**: cancelling the awaited task now surfaces that task's own `CancellationException`, rather than a fresh
  one describing a race that callers were never party to. Cancellation was already reported as cancellation (see
  0.5.0); only the exception's identity and message change.
- Internally, `timeout` no longer builds on `race`. A deadline is not a race — the timer is a watchdog guaranteed to
  succeed eventually, not a competitor doing the same work — and expressing it as one required wrapping the awaited
  task's exceptions as values to stop the timer winning by walkover, then unwrapping them in a transform. Both that
  wrapper and the sentinel marking the timer's own result are gone; the task and the timer now settle a shared result
  directly, the first to arrive claiming it.

## 0.5.0 - 2026-07-26

- **BREAKING**: `timeout` no longer resolves to its `default` when the awaited task *fails*. `default` now covers
  the timer firing and nothing else; a failing task throws its own exception, promptly. Previously `timeout` was
  built on `race`, which is decided by the first non-exceptional result — and since the timer is not a competitor
  but a watchdog guaranteed to succeed eventually, it won by walkover whenever the task failed. The consequences
  were that every failure under a `timeout` cost the full timeout to report, the original exception was discarded
  outright (no cause, no data, not chained) in favour of a `TimeoutException`, and — least obviously — a `timeout`
  anywhere between a failure and its handler silently disabled that handler, since the exception never reached it.
  Call sites that relied on a `default` absorbing errors as well as slowness need an explicit `catch`:
  `(-> t (timeout ms fallback) (catch (fn [_] fallback)))`, which also reports failures without waiting out the
  deadline.
- **Changed**: cancelling the task awaited by a `timeout` now settles the timeout as *cancelled*, rather than
  reporting a timeout at the deadline. Cancellation cascades from parent to child, not between siblings, so the
  timer previously kept running after the task it raced was cancelled and went on to win. The timer is now torn
  down as soon as the awaited task settles, for any reason, and so never outlives the work it was watching.
  Cancelling the task returned by `timeout` continues to cancel the awaited task, as before.

## 0.4.0 - 2026-07-04

- Fix a stack overflow that could permanently wedge a gate. Draining a long run of tasks cancelled while queued
  recursed one stack frame set per settled entry; at ~10k consecutive cancelled entries the overflow was swallowed
  by the subscription runner, the permit was lost, and every subsequent `gate-task` queued forever. The queue now
  skips settled entries iteratively.
- **Changed**: gate reentrancy now expires with its permit. A `gate-task` created within a gate's scope runs
  immediately only while the enclosing gated task still holds its permit — awaited nested enqueues still can't
  deadlock the gate. Once the holder settles (provably releasing the permit), descendants — e.g. compelled
  fire-and-forget tasks — acquire a permit like any other caller. Previously, anything created under the gate's
  scope bypassed the concurrency limit indefinitely.
- **Changed**: gated tasks are now structured under the task that created them, like any other task: when the
  creator settles, cascade cancellation reaches fire-and-forget gated work. The gate still owns every task enqueued
  through it — cancelling the gate cancels them all. Wrap with `compel` to detach gated work from its creator
  (the previous behavior).

## 0.3.0 - 2026-06-11

- **BREAKING**: `qdo` is now a macro with sequential semantics, like an async `do`: each clause is evaluated only
  after the previous one has settled, and a failure skips the remaining clauses. Previously, `qdo` was a function
  whose (hot, already-running) task arguments were awaited in parallel, with all of them cancelled if one failed.
  That behavior lives on unchanged as `qjoin` (new). Existing `qdo` call sites are source-compatible — clauses are
  still all awaited and the last value returned — but clauses no longer run concurrently; switch to `qjoin` where
  parallel execution was intended.

## 0.2.6 - 2026-05-26

- Fix `ClassNotFoundException: clojure.lang.AFunction` (and similar lazy class-generation / reflection failures) on
  executor worker threads. Worker threads are constructed on whichever thread submits the first task and previously
  inherited that thread's context classloader; when the submitter's loader couldn't resolve Clojure's own classes
  (e.g. a Rama module/daemon thread), lazy class generation on the worker — Specter dynamic-path eval, runtime
  reflection, agent fns — would fail. All three executors (`q-io`, `q-cpu`, `q-se`) now pin the classloader captured
  at namespace load as each worker's context classloader.

## 0.2.5 - 2026-02-23

- Fix performance warning in `ground`: `case` expression now coerces to primitive int, avoiding boxed comparison.
- Add `bb warn:reflection` task for checking reflection and performance warnings. Runs as part of `bb test:clj`.

## 0.2.4 - 2026-02-09

- **ClojureScript support.** The core task API now works on both Clojure and ClojureScript. See README for
  platform-specific differences.
- `gate` / `gate-task` (new); cross-platform concurrency limiter. Creates a gate with N permits; `gate-task` runs
  work through the gate, queueing if no permits are available. Gates participate in structured concurrency (cancelling
  a gate cancels all gated tasks) and are reentrant (nested `gate-task` calls on the same gate don't consume additional
  permits).
- `cancel` now accepts any `ICancellable`, not just tasks. This allows cancelling gates directly.
- Promises can now be cancelled. Cancelling a promise sets the `cancelled?` flag and propagates cancellation (not
  failure) to chained tasks, consistent with task cancellation semantics.
- `abort-signal` / `aborted?` / `comply-abort` (new, CLJS only); create an `AbortSignal` tied to the current task's
  lifecycle. The signal is aborted when the task settles (completes, fails, or is cancelled), enabling automatic cleanup
  of `fetch` requests and other AbortSignal-aware APIs.
- `as-jsp` (new, CLJS only); convert a task to a JavaScript Promise. The CLJS counterpart to `as-cf`.
- Task coordination performance improvements. The subscription system now uses a lock-free intrusive deque instead of
  a `ConcurrentHashMap`, improving scalability when many sibling tasks are started concurrently within a single parent.
  Except for `race`, the entire implementation is now lock-free.

## 0.1.14 - 2026-01-15

- Docstring formatting improvements for cljdoc rendering (Args sections now use markdown lists).
- Added function examples to `sleep` and `timeout` docstrings.
- Renamed `err1/err2/...` parameters to `e1/e2/...` in `catch` and `catch-cpu` for consistency.

## 0.1.12 - 2026-01-14

- `race-stateful`; Fixed bug where racing the same task multiple times could incorrectly release the winning result, or
  could attempt to release the same losing result multiple times. Now, winning results will not be released, and losing
  results will be released exactly once. Introduces a constraint: `release` will not run on `nil` due to underlying
  constraints. This is OK, `nil` is not stateful.

## 0.1.11 - 2026-01-13

- `time` (new); measure the time it takes to execute a task. Takes a function that receives the args of `finally` plus a
  Duration that estimates the time it took to run the task.
- `monitor` no longer incorrectly breaks cascading cancellation chain.

## 0.1.10 - 2026-01-12

- CPU executor now uses a work-stealing `ForkJoinPool` instead of a fixed thread pool, since it's reasonable to expect
  CPU bound work of variable duration.
- CPU executor pool size reduced from `2 * number-of-cores` to `number-of-cores`. With platform parking throwing by
  default, the previous precaution should be unnecessary.
- Cancelled `CompletableFuture` now propagates as task cancellation rather than exception. Previously, cancellations
  would propagate as if they were exceptions, causing the Quiescent task to go into exception handling (e.g. `catch`)
  rather than exclusively teardown handling (`finally`).

## 0.1.9 - 2026-01-08

- Bump `pathling` to 0.1.8

## 0.1.8 - 2026-01-03

- Bump `scoped` to 0.1.14
- Bump `machine-latch` to 0.1.12

## 0.1.7 - 2026-01-05

- `race` now cancels the "winner" task if all participants in the race are cancelled.
- `await` does not explicitly take a phase to await. It's now equivalent to `deref`, but returns a boolean rather than
  returning a value or throwing an exception.

## 0.1.6 - 2026-01-05

### Replace weak references with mutual cleanup

Previously, tasks occasionally held a weak reference to one another to allow for GC to occur even though eg. a parent
held a reference (for potential cancellation) to a child.

This is now replaced with a mutual cleanup instead. For task A and B, if A wants to be able to cancel B, it will have a
strong reference to B. But if B passes the stage where it can be cancelled, it will remove this subscription from A.

This is also more performant than hanging on to the weak references, and estimated performance numbers have been lowered
in accordance.

## 0.1.5 - 2026-01-03

- Bump `scoped` to 0.1.13

## 0.1.4 - 2026-01-02

Initial release.
