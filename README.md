# reel-py

Run AnySystem-style Python callback processes with Reel. Each process has
independent state; local outputs are available as annotations on executions.

```python
from anysystem import Process, Message

class Ping(Process):
    def __init__(self, name, peers):
        self.name = name
        self.peers = peers

    def on_start(self, ctx):
        ctx.set_predicate(lambda message: message.type == 'PING')

    def on_local_message(self, message, ctx):
        for peer in self.peers:
            ctx.send(Message('PING', {'text': message['text']}), peer)
        ctx.set_timer('retry', 1.0)

    def on_message(self, message, sender, ctx):
        ctx.cancel_timer('retry')
        ctx.send_local(Message('DELIVER', {'text': message['text']}))

    def on_timer(self, name, ctx):
        ctx.send_local(Message('TIMER', {'text': name}))
```

The Python API provides `on_start`, `on_message`, `on_local_message`, `on_timer`,
`ctx.send`, `ctx.send_local`, `ctx.set_timer`, `ctx.set_timer_once`,
`ctx.cancel_timer`, `ctx.time`, `ctx.set_predicate`, and `ctx.set_sender_predicate`.
Importing from `reel_py` also works. No pip package or `PYTHONPATH` setup is
needed. The runner supports CPython 3.9 through 3.14 and its standard library. Other
interpreters/versions are rejected. Each worker checks branch isolation before
loading user code.

```rust,no_run
use reel::{Channel, Config, Trace};
use reel_py::{verify, Message, ProcessSpec, PythonModule};
use std::time::Duration;

let module = PythonModule::for_model("ping.py", "Ping", Default::default())?;
let processes = reel_py::processes(module, vec![ProcessSpec {
    name: "0".into(),
    arguments: r#"["0", ["0"]]"#.into(),
    initial: vec![Message::new("SEND", r#"{"text":"hello"}"#)],
}], Channel::Asyn)?;
let delivered = |trace: &Trace<'_, Message>| {
    trace.annotations(0).any(|note| note.value.kind.as_ref() == "DELIVER")
};
let report = verify(
    &processes,
    |trace| {
        if delivered(trace) {
            Ok(())
        } else {
            Err(trace.violation("missing delivery"))
        }
    },
    delivered,
    Config {
        time_limit: Some(Duration::from_secs(10)),
        send_budget: Some(24),
        ..Config::default()
    },
);
println!("{report}");
assert!(matches!(report.result, verify::Result::Verified));
# Ok::<(), reel_py::Error>(())
```

## Verification

`reel_py::verify` re-exports Reel's `verify` function and result module. It accepts
Python adapters and scenario processes implementing `reel::Process`, with the
same `verify(processes, property, hint, config)` signature and no extra `Result`
wrapper. The initial process values remain unchanged.

`ctx.send_local` produces `Event::Annotate(Message)`. Properties read these local
outputs through `Trace::annotations(process)`, in local order, and return
`Ok(())` or `Err(trace.violation(message))`. Use `Trace::happens_before` for causal
queries and `reel::crash(trace, failed, fixed)` to construct the smallest admissible
cut for the chosen failed processes and fixed annotation IDs. The property chooses
which failure sets and fixed points to check. Crash cuts support asynchronous sends;
unsupported operations produce a check error.
Annotations follow the adapter's ordered output batch: AnySystem drains network
sends before local outputs and timer actions. A crash can separate consecutive
outputs, including annotations from the same callback.

The hint returns `true` when no further local outputs are expected. Reel checks
that the remaining callbacks preserve the property before shortening search;
an inaccurate hint cannot hide a violation. Use `|_| false` without a hint.
Properties and hints may run concurrently and repeatedly; their decisions must
depend only on the supplied trace and immutable captures.

`reel::Config` controls `workers`, `time_limit`, `send_budget` and `priorities`.
The worker count must be positive; priorities are empty or a process permutation.
The cooperative time limit covers the entire verification call. Python operation
deadlines are configured separately in `PythonOptions`. A send budget of N
allows N sends and stops before another send, including network and timer sends.

`verify::Report` contains `stats` and `result`:

- `Verified`: the property holds for every supported execution.
- `Violated { execution, error }`: a property violation or failed Python assertion.
- `CheckFailed { execution, error }`: the check could not be evaluated reliably;
  the execution is diagnostic context.
- `Error { error }`: invalid configuration or an infrastructure failure, without
  a model counterexample.
- `SendBudget { execution }`: search stopped at an incomplete send prefix.
- `TimedOut`: the cooperative time limit expired without a counterexample.

Print the report with `println!("{report}")`. Findings retain a
`SavedExecution<PythonProcessAdapter>` with sends, delivery sources and local
outputs. Inspect `saved.execution().annotations(process)` or use
`reel::with_trace(saved.execution(), |trace| ...)` for trace and crash-cut queries.
`saved.replay()` reconstructs independent adapter states and returns
`Result<Vec<PythonProcessAdapter>, reel::BoxError>`.

Put startup local inputs in `ProcessSpec::initial`. Schedule later inputs with
`Envelope::Local`, or use `PythonProcessAdapter::on_local_message` in a scenario
that owns the process value. Local inputs are external inputs, distinct from
`ctx.send_local` application outputs.

## Loading Python code

### Calling a process from Rust

`PythonModule` loads a class; `create` constructs an independent instance with a
JSON array of positional arguments. Callbacks update that instance and return
the actions recorded in a fresh Python `Context`:

```rust,no_run
use reel_py::{Message, PythonModule};

let module = PythonModule::for_model("solution.py", "BroadcastProcess", Default::default())?;
let mut process = module.create(r#"["0", ["0", "1", "2"]]"#)?;
let startup = process.on_start(Some(0.0))?;
let actions = process.on_local_message(
    &Message::new("SEND", r#"{"text":"hello"}"#),
    Some(0.0),
)?;
# Ok::<(), reel_py::Error>(())
```

The same interface provides `on_message(message, sender, time)` and
`on_timer(name, time)`. Each returns `Result<Vec<Action>, Error>`; actions are
`Send`, `Local`, `SetTimer`, or `CancelTimer`. The caller interprets them and
schedules future inputs. Merely returning a timer action does not fire it.
The supplied time is the value observed by Python's `ctx.time()`.

For a Reel scenario, `PythonProcessAdapter` already handles routing, cloning,
receive filters and named timers. Its `Process::step` accepts `Input::Start`
and `Input::Received(Envelope)`; `on_local_message` injects application inputs.
Wrap it to translate local annotations into a scenario's application types.

### State and model contracts

`PythonModule::new(path, class, options)` runs general Python callbacks. Every
public `PythonProcess` clone and `fork_on_*` call performs an immediate real deep
copy, including custom `__deepcopy__` hooks and their exceptions.

`PythonModule::for_model(path, class, options)` declares a deterministic model.
Callbacks must depend only on saved process state, predicate, branch randomness
and the complete input. Predicates must be pure. Mutable globals and external
effects are excluded. Copies must leave the source unchanged and produce
independent, equivalent state. Object identity, reference counts and the timing
of copy/destructor calls cannot affect modeled behavior. These obligations also
apply to imported helpers and custom hooks; the constructor does not audit them.
Equivalent model callbacks may reuse a previous result without executing Python.
Public `PythonProcess::clone` and `try_clone` still perform real deep copies.

`reel_py::processes` requires `for_model` and rejects general modules. General
`PythonProcess` values remain usable directly through their callback API.
`PythonProcessAdapter::clone` produces an independent model value without running
Python copy hooks. `step(&mut self, input, ctx)` updates that model value;
clone it before a direct step when you need to keep the original branch.
`PythonModule::create_started` constructs a process and invokes
`on_start` once. A failed `fork_on_*` call leaves its source unchanged.

## Timers and filters

`set_timer(name, delay)` arms or replaces a timer. `set_timer_once(name, delay)`
preserves an active timer. Cancellation and replacement invalidate its previous
generation. Firing deactivates it before `on_timer`, so the callback can re-arm it.
Each timer is a self-message with a fixed nonnegative delay in seconds, rounded
to the nearest nanosecond. A zero-delay timer can fire at the current model time.
Network sends use Reel’s default zero delay.

A process accepts active timers or network messages matching its Python
predicate. External local inputs bypass that predicate. `set_predicate(None)`
accepts all network messages. Sender-aware predicates receive the transport
sender, independently of the message contents. Each saved process state keeps
its own filter and active timer set. The adapter's `filter()` returns
`Receive::Filter` to enforce both network and timer acceptance.

Python `ctx.time()` returns the Reel callback time in seconds. Untimed execution
preserves the phase-entry clock, which is zero for a fresh execution. Timed
simulation and timed checking use the delay of each send. A stale timer can
remain pending and its generation is rejected on delivery.

During timed checking the adapter reports a clock observation when a Python
callback reads time, copies its context, or retains the context in process state
or a predicate for later access. Cache hits and modeled callback failures preserve
this information. A time-independent callback leaves the receive time free to
vary within the graph. Direct `PythonProcess` methods take an explicit time.

## State and errors

Mutable modeled state belongs to the process; module/class globals and imported
code remain immutable, including all objects reachable through code constants.
Predicates cannot mutate state, messages or randomness.
Copies preserve aliases and cycles among supported Python values, including
ordinary records, slots, functions, closure cells and bound methods. Before
copying, the worker validates the whole graph against supported layouts. These
include built-in scalar values and containers, `slice`, `functools.partial`,
`collections.defaultdict`, `deque`, `OrderedDict`, exact `array.array` and exact
`decimal.Decimal`. Ordinary Python records from the model or local helpers are
supported, including direct `list`/`dict` subclasses. Their dictionaries, slots
and container contents are copied through native storage, preserving empty
dictionary aliases and bypassing attribute/insertion overrides. Explicit
reconstruction hooks retain their own population protocol.

Other standard-library types and their subclasses require an explicit Python
`__deepcopy__` defined in the model or a local helper. This includes subclasses
of `array.array`, `Decimal` and `Fraction`, and records with a custom `__new__`.
Unsupported resources are rejected even when a custom hook would omit them.
Custom `__deepcopy__` hooks used for model checking must preserve independent equivalent
state without changing the source. Unsupported resources such as files,
generators, coroutines and weak references fail explicitly. A `property` object
stored in process state is also rejected; class-level properties remain usable.
`functools.lru_cache` and `functools.cache` wrappers in state are rejected because
their copy protocol shares the original wrapper, cache and wrapped function.
Type parameter objects (`TypeVar`, `ParamSpec`, `TypeVarTuple`), lazy type aliases
(`TypeAliasType`), generic functions with `__type_params__`, and functions with
deferred annotations
(CPython 3.14) are rejected when copied: their lazy evaluators and hidden caches
can retain the original branch. An ordinary function's annotations can be made
explicit before saving it with `f.__annotations__ = dict(f.__annotations__)`.
Objects whose instance dictionaries cannot be replaced (for example,
`types.SimpleNamespace`) also fail explicitly: copying their fields alone would lose aliases to those dictionaries.
Custom copy and reduction hooks own the same alias-preservation contract.
Cycles from a dictionary key or set/frozenset element back to its containing hash
container are rejected before copying. Otherwise reconstruction could insert an
unfinished object with a different hash and silently change lookup behavior.
Acyclic user-defined keys remain supported.

Module `random` state is branch-local; per-process `random.Random` objects are
also copied, including their instance fields, cached Gaussian value and saved
bound methods. `Random` subclasses require a custom `__deepcopy__` that preserves
their complete state; inherited reduction alone is rejected. Saved methods of the
module's shared generator (for example, `self.draw = random.random` or `random.gauss`) are
rejected when copied. Call module functions directly, or save methods of your own
`random.Random` instance. A seed selects one reproducible random trace, not all
possible random choices. Behavior must not depend on object addresses,
address-based hashing or incidental set order. External I/O, wall clocks and OS randomness are outside
the model. Run trusted Python code: this runner is not an operating-system
security sandbox.

`PythonProcess::try_clone()` returns copying errors directly. Rust's infallible
`Clone` retains an error in the returned value; its next operation reports it.
Callback exceptions and `ctx.check(False, message)` become `Event::Fail`,
preserving a model counterexample in `verify::Result::Violated`. Failed callbacks
cannot be continued.

Malformed external message JSON is an infrastructure error and does not invoke
the callback. Message types, recipients and timer names must contain valid Unicode
scalar values; invalid outgoing fields fail the callback before state publication.
Exception text is escaped as needed to preserve callback errors and their
counterexamples even when it contains non-scalar Unicode. A malformed protocol
response terminates its worker and reclaims its states.

Clone, transport and predicate failures are infrastructure errors. A direct
`step` returning `Err` may have changed its state and output; discard both
after a failure. `Process::step` and receive filters return boxed errors;
`reel::verify` reports `verify::Result::Error` without a model witness.
`std::error::Error::source()` on verification errors preserves its concrete
type for downcasting. `diagnostics()` provides the same typed error when needed.

Parallel verification selects the same first finding as sequential search when
property decisions depend only on the supplied trace. Use the saved execution
in the returned result to display the selected counterexample.

## Options and statistics

`PythonOptions` supplies:

| Option | Default | Meaning |
| --- | --- | --- |
| `python` | `python3` | Python executable. |
| `timeout` | 5 seconds | Positive wall-clock budget for a Python operation, including interpreter queueing and copying. |
| `seed` | `0` | Seed for reproducible branch randomness. |
| `workers` | `1` | Number of Python interpreters; must be nonzero. |

For automatic interpreter discovery, set `python: reel_py::find_python()?` in
`PythonOptions`. Discovery checks each `PATH` directory in order and preserves
virtual-environment symlinks; each candidate has a bounded version probe.

Independent processes can run concurrently up to the interpreter count. A callback
and any copy needed to detach its state share one deadline. A request that expires
while waiting for an interpreter is not sent and does not stop the busy worker.
A timeout after dispatch terminates the affected worker. Worker source is sent
through the startup pipe within the first operation's deadline, keeping the
launch command independent of source size on Windows and Unix.

`module.statistics()` reports constructors, copies, callbacks, predicate calls,
live Python values, communication volume and result reuse. The Rust transition
cache retains at most 4096 results and 128 MiB of accounted state and payloads.
Sixteen independently locked shards divide these budgets; they do not multiply
them. Python workers own independent states and do not maintain another transition cache.
Cache hits avoid both Python callbacks and communication; evicted results can be
computed again. `module.clear_transition_cache()` releases cached results without
invalidating existing process values. The `transition_cache_*` statistics describe
the combined shards. Only audited Python layouts are included in the size estimate;
an unknown layout, such as an in-memory stream with a hidden C buffer, disables
caching for that result. Each live predicate cache retains at most 64 queries and
256 KiB of accounted keys; oversized queries are evaluated without being retained.
These cache budgets do not bound total interpreter RSS or client-held states.

For a single simulated execution, create its processes with
`module.without_transition_cache()`. This handle shares the existing Python
workers. Its processes and their descendants skip transition lookup, state-size
measurement and value-state indexing. The original handle can create cached
processes concurrently. Both use the same branch isolation and seeded randomness.
The Rust crate's only runtime dependency is `reel`.

In `for_model` mode, workers also recognize equal value states. This optimization
applies only to ordinary Python model records with a dictionary, the default
metaclass, no slots or custom allocation, no active predicate, and fields made entirely of exact builtin
scalars and containers, including exact `defaultdict` with a builtin factory
(`None`, `set`, `list`, `dict`, `int`, `float` or `str`). Keys include the factory,
dictionary order, mutable aliases, cycles,
float bits and the complete random-generator state. NaNs and unknown layouts
skip this optimization. Serialization ignores registered `copyreg` reducers and
is bounded while writing. Existing isolation checks still apply to branch copies.
Each worker retains at most 4096 keys and 8 MiB of accounted index storage;
individual keys are limited to 256 KiB. These indexes hold no process snapshots.
`semantic_merges` counts recognized equal states. General `PythonModule::new`
callbacks retain their original copy behavior and do not use these indexes.

Cached adapter transitions borrow shared action arrays and reuse sender/name
strings. Predicate caches are allocated only when a Python predicate exists.
IPC requests are written into one string buffer; unescaped response strings
use a direct-copy parsing path. Mutable callbacks skip state-size measurements
whose results would be unused. These changes preserve public callback ownership
and branch isolation.

`cargo bench --bench callbacks` measures allocations and time for a warmed
adapter transition that emits one network send and one local output. It reuses
the output buffer, asserts that no Python callbacks execute on hits, and checks
at most one allocation per hit. End-to-end broadcast measurements and their
scope are recorded in [the runner's results](../anysystem-tests/broadcast/RESULTS.md).

## Checks and example

```sh
cargo test -p reel-py -- --test-threads=1
python3 tests/python_worker.py
cargo clippy -p reel-py --all-targets -- -D warnings
cargo test -p reel-py --release -- --ignored --test-threads=1
cargo run -p reel-py --release --example py_broadcast
```

The example verifies exactly-once delivery of both concurrent inputs at all three
nodes of the causal broadcast fixture and prints the verification report, including
a saved execution on failure. It uses a send budget and a cooperative time limit.
An optional first argument selects another Python source defining
`BroadcastProcess(process_id, process_ids)`.
