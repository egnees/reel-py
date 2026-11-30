# Reel Python adapter

`reel-py` is a separate Rust crate depending on `../reel`. Read `README.md` for
its supported Python versions, callback purity requirements and error contracts.

For new task adapters or execution modes, read
[IMPLEMENTING-TASKS.md](../anysystem-tests/IMPLEMENTING-TASKS.md).
Support simple native examples and optimized task runners; use short, plain
English code comments. Profile actual submissions early, reduce measured
callback/copy/IPC allocations, and preserve independent branch state. Check
clock, timer, randomness and fairness requirements per task: untimed simulation
does not itself supply elapsed-time semantics or exhaustive coverage. Evolving
Reel capabilities may require bridge changes and focused regression tests.

- `src/lib.rs`: public Python API, snapshots, transition and predicate caches.
- `src/adapter.rs`: Reel processes, envelopes, timers and local/network input mapping.
- `src/worker.py`, `src/api.py`: Python worker and AnySystem-compatible callback API.
- `src/transport.rs`, `src/python.rs`, `src/json.rs`: IPC, interpreter discovery and JSON.
- `tests/processes.rs`, `tests/python_worker.py`: branch isolation and adapter regressions.

Preserve independent clone state, deterministic callbacks, message equality,
timer generations and typed infrastructure errors. Cache hits must preserve
callback behavior; general Python copy hooks are not automatically memoizable.
A cancelled/fired timer may leave a stale envelope in flight. Do not infer
unconditional receives solely from an empty active-timer map.

Use Rust 2021 and maintain Rust 1.85 compatibility. Keep public API and README in
sync. Changes to the adapter also require the consumer tests in
`../anysystem-tests/broadcast`; do not weaken model semantics for a student solution.

Standard checks from this directory:

```sh
cargo test --release
cargo clippy --all-targets -- -D warnings
cargo fmt --check
python3 tests/python_worker.py
```

For changes affecting exhaustive broadcast exploration, also run the ignored
`current_broadcast_two_concurrent_inputs` regression explicitly. For submission
batches follow `../skills/test-anysystem/SKILL.md`; those runs are sequential and
must retain the six-category reports and per-solution logs.
