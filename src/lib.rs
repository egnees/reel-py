//! AnySystem-style Python callback processes for Reel.
//!
//! Model callbacks keep mutable state in the process, leave module/class globals
//! immutable, and produce independent equivalent copies. See the crate README
//! for constructors, Python callbacks, timers, filters and error handling.
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

mod adapter;
mod json;
mod python;
mod transport;

pub use adapter::{processes, Diagnostics, Envelope, ProcessSpec, PythonProcessAdapter};
// Keep verification, its report and its result variants identical to Reel's API.
pub use python::find_python;
pub use reel::verify;

use json::{parse, quote, quote_into, Json};
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};
use transport::Worker;

#[derive(Clone, Debug)]
pub struct PythonOptions {
    /// Python executable to run.
    pub python: PathBuf,
    /// Positive wall-clock budget, including interpreter queueing and any copy
    /// needed before a callback. An expired queued request is not dispatched.
    pub timeout: Duration,
    /// Seed for reproducible branch randomness.
    pub seed: u64,
    /// Number of Python interpreters available for concurrent work. Must be nonzero.
    pub workers: usize,
}

impl Default for PythonOptions {
    fn default() -> Self {
        Self {
            python: "python3".into(),
            timeout: Duration::from_secs(5),
            seed: 0,
            workers: 1,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// A user constructor/callback failed; the adapter reports a model error.
    Callback,
    Execution,
    Transport,
    Resource,
}

#[derive(Clone, Debug)]
pub struct Error {
    kind: ErrorKind,
    time_read: bool,
    message: Arc<str>,
    source: Option<Arc<dyn std::error::Error + Send + Sync>>,
}

impl Error {
    pub(crate) fn new(kind: ErrorKind, message: impl AsRef<str>) -> Self {
        Self {
            kind,
            time_read: false,
            message: message.as_ref().into(),
            source: None,
        }
    }

    fn with_source(kind: ErrorKind, source: Arc<dyn std::error::Error + Send + Sync>) -> Self {
        Self {
            kind,
            time_read: false,
            message: source.to_string().into(),
            source: Some(source),
        }
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|source| &**source as &(dyn std::error::Error + 'static))
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::with_source(ErrorKind::Transport, Arc::new(error))
    }
}

/// Immutable serialized message payload.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Message {
    pub kind: Arc<str>,
    pub data: Arc<str>,
}

impl Message {
    pub fn new(kind: impl Into<Arc<str>>, data: impl Into<Arc<str>>) -> Self {
        Self {
            kind: kind.into(),
            data: data.into(),
        }
    }

    pub fn string_field(&self, key: &str) -> Result<Option<String>, Error> {
        match parse(&self.data)? {
            Json::Object(fields) => fields
                .get(key)
                .map(|value| value.string().map(str::to_owned))
                .transpose(),
            _ => Err(Error::new(
                ErrorKind::Execution,
                "expected message JSON object",
            )),
        }
    }

    fn encoded(&self) -> String {
        format!(
            "{{\"kind\":{},\"data\":{}}}",
            quote(&self.kind),
            quote(&self.data)
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Action {
    Send {
        to: String,
        message: Message,
    },
    Local {
        message: Message,
    },
    SetTimer {
        name: String,
        delay: f64,
        once: bool,
    },
    CancelTimer {
        name: String,
    },
}

/// Measurements of Python work, live values, communication and result reuse.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Statistics {
    pub constructors: u64,
    pub clones: u64,
    pub callbacks: u64,
    pub predicate_calls: u64,
    pub semantic_merges: u64,
    pub live_states: u64,
    pub rpc_count: u64,
    pub request_bytes: u64,
    pub response_bytes: u64,
    pub transition_cache_hits: u64,
    pub transition_cache_misses: u64,
    pub transition_cache_entries: u64,
    pub transition_cache_bytes: u64,
}

/// Loaded Python code used to create independent process values.
#[derive(Clone)]
pub struct PythonModule {
    inner: Arc<Module>,
    cache_new_processes: bool,
}

const CACHE_SHARDS: usize = 16;

struct Module {
    workers: Vec<Arc<Interpreter>>,
    next_owner: AtomicUsize,
    transition_cache: [Mutex<TransitionCache>; CACHE_SHARDS],
    callback_memoization: bool,
    timeout: Duration,
}

struct Interpreter {
    worker: Mutex<Option<Worker>>,
    available: Condvar,
    released: Mutex<Vec<usize>>,
}

// The worker leaves the mutex while running Python, so queued callers can wait
// on the condition variable with their own deadline. Drop always returns it.
struct WorkerLease<'a> {
    interpreter: &'a Interpreter,
    worker: Option<Worker>,
}

impl Interpreter {
    fn acquire(&self, deadline: Instant) -> Result<WorkerLease<'_>, Error> {
        let poisoned = |_| Error::new(ErrorKind::Transport, "Python interpreter lock poisoned");
        let mut slot = self.worker.lock().map_err(poisoned)?;
        loop {
            let left = transport::remaining(deadline)?;
            if let Some(worker) = slot.take() {
                return Ok(WorkerLease {
                    interpreter: self,
                    worker: Some(worker),
                });
            }
            (slot, _) = self.available.wait_timeout(slot, left).map_err(|_| {
                Error::new(ErrorKind::Transport, "Python interpreter lock poisoned")
            })?;
        }
    }
}

impl Drop for WorkerLease<'_> {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.interpreter.worker.lock() {
            *slot = self.worker.take();
            // A notified caller can expire before reacquiring the mutex. Wake
            // every waiter so it cannot strand an available worker behind it.
            self.interpreter.available.notify_all();
        }
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TransitionKey {
    owner: usize,
    lineage: u64,
    method: &'static str,
    message: Option<Message>,
    sender: Option<Arc<str>>,
    timer: Option<Arc<str>>,
    time: Option<u64>,
}

struct CachedTransition {
    state: Arc<State>,
    has_predicate: bool,
    // A cache entry must not retain unaccounted predicate-query payloads.
    predicates: Weak<Mutex<PredicateCache>>,
    actions: Arc<[Action]>,
    bytes: usize,
    used: u64,
}

struct TransitionCache {
    entries: BTreeMap<TransitionKey, CachedTransition>,
    entry_limit: usize,
    byte_limit: usize,
    bytes: usize,
    clock: u64,
    hits: u64,
    misses: u64,
}

impl TransitionCache {
    fn new(policy: CachePolicy) -> Self {
        Self {
            entries: BTreeMap::new(),
            entry_limit: policy.entries,
            byte_limit: policy.bytes,
            bytes: 0,
            clock: 0,
            hits: 0,
            misses: 0,
        }
    }

    fn get(
        &mut self,
        key: &TransitionKey,
        module: PythonModule,
    ) -> Option<(PythonProcess, Arc<[Action]>)> {
        let cached = self.lookup(key, module);
        if cached.is_some() {
            self.hits += 1;
        } else {
            self.misses += 1;
        }
        cached
    }

    fn lookup(
        &mut self,
        key: &TransitionKey,
        module: PythonModule,
    ) -> Option<(PythonProcess, Arc<[Action]>)> {
        let cached = self.entries.get_mut(key)?;
        self.clock += 1;
        cached.used = self.clock;
        // Query results belong to live clients; the transition cache does not
        // pin their payloads in addition to its accounted snapshot and actions.
        let predicates = cached
            .has_predicate
            .then(|| cached.predicates.upgrade().unwrap_or_default());
        cached.predicates = predicates.as_ref().map_or_else(Weak::new, Arc::downgrade);
        Some((
            PythonProcess {
                module,
                state: Some(cached.state.clone()),
                failure: None,
                has_predicate: cached.has_predicate,
                predicates,
            },
            cached.actions.clone(),
        ))
    }

    fn insert(
        &mut self,
        key: TransitionKey,
        process: PythonProcess,
        actions: Vec<Action>,
    ) -> (PythonProcess, Arc<[Action]>) {
        // Concurrent misses may finish twice. Publish one canonical successor,
        // without holding the cache lock while Python runs.
        if let Some(canonical) = self.lookup(&key, process.module.clone()) {
            return canonical;
        }
        let actions: Arc<[Action]> = actions.into();
        let state = process
            .state
            .as_ref()
            .expect("successful successor owns a state");
        if let Some(state_bytes) = state.retained_bytes {
            let bytes = state_bytes
                .saturating_add(1024)
                .saturating_add(transition_payload_bytes(&key, &actions));
            if self.entry_limit > 0 && bytes <= self.byte_limit {
                while !self.entries.is_empty()
                    && (self.entries.len() >= self.entry_limit
                        || self.bytes.saturating_add(bytes) > self.byte_limit)
                {
                    let oldest = self
                        .entries
                        .iter()
                        .min_by_key(|(_, entry)| entry.used)
                        .unwrap()
                        .0
                        .clone();
                    self.bytes -= self.entries.remove(&oldest).unwrap().bytes;
                }
                self.clock += 1;
                self.entries.insert(
                    key,
                    CachedTransition {
                        state: state.clone(),
                        has_predicate: process.has_predicate,
                        predicates: process
                            .predicates
                            .as_ref()
                            .map_or_else(Weak::new, Arc::downgrade),
                        actions: actions.clone(),
                        bytes,
                        used: self.clock,
                    },
                );
                self.bytes += bytes;
            }
        }
        (process, actions)
    }
}

fn transition_payload_bytes(key: &TransitionKey, actions: &[Action]) -> usize {
    let mut bytes = key.method.len();
    if let Some(message) = &key.message {
        bytes = bytes
            .saturating_add(message.kind.len())
            .saturating_add(message.data.len());
    }
    bytes = bytes.saturating_add(key.sender.as_ref().map_or(0, |s| s.len()));
    bytes = bytes.saturating_add(key.timer.as_ref().map_or(0, |s| s.len()));
    for action in actions {
        bytes = bytes.saturating_add(std::mem::size_of::<Action>());
        bytes = bytes.saturating_add(match action {
            Action::Send { to, message } => to
                .len()
                .saturating_add(message.kind.len())
                .saturating_add(message.data.len()),
            Action::Local { message } => message.kind.len().saturating_add(message.data.len()),
            Action::SetTimer { name, .. } | Action::CancelTimer { name } => name.len(),
        });
    }
    bytes
}

#[derive(Clone, Copy)]
struct CachePolicy {
    entries: usize,
    bytes: usize,
}

impl CachePolicy {
    const GENERAL: Self = Self {
        entries: 0,
        bytes: 0,
    };
    const MODEL: Self = Self {
        entries: 4096,
        bytes: 128 * 1024 * 1024,
    };
}

impl PythonModule {
    /// Load general Python callbacks. Process clones and `fork_on_*` calls perform
    /// immediate real deep copies, including custom deepcopy hooks and failures.
    pub fn new(
        path: impl AsRef<Path>,
        class_name: &str,
        options: PythonOptions,
    ) -> Result<Self, Error> {
        Self::load(path, class_name, options, CachePolicy::GENERAL)
    }

    /// Load Python callbacks under the deterministic model contract.
    ///
    /// The caller declares that callbacks depend only on the saved process,
    /// predicate, branch RNG and complete input; predicates are pure; mutable
    /// globals and external effects are excluded. Deep copies must leave the
    /// source unchanged and produce equivalent independent state. Object
    /// identity, reference counts, and copy/destructor timing cannot affect the
    /// modeled behavior. This contract also applies to imported helpers/hooks.
    ///
    /// Equivalent callbacks may reuse prior results without executing Python.
    /// Public `PythonProcess::clone` and `try_clone` still perform real deep copies.
    pub fn for_model(
        path: impl AsRef<Path>,
        class_name: &str,
        options: PythonOptions,
    ) -> Result<Self, Error> {
        Self::load(path, class_name, options, CachePolicy::MODEL)
    }

    fn load(
        path: impl AsRef<Path>,
        class_name: &str,
        options: PythonOptions,
        policy: CachePolicy,
    ) -> Result<Self, Error> {
        let path = path.as_ref().canonicalize()?;
        if options.workers == 0 {
            return Err(Error::new(
                ErrorKind::Execution,
                "Python worker count must be nonzero",
            ));
        }
        if options.timeout.is_zero() || Instant::now().checked_add(options.timeout).is_none() {
            return Err(Error::new(
                ErrorKind::Execution,
                "Python timeout must be positive and representable",
            ));
        }
        let init = format!(
            "{{\"op\":\"init\",\"path\":{},\"class_name\":{},\"seed\":{},\"state_size_limit\":{}}}",
            quote(
                path.to_str()
                    .ok_or_else(|| Error::new(ErrorKind::Execution, "non-UTF-8 Python path"))?
            ),
            quote(class_name),
            options.seed,
            policy.bytes,
        );
        let mut workers = Vec::with_capacity(options.workers);
        for _ in 0..options.workers {
            let mut worker = Worker::new(&options)?;
            worker.request(init.clone(), Instant::now() + options.timeout)?;
            workers.push(Arc::new(Interpreter {
                worker: Mutex::new(Some(worker)),
                available: Condvar::new(),
                released: Mutex::new(Vec::new()),
            }));
        }
        let module = Self {
            cache_new_processes: policy.entries > 0 && policy.bytes > 0,
            inner: Arc::new(Module {
                workers,
                next_owner: AtomicUsize::new(0),
                timeout: options.timeout,
                callback_memoization: policy.entries > 0 && policy.bytes > 0,
                // Independent source states do not contend on one global lock.
                // Split, rather than multiply, the entry and byte budgets.
                transition_cache: std::array::from_fn(|index| {
                    Mutex::new(TransitionCache::new(CachePolicy {
                        entries: policy.entries / CACHE_SHARDS
                            + usize::from(index < policy.entries % CACHE_SHARDS),
                        bytes: policy.bytes / CACHE_SHARDS
                            + usize::from(index < policy.bytes % CACHE_SHARDS),
                    }))
                }),
            }),
        };
        Ok(module)
    }

    /// Whether the module declares deterministic value-model semantics.
    pub fn allows_callback_memoization(&self) -> bool {
        self.inner.callback_memoization
    }

    /// Create processes that skip transition reuse and its state accounting.
    /// This shares the interpreters. Existing processes keep their policy, and
    /// clones and callback successors inherit it from the source process.
    #[must_use]
    pub fn without_transition_cache(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            cache_new_processes: false,
        }
    }

    /// Run the constructor once. Each call creates a genuinely new Python object.
    pub fn create(&self, arguments: &str) -> Result<PythonProcess, Error> {
        let deadline = self.deadline()?;
        parse(arguments)?.array()?;
        let owner =
            self.inner.next_owner.fetch_add(1, Ordering::Relaxed) % self.inner.workers.len();
        let result = self.request_until(
            owner,
            format!(
                "{{\"op\":\"create\",\"args\":{arguments},\"cache\":{}}}",
                self.cache_new_processes
            ),
            deadline,
        )?;
        PythonProcess::from_response(self.clone(), owner, &result)
    }

    /// Run the constructor and `on_start` once, returning the process and actions.
    pub fn create_started(
        &self,
        arguments: &str,
        time: Option<f64>,
    ) -> Result<(PythonProcess, Vec<Action>), Error> {
        let deadline = self.deadline()?;
        parse(arguments)?.array()?;
        let time = match time {
            Some(time) if time.is_finite() => format!("{time:?}"),
            None => "null".into(),
            _ => return Err(Error::new(ErrorKind::Execution, "non-finite callback time")),
        };
        let owner =
            self.inner.next_owner.fetch_add(1, Ordering::Relaxed) % self.inner.workers.len();
        let result = self.request_until(
            owner,
            format!(
                "{{\"op\":\"create_start\",\"args\":{arguments},\"time\":{time},\"cache\":{}}}",
                self.cache_new_processes
            ),
            deadline,
        )?;
        let process = PythonProcess::from_response(self.clone(), owner, &result)?;
        Ok((process, decode_actions(result.field("actions")?)?))
    }

    /// Read Python workload, live-value and result-reuse statistics.
    pub fn statistics(&self) -> Result<Statistics, Error> {
        let mut total = Statistics::default();
        for owner in 0..self.inner.workers.len() {
            // request() flushes releases before reading the worker counters.
            let result = self.request(owner, "{\"op\":\"stats\"}".into())?;
            let count = |key| -> Result<u64, Error> {
                result
                    .field(key)?
                    .number()?
                    .parse()
                    .map_err(|_| Error::new(ErrorKind::Transport, "invalid Python statistics"))
            };
            total.constructors += count("constructors")?;
            total.clones += count("clones")?;
            total.callbacks += count("callbacks")?;
            total.predicate_calls += count("predicate_calls")?;
            total.semantic_merges += count("semantic_merges")?;
            total.live_states += count("live_states")?;
            let worker = self.inner.workers[owner].acquire(self.deadline()?)?;
            let (rpc_count, request_bytes, response_bytes) =
                worker.worker.as_ref().unwrap().statistics();
            total.rpc_count += rpc_count;
            total.request_bytes += request_bytes;
            total.response_bytes += response_bytes;
        }
        for cache in &self.inner.transition_cache {
            let cache = cache.lock().map_err(|_| {
                Error::new(ErrorKind::Transport, "Python transition cache poisoned")
            })?;
            total.transition_cache_hits += cache.hits;
            total.transition_cache_misses += cache.misses;
            total.transition_cache_entries += cache.entries.len() as u64;
            total.transition_cache_bytes += cache.bytes as u64;
        }
        Ok(total)
    }

    /// Release saved callback results. Existing process values remain valid.
    pub fn clear_transition_cache(&self) -> Result<(), Error> {
        for cache in &self.inner.transition_cache {
            let mut cache = cache.lock().map_err(|_| {
                Error::new(ErrorKind::Transport, "Python transition cache poisoned")
            })?;
            cache.entries.clear();
            cache.bytes = 0;
        }
        Ok(())
    }

    fn transition_cache(&self, key: &TransitionKey) -> &Mutex<TransitionCache> {
        let index =
            (key.lineage as usize).wrapping_add(key.owner) % self.inner.transition_cache.len();
        &self.inner.transition_cache[index]
    }

    fn deadline(&self) -> Result<Instant, Error> {
        Instant::now()
            .checked_add(self.inner.timeout)
            .ok_or_else(|| Error::new(ErrorKind::Resource, "Python deadline exceeds clock range"))
    }

    fn request(&self, owner: usize, request: String) -> Result<Json, Error> {
        self.request_until(owner, request, self.deadline()?)
    }

    fn request_until(
        &self,
        owner: usize,
        mut request: String,
        deadline: Instant,
    ) -> Result<Json, Error> {
        if request.len() > transport::MAX_FRAME {
            return Err(Error::new(
                ErrorKind::Resource,
                "Python request frame exceeds 8 MiB",
            ));
        }
        let mut worker = self.inner.workers[owner].acquire(deadline)?;
        let mut released = self.inner.workers[owner]
            .released
            .lock()
            .map_err(|_| Error::new(ErrorKind::Transport, "Python release queue poisoned"))?;
        // Every usize needs at most 20 decimal digits plus a comma. Keep excess
        // releases queued rather than losing them on an oversized request.
        let release_count = released
            .len()
            .min(transport::MAX_FRAME.saturating_sub(request.len() + 32) / 22);
        let split = released.len() - release_count;
        let batch = released.split_off(split);
        if release_count > 0 {
            use std::fmt::Write;
            request.pop();
            request.push_str(",\"release\":[");
            for (index, state) in batch.iter().rev().enumerate() {
                if index > 0 {
                    request.push(',');
                }
                write!(request, "{state}").unwrap();
            }
            request.push_str("]}");
        }
        drop(released);
        let worker = worker.worker.as_mut().unwrap();
        let result = worker.request(request, deadline);
        if result.is_err() && !worker.is_stopped() {
            // Python can reject the frame before applying its releases. Retrying
            // already applied releases is safe: handles are never reused and
            // Python's release operation is idempotent.
            if let Ok(mut released) = self.inner.workers[owner].released.lock() {
                released.extend(batch);
            }
        }
        result
    }
}

struct State {
    interpreter: Arc<Interpreter>,
    id: usize,
    owner: usize,
    lineage: Option<u64>,
    retained_bytes: Option<usize>,
    // Kept with the successor so a cache hit reports the same clock observation.
    time_read: bool,
}

impl Drop for State {
    fn drop(&mut self) {
        // Piggyback on the next operation instead of one round trip per drop.
        if let Ok(mut released) = self.interpreter.released.lock() {
            released.push(self.id);
        }
    }
}

#[derive(Default)]
struct PredicateCache {
    entries: BTreeMap<(Message, Option<Arc<str>>), bool>,
    bytes: usize,
}

impl PredicateCache {
    const BYTE_LIMIT: usize = 256 * 1024;

    fn insert(&mut self, key: (Message, Option<Arc<str>>), accepted: bool) {
        // Count key payloads even when their Arc allocations happen to be shared.
        let bytes = key
            .0
            .kind
            .len()
            .saturating_add(key.0.data.len())
            .saturating_add(key.1.as_ref().map_or(0, |sender| sender.len()))
            .saturating_add(256);
        if bytes > Self::BYTE_LIMIT || self.entries.contains_key(&key) {
            return;
        }
        if self.entries.len() >= 64 || self.bytes.saturating_add(bytes) > Self::BYTE_LIMIT {
            self.entries.clear();
            self.bytes = 0;
        }
        self.entries.insert(key, accepted);
        self.bytes += bytes;
    }
}

/// One owned live Python state. `Clone` immediately deep-copies that state.
/// Use `try_clone` when a clone failure should be handled directly. `Clone`
/// preserves a failure in the result; its next operation returns that error.
pub struct PythonProcess {
    module: PythonModule,
    state: Option<Arc<State>>,
    failure: Option<Error>,
    has_predicate: bool,
    predicates: Option<Arc<Mutex<PredicateCache>>>,
}

impl Clone for PythonProcess {
    fn clone(&self) -> Self {
        self.try_clone().unwrap_or_else(|error| Self {
            module: self.module.clone(),
            state: None,
            failure: Some(error),
            has_predicate: false,
            predicates: None,
        })
    }
}

impl PythonProcess {
    fn from_response(module: PythonModule, owner: usize, result: &Json) -> Result<Self, Error> {
        let id = result
            .field("state")?
            .number()?
            .parse()
            .map_err(|_| Error::new(ErrorKind::Transport, "invalid Python state identifier"))?;
        // Own the handle before decoding metadata, so malformed replies release it.
        let mut state = State {
            interpreter: module.inner.workers[owner].clone(),
            id,
            owner,
            lineage: None,
            retained_bytes: None,
            time_read: false,
        };
        state.lineage = optional_number(result, "lineage")?;
        state.time_read = boolean(result.field("time_read")?)?;
        state.retained_bytes = optional_number(result, "retained_bytes")?;
        let has_predicate = boolean(result.field("has_predicate")?)?;
        Ok(Self {
            state: Some(Arc::new(state)),
            module,
            failure: None,
            has_predicate,
            predicates: has_predicate.then(Arc::default),
        })
    }

    fn state(&self) -> Result<&State, Error> {
        self.state.as_deref().ok_or_else(|| {
            self.failure
                .clone()
                .expect("a missing state carries its clone failure")
        })
    }

    /// Whether this process state has an installed receive predicate.
    pub fn has_predicate(&self) -> bool {
        self.has_predicate
    }

    pub fn try_clone(&self) -> Result<Self, Error> {
        self.try_clone_until(self.module.deadline()?)
    }

    fn try_clone_until(&self, deadline: Instant) -> Result<Self, Error> {
        let state = self.state()?;
        let result = self.module.request_until(
            state.owner,
            format!("{{\"op\":\"clone\",\"state\":{}}}", state.id),
            deadline,
        )?;
        let mut cloned = Self::from_response(self.module.clone(), state.owner, &result)?;
        // Only the model constructor promises value-equivalent custom hooks.
        // General Python clones may have different predicate results after a
        // user deepcopy hook; their query caches must remain independent.
        if self.module.allows_callback_memoization() {
            cloned.predicates = self.predicates.clone();
        }
        Ok(cloned)
    }

    pub fn on_start(&mut self, time: Option<f64>) -> Result<Vec<Action>, Error> {
        self.step("on_start", None, None, None, time)
    }

    pub fn on_message(
        &mut self,
        message: &Message,
        sender: &str,
        time: Option<f64>,
    ) -> Result<Vec<Action>, Error> {
        self.step("on_message", Some(message), Some(sender), None, time)
    }

    pub fn on_local_message(
        &mut self,
        message: &Message,
        time: Option<f64>,
    ) -> Result<Vec<Action>, Error> {
        self.step("on_local_message", Some(message), None, None, time)
    }

    pub fn on_timer(&mut self, name: &str, time: Option<f64>) -> Result<Vec<Action>, Error> {
        self.step("on_timer", None, None, Some(name), time)
    }

    fn step(
        &mut self,
        method: &str,
        message: Option<&Message>,
        sender: Option<&str>,
        timer: Option<&str>,
        time: Option<f64>,
    ) -> Result<Vec<Action>, Error> {
        let deadline = self.module.deadline()?;
        self.prepare_mutation(deadline)?;
        let state = self.state()?;
        let request = Self::callback_request(state, "step", method, message, sender, timer, time)?;
        let result = self.module.request_until(state.owner, request, deadline);
        // A failed callback may already have modified the object. Never continue it.
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                self.failure = Some(error.clone());
                self.state = None;
                return Err(error);
            }
        };
        let state = Arc::get_mut(self.state.as_mut().unwrap())
            .expect("mutation owns an independent Python handle");
        state.lineage = optional_number(&result, "lineage")?;
        state.retained_bytes = None;
        state.time_read = boolean(result.field("time_read")?)?;
        self.has_predicate = boolean(result.field("has_predicate")?)?;
        self.predicates = self.has_predicate.then(Arc::default);
        decode_actions(result.field("actions")?)
    }

    fn prepare_mutation(&mut self, deadline: Instant) -> Result<(), Error> {
        if self
            .state
            .as_mut()
            .is_some_and(|state| Arc::get_mut(state).is_none())
        {
            // Only this Rust cache shares Python handles. Each worker handle
            // owns its object; detach before mutating a cached/borrowed value.
            *self = self.try_clone_until(deadline)?;
        }
        Ok(())
    }

    fn callback_request(
        state: &State,
        op: &str,
        method: &str,
        message: Option<&Message>,
        sender: Option<&str>,
        timer: Option<&str>,
        time: Option<f64>,
    ) -> Result<String, Error> {
        use std::fmt::Write;
        if time.is_some_and(|time| !time.is_finite()) {
            return Err(Error::new(ErrorKind::Execution, "non-finite callback time"));
        }
        let payload = message.map_or(0, |message| message.kind.len() + message.data.len());
        let mut request = String::with_capacity(128 + payload.saturating_mul(2));
        request.push_str("{\"op\":");
        quote_into(&mut request, op);
        write!(request, ",\"state\":{},\"method\":", state.id).unwrap();
        quote_into(&mut request, method);
        request.push_str(",\"message\":");
        if let Some(message) = message {
            request.push_str("{\"kind\":");
            quote_into(&mut request, &message.kind);
            request.push_str(",\"data\":");
            quote_into(&mut request, &message.data);
            request.push('}');
        } else {
            request.push_str("null");
        }
        for (field, value) in [("sender", sender), ("timer", timer)] {
            write!(request, ",\"{field}\":").unwrap();
            match value {
                Some(value) => quote_into(&mut request, value),
                None => request.push_str("null"),
            }
        }
        request.push_str(",\"time\":");
        match time {
            Some(time) => write!(request, "{time:?}").unwrap(),
            None => request.push_str("null"),
        }
        request.push('}');
        Ok(request)
    }

    /// Produce an independent callback successor without changing the source.
    /// General modules perform a real deep copy; model modules may reuse an
    /// equivalent result. Failure leaves the source object unchanged.
    pub fn fork_on_start(&self, time: Option<f64>) -> Result<(Self, Vec<Action>), Error> {
        self.fork_callback("on_start", None, None, None, time)
    }

    pub fn fork_on_message(
        &self,
        message: &Message,
        sender: &str,
        time: Option<f64>,
    ) -> Result<(Self, Vec<Action>), Error> {
        self.fork_callback("on_message", Some(message), Some(sender), None, time)
    }

    pub fn fork_on_local_message(
        &self,
        message: &Message,
        time: Option<f64>,
    ) -> Result<(Self, Vec<Action>), Error> {
        self.fork_callback("on_local_message", Some(message), None, None, time)
    }

    pub fn fork_on_timer(
        &self,
        name: &str,
        time: Option<f64>,
    ) -> Result<(Self, Vec<Action>), Error> {
        self.fork_callback("on_timer", None, None, Some(name), time)
    }

    fn fork_callback(
        &self,
        method: &'static str,
        message: Option<&Message>,
        sender: Option<&str>,
        timer: Option<&str>,
        time: Option<f64>,
    ) -> Result<(Self, Vec<Action>), Error> {
        if self.state()?.lineage.is_none() {
            let deadline = self.module.deadline()?;
            let state = self.state()?;
            let request =
                Self::callback_request(state, "fork_step", method, message, sender, timer, time)?;
            let result = self.module.request_until(state.owner, request, deadline)?;
            let process = Self::from_response(self.module.clone(), state.owner, &result)?;
            return Ok((process, decode_actions(result.field("actions")?)?));
        }
        let sender = sender.map(Arc::from);
        let timer = timer.map(Arc::from);
        let (process, actions) =
            self.fork_callback_shared(method, message, sender.as_ref(), timer.as_ref(), time)?;
        Ok((process, actions.to_vec()))
    }

    /// The adapter consumes cached actions by reference; the public API owns its Vec.
    pub(crate) fn fork_callback_shared(
        &self,
        method: &'static str,
        message: Option<&Message>,
        sender: Option<&Arc<str>>,
        timer: Option<&Arc<str>>,
        time: Option<f64>,
    ) -> Result<(Self, Arc<[Action]>), Error> {
        let deadline = self.module.deadline()?;
        let state = self.state()?;
        if time.is_some_and(|value| !value.is_finite()) {
            return Err(Error::new(ErrorKind::Execution, "non-finite callback time"));
        }
        let key = state.lineage.map(|lineage| TransitionKey {
            owner: state.owner,
            lineage,
            method,
            message: message.cloned(),
            sender: sender.cloned(),
            timer: timer.cloned(),
            time: time.map(f64::to_bits),
        });
        if let Some(key) = &key {
            // Cache hits only clone handles; the adapter borrows the action batch.
            let cached = self
                .module
                .transition_cache(key)
                .lock()
                .map_err(|_| Error::new(ErrorKind::Transport, "Python transition cache poisoned"))?
                .get(key, self.module.clone());
            if let Some((process, actions)) = cached {
                return Ok((process, actions));
            }
        }
        let request = Self::callback_request(
            state,
            "fork_step",
            method,
            message,
            sender.map(AsRef::as_ref),
            timer.map(AsRef::as_ref),
            time,
        )?;
        let result = self.module.request_until(state.owner, request, deadline)?;
        let process = Self::from_response(self.module.clone(), state.owner, &result)?;
        let actions = decode_actions(result.field("actions")?)?;
        if let Some(key) = key {
            let (process, actions) = self
                .module
                .transition_cache(&key)
                .lock()
                .map_err(|_| Error::new(ErrorKind::Transport, "Python transition cache poisoned"))?
                .insert(key, process, actions);
            return Ok((process, actions));
        }
        Ok((process, actions.into()))
    }

    /// Evaluate the pure receive predicate at this process state.
    #[inline]
    pub fn accepts(&self, message: &Message, sender: Option<&str>) -> Result<bool, Error> {
        let state = self.state()?;
        if !self.has_predicate {
            return Ok(true);
        }
        let predicates = self
            .predicates
            .as_ref()
            .expect("a predicate owns its query cache");
        let deadline = self.module.deadline()?;
        let key = (message.clone(), sender.map(Arc::from));
        if let Some(&accepted) = predicates
            .lock()
            .map_err(|_| Error::new(ErrorKind::Transport, "Python predicate cache poisoned"))?
            .entries
            .get(&key)
        {
            return Ok(accepted);
        }
        let result = self.module.request_until(
            state.owner,
            format!(
                "{{\"op\":\"predicate\",\"state\":{},\"message\":{},\"sender\":{}}}",
                state.id,
                message.encoded(),
                sender.map_or_else(|| "null".into(), quote)
            ),
            deadline,
        )?;
        let accepted = boolean(result.field("accepted")?)?;
        predicates
            .lock()
            .map_err(|_| Error::new(ErrorKind::Transport, "Python predicate cache poisoned"))?
            .insert(key, accepted);
        Ok(accepted)
    }
}

fn optional_number<T: std::str::FromStr>(value: &Json, field: &str) -> Result<Option<T>, Error> {
    match value.field(field)? {
        Json::Null => Ok(None),
        n => n
            .number()?
            .parse()
            .map(Some)
            .map_err(|_| Error::new(ErrorKind::Transport, "invalid Python numeric metadata")),
    }
}

fn boolean(value: &Json) -> Result<bool, Error> {
    match value {
        Json::Bool(value) => Ok(*value),
        _ => Err(Error::new(ErrorKind::Transport, "expected Python boolean")),
    }
}

fn decode_actions(value: &Json) -> Result<Vec<Action>, Error> {
    value
        .array()?
        .iter()
        .map(|action| {
            let string = |key| action.field(key)?.string().map(str::to_owned);
            let message = || -> Result<Message, Error> {
                let message = action.field("message")?;
                Ok(Message::new(
                    message.field("kind")?.string()?,
                    message.field("data")?.string()?,
                ))
            };
            match action.field("op")?.string()? {
                "send" => Ok(Action::Send {
                    to: string("to")?,
                    message: message()?,
                }),
                "local" => Ok(Action::Local {
                    message: message()?,
                }),
                "cancel" => Ok(Action::CancelTimer {
                    name: string("name")?,
                }),
                "timer" => {
                    let delay = action
                        .field("delay")?
                        .number()?
                        .parse::<f64>()
                        .map_err(|_| Error::new(ErrorKind::Transport, "invalid timer delay"))?;
                    if !delay.is_finite() || delay < 0.0 {
                        return Err(Error::new(ErrorKind::Transport, "invalid timer delay"));
                    }
                    Ok(Action::SetTimer {
                        name: string("name")?,
                        delay,
                        once: boolean(action.field("once")?)?,
                    })
                }
                _ => Err(Error::new(ErrorKind::Transport, "unknown Python action")),
            }
        })
        .collect()
}

#[cfg(test)]
mod cache_policy_tests {
    use super::*;

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let directory = std::env::temp_dir().join(format!(
                "reel-py-policy-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&directory).unwrap();
            let source = directory.join("solution.py");
            std::fs::write(&source, "from anysystem import Process, Message\nclass Solution(Process):\n    def on_message(self, msg, sender, ctx):\n        ctx.send_local(Message('DELIVER', {'text': sender}))\n").unwrap();
            Self(source)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(self.0.parent().unwrap());
        }
    }

    #[test]
    fn foreign_clock_reads_survive_cache_hits_and_callback_errors() {
        let fixture = Fixture::new();
        std::fs::write(
            &fixture.0,
            r#"
import copy
from anysystem import Process
class Solution(Process):
    def on_message(self, msg, sender, ctx):
        if sender == 'read':
            ctx.time()
        elif sender == 'save':
            self.later = ctx.time
        elif sender == 'copy':
            self.later = copy.deepcopy(ctx)
        elif sender == 'cycle':
            loop = [ctx]
            loop.append(loop)
        elif sender == 'error':
            raise ValueError(ctx.time())
        elif sender == 'blind_error':
            raise ValueError('blind')
"#,
        )
        .unwrap();
        let module = PythonModule::for_model(&fixture.0, "Solution", Default::default()).unwrap();
        let source = module.create("[]").unwrap();
        let input = Message::new("M", "{}");
        for (mode, expected) in [
            ("blind", false),
            ("read", true),
            ("save", true),
            ("copy", true),
            ("cycle", false),
        ] {
            let before = module.statistics().unwrap().callbacks;
            for _ in 0..2 {
                let (next, _) = source.fork_on_message(&input, mode, Some(2.5)).unwrap();
                assert_eq!(next.state().unwrap().time_read, expected, "{mode}");
            }
            if matches!(mode, "blind" | "read" | "cycle") {
                assert_eq!(module.statistics().unwrap().callbacks, before + 1);
            }
        }
        for (mode, expected) in [("error", true), ("blind_error", false)] {
            let error = source
                .fork_on_message(&input, mode, Some(2.5))
                .err()
                .unwrap();
            assert_eq!(error.kind(), ErrorKind::Callback);
            assert_eq!(error.time_read, expected);
        }
    }

    #[test]
    fn failed_requests_retry_releases_before_and_after_python_applies_them() {
        let fixture = Fixture::new();
        let module = PythonModule::new(&fixture.0, "Solution", PythonOptions::default()).unwrap();
        for request in [r#"{"op":"create","args":[}"#, r#"{"op":"unknown"}"#] {
            drop(module.create("[]").unwrap());
            let error = module.request(0, request.into()).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Execution);
            assert_eq!(module.inner.workers[0].released.lock().unwrap().len(), 1);
            // The malformed frame never applied the batch; the unknown op did.
            // Retrying either batch must free the state without stopping Python.
            assert_eq!(module.statistics().unwrap().live_states, 0);
            assert!(module.inner.workers[0].released.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn malformed_success_metadata_releases_the_python_handle() {
        let fixture = Fixture::new();
        let module = PythonModule::new(&fixture.0, "Solution", PythonOptions::default()).unwrap();
        for field in ["has_predicate", "lineage", "retained_bytes"] {
            let mut response = module
                .request(0, r#"{"op":"create","args":[]}"#.into())
                .unwrap();
            let Json::Object(fields) = &mut response else {
                panic!("expected response object")
            };
            fields.insert(field.into(), Json::String("invalid".into()));
            assert!(PythonProcess::from_response(module.clone(), 0, &response).is_err());
            assert_eq!(module.statistics().unwrap().live_states, 0);
        }
    }

    #[test]
    fn returning_a_worker_wakes_waiters_even_if_one_cannot_take_it() {
        use std::sync::mpsc;
        let fixture = Fixture::new();
        let module = PythonModule::new(&fixture.0, "Solution", PythonOptions::default()).unwrap();
        let interpreter = &module.inner.workers[0];
        let lease = interpreter
            .acquire(Instant::now() + Duration::from_secs(5))
            .unwrap();
        let (ready, waiting) = mpsc::channel();
        let (finished, completions) = mpsc::channel();
        let (release, hold_lease) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let ready_expired = ready.clone();
            let finished_expired = finished.clone();
            scope.spawn(move || {
                let slot = interpreter.worker.lock().unwrap();
                let deadline = Instant::now();
                ready_expired.send(()).unwrap();
                let (slot, timeout) = interpreter
                    .available
                    .wait_timeout(slot, Duration::from_secs(5))
                    .unwrap();
                // Model a notified caller whose deadline expired while it was
                // reacquiring the mutex: it leaves the returned worker untouched.
                assert!(transport::remaining(deadline).is_err());
                drop(slot);
                let _ = finished_expired.send(!timeout.timed_out());
            });
            scope.spawn(move || {
                let slot = interpreter.worker.lock().unwrap();
                ready.send(()).unwrap();
                let (slot, timeout) = interpreter
                    .available
                    .wait_timeout(slot, Duration::from_secs(5))
                    .unwrap();
                drop(slot);
                if timeout.timed_out() {
                    let _ = finished.send(false);
                    return;
                }
                let lease = interpreter
                    .acquire(Instant::now() + Duration::from_secs(5))
                    .unwrap();
                let _ = finished.send(true);
                // Do not return it and wake the first waiter indirectly. Both
                // callers must have received the original return notification.
                let _ = hold_lease.recv_timeout(Duration::from_secs(5));
                drop(lease);
            });
            waiting.recv_timeout(Duration::from_secs(5)).unwrap();
            waiting.recv_timeout(Duration::from_secs(5)).unwrap();
            // Acquiring this mutex confirms both waiters registered atomically
            // with releasing it, rather than relying on thread scheduling sleeps.
            drop(interpreter.worker.lock().unwrap());
            drop(lease);
            let first = completions.recv_timeout(Duration::from_secs(1));
            let second = completions.recv_timeout(Duration::from_secs(1));
            drop(release);
            assert!(first.unwrap());
            assert!(second.unwrap());
        });
    }

    #[test]
    fn operation_deadline_covers_queueing_and_copy_before_callback() {
        let fixture = Fixture::new();
        let mut module =
            PythonModule::for_model(&fixture.0, "Solution", PythonOptions::default()).unwrap();
        Arc::get_mut(&mut module.inner).unwrap().timeout = Duration::from_millis(30);
        let lease = module.inner.workers[0]
            .acquire(Instant::now() + Duration::from_secs(5))
            .unwrap();
        // Another operation owns the interpreter. Expiry must not send a
        // constructor or stop that interpreter when its current owner returns.
        let error = module.create("[]").err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Resource);
        drop(lease);
        Arc::get_mut(&mut module.inner).unwrap().timeout = Duration::from_secs(5);
        assert_eq!(module.statistics().unwrap().constructors, 0);
        assert!(module.create("[]").is_ok());

        std::fs::write(&fixture.0, "import time\nclass Solution:\n    def __deepcopy__(self, memo):\n        time.sleep(0.3)\n        return Solution()\n    def on_timer(self, name, ctx):\n        time.sleep(0.3)\n").unwrap();
        let mut module =
            PythonModule::for_model(&fixture.0, "Solution", PythonOptions::default()).unwrap();
        Arc::get_mut(&mut module.inner).unwrap().timeout = Duration::from_millis(500);
        let mut process = module.create("[]").unwrap();
        let _snapshot = process.state.clone();
        // Detaching and invoking the callback share 500 ms, not 500 ms each.
        assert_eq!(
            process.on_timer("tick", None).unwrap_err().kind(),
            ErrorKind::Resource
        );
    }

    #[test]
    fn predicate_cache_bounds_bytes_and_recomputes_uncached_answers() {
        let fixture = Fixture::new();
        std::fs::write(&fixture.0, "class Solution:\n    def on_start(self, ctx):\n        ctx.set_predicate(lambda message: True)\n").unwrap();
        let module =
            PythonModule::for_model(&fixture.0, "Solution", PythonOptions::default()).unwrap();
        let (process, _) = module.create_started("[]", None).unwrap();
        let large = Message::new(
            "LARGE",
            format!("\"{}\"", "x".repeat(PredicateCache::BYTE_LIMIT)),
        );
        for _ in 0..2 {
            assert!(process.accepts(&large, Some("peer")).unwrap());
        }
        assert!(process
            .predicates
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .entries
            .is_empty());
        let a = Message::new(
            "A",
            format!("\"{}\"", "x".repeat(PredicateCache::BYTE_LIMIT / 2)),
        );
        let b = Message::new("B", a.data.clone());
        for message in [&a, &b, &a] {
            assert!(process.accepts(message, Some("peer")).unwrap());
            assert!(
                process.predicates.as_ref().unwrap().lock().unwrap().bytes
                    <= PredicateCache::BYTE_LIMIT
            );
        }
        assert_eq!(module.statistics().unwrap().predicate_calls, 5);
        assert!(process.accepts(&a, Some("peer")).unwrap());
        assert_eq!(module.statistics().unwrap().predicate_calls, 5);
    }

    #[test]
    fn predicate_queries_follow_installation_removal_and_cached_branches() {
        let fixture = Fixture::new();
        std::fs::write(&fixture.0, "class Solution:\n    def on_timer(self, name, ctx):\n        ctx.set_predicate((lambda message: message.type == 'YES') if name == 'set' else None)\n").unwrap();
        let module =
            PythonModule::for_model(&fixture.0, "Solution", PythonOptions::default()).unwrap();
        let source = module.create("[]").unwrap();
        let yes = Message::new("YES", "{}");
        let no = Message::new("NO", "{}");
        assert!(source.accepts(&no, None).unwrap());
        for _ in 0..2 {
            let (filtered, _) = source.fork_on_timer("set", None).unwrap();
            assert!(filtered.accepts(&yes, None).unwrap());
            assert!(!filtered.accepts(&no, None).unwrap());
            let (unfiltered, _) = filtered.fork_on_timer("clear", None).unwrap();
            assert!(unfiltered.accepts(&no, None).unwrap());
            assert!(!filtered.accepts(&no, None).unwrap());
        }
        assert!(module.statistics().unwrap().transition_cache_hits > 0);
    }

    #[test]
    fn cache_limits_bound_retention_and_preserve_evicted_transitions() {
        let fixture = Fixture::new();
        for bytes in [1, CachePolicy::MODEL.bytes] {
            let policy = CachePolicy { entries: 1, bytes };
            let module =
                PythonModule::load(&fixture.0, "Solution", PythonOptions::default(), policy)
                    .unwrap();
            let original = module.create("[]").unwrap();
            for sender in ["a", "b", "a"] {
                let (_, actions) = original
                    .fork_on_message(&Message::new("M", "{}"), sender, None)
                    .unwrap();
                let Action::Local { message } = &actions[0] else {
                    panic!("expected local output");
                };
                assert_eq!(
                    message.string_field("text").unwrap().as_deref(),
                    Some(sender)
                );
            }
            let stats = module.statistics().unwrap();
            assert_eq!(stats.callbacks, 3);
            assert_eq!(stats.transition_cache_hits, 0);
            assert!(stats.transition_cache_entries <= policy.entries as u64);
            assert!(stats.transition_cache_bytes <= policy.bytes as u64);
            if bytes == 1 {
                assert_eq!(stats.transition_cache_entries, 0);
            }
            drop(original);
            module.clear_transition_cache().unwrap();
            assert_eq!(module.statistics().unwrap().live_states, 0);
        }
    }

    #[test]
    fn eviction_preserves_client_states_without_retaining_an_unbounded_index() {
        let fixture = Fixture::new();
        let module = PythonModule::load(
            &fixture.0,
            "Solution",
            PythonOptions::default(),
            CachePolicy {
                entries: 1,
                bytes: CachePolicy::MODEL.bytes,
            },
        )
        .unwrap();
        let source = module.create("[]").unwrap();
        let input = Message::new("M", "{}");
        let held: Vec<_> = (0..40)
            .map(|index| {
                source
                    .fork_on_message(&input, &index.to_string(), None)
                    .unwrap()
                    .0
            })
            .collect();
        let before = module.statistics().unwrap();
        assert_eq!(before.live_states, 41); // The source and client-held snapshots.
        assert_eq!(before.transition_cache_entries, 1);
        let (again, actions) = source.fork_on_message(&input, "0", None).unwrap();
        let Action::Local { message } = &actions[0] else {
            panic!("expected local output");
        };
        assert_eq!(message.string_field("text").unwrap().as_deref(), Some("0"));
        assert!(!Arc::ptr_eq(
            held[0].state.as_ref().unwrap(),
            again.state.as_ref().unwrap()
        ));
        assert_eq!(module.statistics().unwrap().callbacks, before.callbacks + 1);
        module.clear_transition_cache().unwrap();
        for state in &held {
            state.state().unwrap();
        }
        drop((held, source, again));
        assert_eq!(module.statistics().unwrap().live_states, 0);
    }

    #[test]
    fn mutation_detaches_cached_values_and_mutates_unique_values_without_copying() {
        let fixture = Fixture::new();
        std::fs::write(&fixture.0,
            "from anysystem import Process, Message\nclass Solution(Process):\n    def __init__(self):\n        self.values = []\n    def on_message(self, msg, sender, ctx):\n        self.values.append(sender)\n        ctx.send_local(Message('DELIVER', {'text': ','.join(self.values)}))\n").unwrap();
        let module =
            PythonModule::for_model(&fixture.0, "Solution", PythonOptions::default()).unwrap();
        let source = module.create("[]").unwrap();
        let input = Message::new("M", "{}");
        let (mut first, expected) = source.fork_on_message(&input, "a", None).unwrap();
        let (mut sibling, _) = source.fork_on_message(&input, "a", None).unwrap();
        let before = module.statistics().unwrap();
        let actions = first.on_message(&input, "c", None).unwrap();
        let Action::Local { message } = &actions[0] else {
            panic!("expected local output");
        };
        assert_eq!(
            message.string_field("text").unwrap().as_deref(),
            Some("a,c")
        );
        assert_eq!(module.statistics().unwrap().clones, before.clones + 1);
        let (_, actual) = source.fork_on_message(&input, "a", None).unwrap();
        assert_eq!(actual, expected);
        module.clear_transition_cache().unwrap();
        let before = module.statistics().unwrap();
        let actions = sibling.on_message(&input, "d", None).unwrap();
        let Action::Local { message } = &actions[0] else {
            panic!("expected local output");
        };
        assert_eq!(
            message.string_field("text").unwrap().as_deref(),
            Some("a,d")
        );
        assert_eq!(module.statistics().unwrap().clones, before.clones);
        drop((source, first, sibling));
        assert_eq!(module.statistics().unwrap().live_states, 0);
    }

    #[test]
    fn competing_publications_return_the_already_canonical_snapshot() {
        let fixture = Fixture::new();
        let module =
            PythonModule::for_model(&fixture.0, "Solution", PythonOptions::default()).unwrap();
        let source = module.create("[]").unwrap();
        let input = Message::new("M", "{}");
        let (first, actions) = source.fork_on_message(&input, "a", None).unwrap();
        let before = module.statistics().unwrap();
        let independently_computed = first.try_clone().unwrap();
        let key = TransitionKey {
            owner: source.state().unwrap().owner,
            lineage: source.state().unwrap().lineage.unwrap(),
            method: "on_message",
            message: Some(input),
            sender: Some(Arc::from("a")),
            timer: None,
            time: None,
        };
        let (canonical, actual) = module.transition_cache(&key).lock().unwrap().insert(
            key,
            independently_computed,
            actions.clone(),
        );
        assert_eq!(actual.as_ref(), actions);
        assert!(Arc::ptr_eq(
            first.state.as_ref().unwrap(),
            canonical.state.as_ref().unwrap()
        ));
        let after = module.statistics().unwrap();
        assert_eq!(after.clones - before.clones, 1); // Actual work is not hidden.
        assert_eq!(after.transition_cache_hits, before.transition_cache_hits);
        drop((source, first, canonical));
        module.clear_transition_cache().unwrap();
        assert_eq!(module.statistics().unwrap().live_states, 0);
    }
}
