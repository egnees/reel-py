use crate::{Action, Error, ErrorKind, Message, PythonModule, PythonProcess};
use reel::{Channel, Context, Delay, Event, Input, Process, Receive};
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

struct Clock {
    seconds: f64,
    read: bool,
}

impl Clock {
    fn run<T>(
        ctx: &mut Context<Envelope, Message>,
        callback: impl FnOnce(&mut Vec<Event<Envelope, Message>>, &mut Self) -> T,
    ) -> T {
        ctx.with_external_time(|time, output| {
            let mut clock = Self {
                seconds: time.as_secs_f64(),
                read: false,
            };
            let value = callback(output, &mut clock);
            (value, clock.read)
        })
    }

    fn observe(&mut self, python: &PythonProcess) {
        self.read |= python.state.as_ref().is_some_and(|s| s.time_read);
    }
}

/// Only network messages use the Python filter. Local inputs and active timers
/// remain independently addable; stale timer generations are rejected.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Envelope {
    Network { sender: Arc<str>, message: Message },
    Local(Message),
    Timer { name: Arc<str>, generation: u64 },
}

#[derive(Clone, Debug)]
pub struct ProcessSpec {
    pub name: String,
    /// JSON array of positional constructor arguments.
    pub arguments: String,
    /// External local inputs delivered after on_start, in this order.
    pub initial: Vec<Message>,
}

#[derive(Clone, Default)]
pub struct Diagnostics(Arc<OnceLock<Error>>);
impl Diagnostics {
    pub fn error(&self) -> Option<Error> {
        self.0.get().cloned()
    }
    pub fn check(&self) -> Result<(), Error> {
        self.error().map_or(Ok(()), Err)
    }
    fn record(&self, error: Error) {
        let _ = self.0.set(error);
    }
}

/// A Python model process with independent state and named timers.
/// Creating model processes requires PythonModule::for_model's purity contract.
#[derive(Clone)]
pub struct PythonProcessAdapter {
    module: PythonModule,
    python: Option<Arc<PythonProcess>>,
    specs: Arc<[ProcessSpec]>,
    destinations: Arc<BTreeMap<String, usize>>,
    tid: usize,
    name: Arc<str>,
    channel: Channel,
    timers: BTreeMap<Arc<str>, u64>,
    next_timer: u64,
    diagnostics: Diagnostics,
    failed: Option<Error>,
}

pub fn processes(
    module: PythonModule,
    specs: Vec<ProcessSpec>,
    channel: Channel,
) -> Result<Vec<PythonProcessAdapter>, Error> {
    if !module.allows_callback_memoization() {
        return Err(Error::new(ErrorKind::Execution,
            "Reel processes require PythonModule::for_model and deterministic, equivalent-copy callbacks"));
    }
    let mut destinations = BTreeMap::new();
    for (tid, spec) in specs.iter().enumerate() {
        if destinations.insert(spec.name.clone(), tid).is_some() {
            return Err(Error::new(
                ErrorKind::Execution,
                format!("duplicate process name {:?}", spec.name),
            ));
        }
        crate::json::parse(&spec.arguments)?.array()?;
    }
    let destinations = Arc::new(destinations);
    let specs: Arc<[ProcessSpec]> = specs.into();
    let diagnostics = Diagnostics::default();
    Ok((0..specs.len())
        .map(|tid| PythonProcessAdapter {
            module: module.clone(),
            python: None,
            specs: specs.clone(),
            destinations: destinations.clone(),
            tid,
            name: specs[tid].name.as_str().into(),
            channel,
            timers: BTreeMap::new(),
            next_timer: 0,
            diagnostics: diagnostics.clone(),
            failed: None,
        })
        .collect())
}

impl PythonProcessAdapter {
    pub fn diagnostics(&self) -> Diagnostics {
        self.diagnostics.clone()
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn active_timers(&self) -> impl Iterator<Item = &str> {
        self.timers.keys().map(AsRef::as_ref)
    }

    /// Whether a wrapper using only adapter-generated envelopes can receive
    /// unconditionally in this state. Network sends and local inputs need no
    /// filter without a Python predicate. Once a timer has ever been scheduled,
    /// keep filtering even after cancellation/firing: stale tokens may remain
    /// in the network. Cloned branches retain their own timer history.
    ///
    /// This does not authorize arbitrary externally constructed timer envelopes.
    /// The generic `Process` implementation continues to validate those too.
    pub fn accepts_all_generated_messages(&self) -> bool {
        self.failed.is_none()
            && self.next_timer == 0
            && self
                .python
                .as_ref()
                .is_some_and(|python| !python.has_predicate())
    }

    /// Deliver a local input to this process. For scheduled inputs use
    /// Envelope::Local through Process::step.
    pub fn on_local_message(
        &mut self,
        message: &Message,
        ctx: &mut Context<Envelope, Message>,
    ) -> Result<(), reel::BoxError> {
        Clock::run(ctx, |out, clock| self.local(message, out, clock))
    }

    fn local(
        &mut self,
        message: &Message,
        output: &mut Vec<Event<Envelope, Message>>,
        clock: &mut Clock,
    ) -> Result<(), reel::BoxError> {
        if let Some(error) = self.failed.clone() {
            return self.finish(Err(error), output, clock);
        }
        let Some(python) = self.python.as_mut() else {
            return Err(
                self.infrastructure(Error::new(ErrorKind::Execution, "local input before Start"))
            );
        };
        if let Some(python) = Arc::get_mut(python) {
            let result = python.on_local_message(message, Some(clock.seconds));
            clock.observe(python);
            return self.finish(result, output, clock);
        }
        // Adapter clones pin an immutable snapshot. Detach through the fallible
        // fused operation rather than invoking PythonProcess's public Clone.
        match python.fork_callback_shared(
            "on_local_message",
            Some(message),
            None,
            None,
            Some(clock.seconds),
        ) {
            Ok((python, actions)) => {
                clock.observe(&python);
                self.python = Some(Arc::new(python));
                self.actions(&actions, output)
            }
            Err(error) => self.finish(Err(error), output, clock),
        }
    }

    fn infrastructure(&self, error: Error) -> reel::BoxError {
        self.diagnostics.record(error.clone());
        Box::new(error)
    }
    fn finish(
        &mut self,
        result: Result<Vec<Action>, Error>,
        output: &mut Vec<Event<Envelope, Message>>,
        clock: &mut Clock,
    ) -> Result<(), reel::BoxError> {
        match result {
            Ok(actions) => self.actions(&actions, output),
            Err(error) if error.kind() == ErrorKind::Callback => {
                clock.read |= error.time_read;
                output.push(Event::Fail {
                    message: error.to_string(),
                });
                self.failed = Some(error);
                Ok(())
            }
            Err(error) => Err(self.infrastructure(error)),
        }
    }
    fn actions(
        &mut self,
        actions: &[Action],
        output: &mut Vec<Event<Envelope, Message>>,
    ) -> Result<(), reel::BoxError> {
        for action in actions {
            match action {
                Action::Send { to, message } => {
                    let &dst = self.destinations.get(to).ok_or_else(|| {
                        self.infrastructure(Error::new(
                            ErrorKind::Execution,
                            format!("unknown destination {to:?}"),
                        ))
                    })?;
                    output.push(Event::Send {
                        dst,
                        channel: self.channel,
                        delay: Delay::default(),
                        message: Envelope::Network {
                            sender: self.name.clone(),
                            message: message.clone(),
                        },
                    });
                }
                Action::Local { message } => output.push(Event::Annotate(message.clone())),
                Action::CancelTimer { name } => {
                    self.timers.remove(name.as_str());
                }
                Action::SetTimer { name, delay, once } => {
                    if *once && self.timers.contains_key(name.as_str()) {
                        continue;
                    }
                    let duration = Duration::try_from_secs_f64(*delay).map_err(|e| {
                        self.infrastructure(Error::new(ErrorKind::Execution, e.to_string()))
                    })?;
                    let delay = Delay::new(duration, duration).map_err(|e| {
                        self.infrastructure(Error::new(ErrorKind::Execution, e.to_string()))
                    })?;
                    let generation = self.next_timer;
                    self.next_timer = self.next_timer.checked_add(1).ok_or_else(|| {
                        self.infrastructure(Error::new(
                            ErrorKind::Resource,
                            "timer generation overflow",
                        ))
                    })?;
                    let name: Arc<str> = name.as_str().into();
                    self.timers.insert(name.clone(), generation);
                    output.push(Event::Send {
                        dst: self.tid,
                        channel: Channel::Asyn,
                        delay,
                        message: Envelope::Timer { name, generation },
                    });
                }
            }
        }
        Ok(())
    }
    fn start(
        &mut self,
        output: &mut Vec<Event<Envelope, Message>>,
        clock: &mut Clock,
    ) -> Result<(), reel::BoxError> {
        let result = self
            .module
            .create_started(&self.specs[self.tid].arguments, Some(clock.seconds));
        match result {
            Ok((python, actions)) => {
                clock.observe(&python);
                self.python = Some(Arc::new(python));
                self.actions(&actions, output)?;
            }
            Err(error) => {
                self.finish(Err(error), output, clock)?;
                return Ok(());
            }
        }
        for index in 0..self.specs[self.tid].initial.len() {
            if self.failed.is_some() {
                break;
            }
            let message = self.specs[self.tid].initial[index].clone();
            self.local(&message, output, clock)?;
        }
        Ok(())
    }

    /// Evaluate the receive filter, preserving typed Python errors in diagnostics.
    #[inline]
    pub fn accepts(&self, envelope: &Envelope) -> Result<bool, reel::BoxError> {
        if self.failed.is_some() {
            return Ok(false);
        }
        match envelope {
            Envelope::Timer { name, generation } => Ok(self.timers.get(name) == Some(generation)),
            Envelope::Local(_) => Ok(true),
            Envelope::Network { sender, message } => match &self.python {
                Some(python) => python
                    .accepts(message, Some(sender))
                    .map_err(|error| self.infrastructure(error)),
                None => Ok(false),
            },
        }
    }
}

impl Process for PythonProcessAdapter {
    type Message = Envelope;
    type Annotation = Message;
    fn filter(&self) -> Receive<Self> {
        // Timer validity must still be checked when the user has no predicate.
        Receive::Filter(Self::accepts)
    }
    fn step(
        &mut self,
        input: Input<&Envelope>,
        ctx: &mut Context<Envelope, Message>,
    ) -> Result<(), reel::BoxError> {
        Clock::run(ctx, |out, clock| self.input(input, out, clock))
    }
}

impl PythonProcessAdapter {
    fn input(
        &mut self,
        input: Input<&Envelope>,
        output: &mut Vec<Event<Envelope, Message>>,
        clock: &mut Clock,
    ) -> Result<(), reel::BoxError> {
        if let Some(error) = &self.failed {
            return Err(Box::new(error.clone()));
        }
        if matches!(input, Input::Start) {
            if self.python.is_some() {
                return Err(
                    self.infrastructure(Error::new(ErrorKind::Execution, "process started twice"))
                );
            }
            self.start(output, clock)?;
            return Ok(());
        }
        let Some(python) = &self.python else {
            return Err(self.infrastructure(Error::new(ErrorKind::Execution, "input before Start")));
        };
        let result = match input {
            Input::Received(Envelope::Network { sender, message }) => python.fork_callback_shared(
                "on_message",
                Some(message),
                Some(sender),
                None,
                Some(clock.seconds),
            ),
            Input::Received(Envelope::Local(message)) => python.fork_callback_shared(
                "on_local_message",
                Some(message),
                None,
                None,
                Some(clock.seconds),
            ),
            Input::Received(Envelope::Timer { name, generation }) => {
                if self.timers.get(name) != Some(generation) {
                    return Err(self.infrastructure(Error::new(
                        ErrorKind::Execution,
                        "inactive timer delivered",
                    )));
                }
                self.timers.remove(name);
                python.fork_callback_shared("on_timer", None, None, Some(name), Some(clock.seconds))
            }
            Input::Start => unreachable!(),
        };
        match result {
            Ok((python, actions)) => {
                clock.observe(&python);
                self.python = Some(Arc::new(python));
                self.actions(&actions, output)?;
            }
            Err(error) => self.finish(Err(error), output, clock)?,
        }
        Ok(())
    }
}
