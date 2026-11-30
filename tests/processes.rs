use reel::{Channel, Config, Context, Event, Input, Process, Terminal};
use reel_py::{
    verify, Action, Envelope, Message, ProcessSpec, PythonModule, PythonOptions,
    PythonProcessAdapter,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture(PathBuf);

impl Fixture {
    fn new(source: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "reel-py-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(
            path.join("solution.py"),
            format!("from anysystem import Process, Message\n{source}"),
        )
        .unwrap();
        Self(path)
    }

    fn module(&self) -> PythonModule {
        PythonModule::new(
            self.0.join("solution.py"),
            "Solution",
            PythonOptions::default(),
        )
        .unwrap()
    }

    fn adapter(&self) -> (PythonModule, PythonProcessAdapter) {
        let module = PythonModule::for_model(
            self.0.join("solution.py"),
            "Solution",
            PythonOptions::default(),
        )
        .unwrap();
        let process = reel_py::processes(
            module.clone(),
            vec![ProcessSpec {
                name: "self".into(),
                arguments: "[]".into(),
                initial: vec![],
            }],
            Channel::Asyn,
        )
        .unwrap()
        .pop()
        .unwrap();
        (module, process)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn text(message: &Message) -> String {
    message.string_field("text").unwrap().unwrap()
}

fn local(actions: Vec<Action>) -> Vec<String> {
    actions
        .into_iter()
        .filter_map(|action| match action {
            Action::Local { message } => Some(text(&message)),
            _ => None,
        })
        .collect()
}

fn step(
    process: &mut PythonProcessAdapter,
    input: Input<&Envelope>,
) -> Vec<Event<Envelope, Message>> {
    let mut output = Vec::new();
    process.step(input, &mut Context::new(&mut output)).unwrap();
    output
}

fn annotations(output: Vec<Event<Envelope, Message>>) -> Vec<String> {
    output
        .into_iter()
        .filter_map(|event| match event {
            Event::Annotate(message) => Some(text(&message)),
            _ => None,
        })
        .collect()
}

fn sent(output: Vec<Event<Envelope, Message>>) -> Vec<Envelope> {
    output
        .into_iter()
        .filter_map(|event| match event {
            Event::Send { message, .. } => Some(message),
            _ => None,
        })
        .collect()
}

#[test]
fn closure_predicates_follow_the_cloned_process_and_cache_queries() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def __init__(self): self.value = 'a'
    def on_start(self, ctx):
        ctx.set_predicate(lambda msg: msg['text'] == self.value)
    def on_message(self, msg, sender, ctx): self.value = 'b'
"#,
    );
    let module = fixture.module();
    let mut original = module.create("[]").unwrap();
    original.on_start(None).unwrap();
    let mut branch = original.clone();
    let a = Message::new("X", r#"{"text":"a"}"#);
    let b = Message::new("X", r#"{"text":"b"}"#);
    for _ in 0..10 {
        assert!(original.accepts(&a, Some("sender")).unwrap());
    }
    assert_eq!(module.statistics().unwrap().predicate_calls, 1);
    branch.on_message(&a, "sender", None).unwrap();
    assert!(original.accepts(&a, Some("sender")).unwrap());
    assert!(!original.accepts(&b, Some("sender")).unwrap());
    assert!(!branch.accepts(&a, Some("sender")).unwrap());
    assert!(branch.accepts(&b, Some("sender")).unwrap());
}

#[test]
fn callbacks_actions_clock_and_frozen_send_payloads() {
    let fixture = Fixture::new(
        r#"
import os
print('module noise')
os.write(1, b'raw noise')
class Solution(Process):
    def on_local_message(self, msg, ctx):
        ctx.send_local(Message('LOCAL', {'text': msg['text']}))
        ctx.set_timer('tick', 1)
        ctx.cancel_timer('old')
        ctx.set_timer_once('once', 2)
        ctx.send(msg, 'peer')
        msg['text'] = 'mutated'
    def on_message(self, msg, sender, ctx):
        ctx.send_local(Message('LOCAL', {'text': sender + ':' + msg['text']}))
    def on_timer(self, name, ctx):
        ctx.send_local(Message('LOCAL', {'text': name + ':' + str(ctx.time())}))
"#,
    );
    let module = fixture.module();
    let mut process = module.create("[]").unwrap();
    let actions = process
        .on_local_message(&Message::new("X", r#"{"text":"original"}"#), Some(3.0))
        .unwrap();
    assert!(
        matches!(&actions[0], Action::Send { to, message } if to == "peer" && text(message) == "original")
    );
    assert!(matches!(&actions[1], Action::Local { message } if text(message) == "original"));
    assert!(
        matches!(&actions[2], Action::SetTimer { name, delay: 1.0, once: false } if name == "tick")
    );
    assert!(matches!(&actions[3], Action::CancelTimer { name } if name == "old"));
    assert!(
        matches!(&actions[4], Action::SetTimer { name, delay: 2.0, once: true } if name == "once")
    );
    assert_eq!(
        local(
            process
                .on_message(&Message::new("X", r#"{"text":"value"}"#), "peer", None)
                .unwrap()
        ),
        ["peer:value"]
    );
    assert_eq!(
        local(process.on_timer("tick", Some(4.0)).unwrap()),
        ["tick:4.0"]
    );
}

#[test]
fn timed_graphs_pin_only_python_callbacks_that_observe_time() {
    #[derive(Clone)]
    struct LinkDelays(PythonProcessAdapter);
    impl Process for LinkDelays {
        type Message = Envelope;
        type Annotation = Message;
        fn step(
            &mut self,
            input: Input<&Envelope>,
            ctx: &mut Context<Envelope, Message>,
        ) -> Result<(), reel::BoxError> {
            self.0.step(input, ctx)?;
            for event in ctx.iter_mut() {
                if let Event::Send {
                    message: Envelope::Network { message, .. },
                    delay,
                    ..
                } = event
                {
                    let seconds = match message.kind.as_ref() {
                        "TRIGGER" => (1, 9),
                        "DIRECT" => (5, 5),
                        _ => (1, 1),
                    };
                    *delay = reel::Delay::new(
                        Duration::from_secs(seconds.0),
                        Duration::from_secs(seconds.1),
                    )?;
                }
            }
            Ok(())
        }
    }
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def __init__(self, name, read):
        self.name, self.read = name, read
    def on_start(self, ctx):
        if self.name == '0':
            ctx.send(Message('TRIGGER', {}), '1')
            ctx.send(Message('DIRECT', {}), '2')
    def on_message(self, msg, sender, ctx):
        if self.name == '1':
            if self.read: ctx.time()
            ctx.send(Message('RELAY', {}), '2')
        else:
            ctx.send_local(Message('SEEN', {'text': msg.type}))
"#,
    );
    for read in [false, true] {
        let module = PythonModule::for_model(
            fixture.0.join("solution.py"),
            "Solution",
            Default::default(),
        )
        .unwrap();
        let specs = (0..3)
            .map(|p| ProcessSpec {
                name: p.to_string(),
                arguments: format!(r#"["{p}",{read}]"#),
                initial: vec![],
            })
            .collect();
        let processes: Vec<_> = reel_py::processes(module.clone(), specs, Channel::Asyn)
            .unwrap()
            .into_iter()
            .map(LinkDelays)
            .collect();
        let root = reel::Checkpoint::new(&processes).unwrap();
        for run in 0..2 {
            let before = module.statistics().unwrap().transition_cache_hits;
            let mut orders = std::collections::BTreeSet::new();
            let report = root.timed(Config::default(), |cp, _| {
                let order: Vec<_> = cp
                    .execution()
                    .annotations(2)
                    .map(|a| text(a.value))
                    .collect();
                assert!(orders.insert(order));
                reel::Action::Continue
            });
            assert_eq!(report.completion, reel::Completion::Complete, "{report:?}");
            assert!(orders.remove(&vec!["RELAY".into(), "DIRECT".into()]));
            assert_eq!(orders.remove(&vec!["DIRECT".into(), "RELAY".into()]), !read);
            assert!(orders.is_empty());
            if run == 1 {
                assert!(module.statistics().unwrap().transition_cache_hits > before);
            }
        }
    }
}

#[test]
fn timed_simulation_reports_seconds_and_leaves_a_cancelled_deadline_behind() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def on_start(self, ctx):
        ctx.set_timer('late', 20)
        ctx.set_timer('early', 3)
        ctx.set_timer('early', 0.25)
        ctx.set_timer_once('early', 0.125)
    def on_timer(self, name, ctx):
        ctx.cancel_timer('late')
        ctx.send_local(Message('CLOCK', {'text': str(ctx.time())}))
        ctx.send(Message('PING', {}), 'self')
    def on_message(self, message, sender, ctx):
        ctx.send_local(Message('CLOCK', {'text': str(ctx.time())}))
"#,
    );
    let (_, process) = fixture.adapter();
    let root = reel::Checkpoint::new(&[process]).unwrap();
    let end = reel::Simulation::new(17).run_timed(&root, 20).unwrap();
    let clocks: Vec<_> = end
        .execution()
        .annotations(0)
        .map(|a| text(a.value))
        .collect();
    assert_eq!(clocks, ["0.25", "0.25"]);
    assert_eq!(end.time(), Duration::from_millis(250));
}

#[test]
fn timer_dedup_cancel_rearm_and_user_predicate_are_branch_local() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def on_start(self, ctx):
        ctx.set_predicate(lambda msg: False)
        ctx.set_timer('tick', 1000)
        ctx.set_timer('tick', 0)
        ctx.set_timer_once('tick', 1)
        ctx.set_timer('cancelled', 0)
        ctx.cancel_timer('cancelled')
        ctx.set_timer('cancelled', 100)
    def on_timer(self, name, ctx):
        ctx.send_local(Message('FIRED', {'text': name}))
        if name == 'tick': ctx.set_timer('tick', 0)
"#,
    );
    let (_, mut process) = fixture.adapter();
    let timers = sent(step(&mut process, Input::Start));
    assert_eq!(timers.len(), 4);
    assert!(!process.accepts(&timers[0]).unwrap());
    assert!(process.accepts(&timers[1]).unwrap());
    assert!(!process.accepts(&timers[2]).unwrap());
    assert!(process.accepts(&timers[3]).unwrap());
    assert!(!process
        .accepts(&Envelope::Network {
            sender: "other".into(),
            message: Message::new("X", "{}")
        })
        .unwrap());
    assert!(process
        .accepts(&Envelope::Local(Message::new("X", "{}")))
        .unwrap());
    let original = process.clone();
    let output = step(&mut process, Input::Received(&timers[1]));
    let next = sent(output.clone());
    assert_eq!(annotations(output), ["tick"]);
    assert_eq!(next.len(), 1);
    assert_ne!(next[0], timers[1]);
    assert!(!process.accepts(&timers[1]).unwrap());
    assert!(process.accepts(&next[0]).unwrap());
    assert!(original.accepts(&timers[1]).unwrap());
    assert!(!original.accepts(&next[0]).unwrap());
}

#[test]
fn fatal_diagnostics_do_not_change_a_sibling_predicate() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def on_message(self, msg, sender, ctx):
        def accepts(message):
            if msg['broken']: raise ValueError('branch predicate failure')
            return True
        ctx.set_predicate(accepts)
"#,
    );
    let (_, mut process) = fixture.adapter();
    process
        .step(Input::Start, &mut Context::new(&mut Vec::new()))
        .unwrap();
    let envelope = |broken| Envelope::Network {
        sender: "self".into(),
        message: Message::new("M", format!(r#"{{"broken":{broken}}}"#)),
    };
    let mut healthy = process.clone();
    healthy
        .step(
            Input::Received(&envelope(false)),
            &mut Context::new(&mut Vec::new()),
        )
        .unwrap();
    let mut broken = process.clone();
    broken
        .step(
            Input::Received(&envelope(true)),
            &mut Context::new(&mut Vec::new()),
        )
        .unwrap();
    let query = envelope(false);
    assert!(healthy.accepts(&query).unwrap());
    let error = broken.accepts(&query).unwrap_err();
    let python_error = error.downcast_ref::<reel_py::Error>().unwrap();
    assert!(python_error
        .to_string()
        .contains("branch predicate failure"));
    assert!(process.diagnostics().check().is_err());
    // Recording an infrastructure error does not alter another snapshot's model.
    assert!(healthy.accepts(&query).unwrap());
}

#[test]
fn failed_callbacks_cannot_be_continued_and_timeout_kills_the_worker() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def on_start(self, ctx):
        self.modified = True
        raise ValueError('failed callback')
"#,
    );
    let module = fixture.module();
    let mut process = module.create("[]").unwrap();
    assert!(process
        .on_start(None)
        .unwrap_err()
        .to_string()
        .contains("failed callback"));
    assert!(process.on_start(None).is_err());
    assert_eq!(module.statistics().unwrap().callbacks, 1);
    let fixture = Fixture::new(
        "class Solution(Process):\n    def on_start(self, ctx):\n        while True: pass\n",
    );
    let module = PythonModule::new(
        fixture.0.join("solution.py"),
        "Solution",
        PythonOptions {
            timeout: Duration::from_secs(1),
            ..Default::default()
        },
    )
    .unwrap();
    let mut process = module.create("[]").unwrap();
    assert_eq!(
        process.on_start(None).unwrap_err().kind(),
        reel_py::ErrorKind::Resource
    );
    assert!(module.statistics().is_err());
}

#[test]
fn send_budget_retains_the_exact_network_prefix_across_workers() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def on_start(self, ctx):
        ctx.send(Message('FIRST', {}), 'self')
        ctx.send(Message('SECOND', {}), 'self')
"#,
    );
    let (_, process) = fixture.adapter();
    for workers in [1, 2] {
        let report = verify(
            std::slice::from_ref(&process),
            |_| panic!("the send-budget prefix is not a terminal execution"),
            |_| false,
            Config {
                workers,
                send_budget: Some(1),
                ..Default::default()
            },
        );
        assert_eq!(
            report.stats.full + report.stats.blocked + report.stats.errors,
            0
        );
        let verify::Result::SendBudget { execution: saved } = report.result else {
            panic!("expected a send-budget prefix, got {report}");
        };
        assert_eq!(saved.terminal(), Terminal::SendBudget);
        assert_eq!(saved.replay().unwrap().len(), 1);
        let execution = saved.execution();
        assert_eq!(execution.len(), 1);
        let entry = &execution.process(0)[0];
        assert!(matches!(
            entry.operation,
            reel::Operation::Send { dst: 0, .. }
        ));
        assert_eq!(
            execution.message(entry.id).unwrap(),
            &Envelope::Network {
                sender: "self".into(),
                message: Message::new("FIRST", "{}"),
            }
        );
    }
}

/// A scenario can consume local outputs and inject the next local request, as in
/// broadcast reply/after-delivery scenarios, without touching the Python backend.
#[derive(Clone)]
struct ReplyOnDelivery {
    inner: PythonProcessAdapter,
    replied: bool,
}

impl Process for ReplyOnDelivery {
    type Message = Envelope;
    type Annotation = Message;

    fn step(
        &mut self,
        input: Input<&Envelope>,
        output: &mut Context<Envelope, Message>,
    ) -> Result<(), reel::BoxError> {
        self.inner.step(input, output)?;
        if self.inner.name() == "1"
            && !self.replied
            && output
                .iter()
                .any(|event| matches!(event, Event::Annotate(message) if text(message) == "first"))
        {
            self.replied = true;
            self.inner
                .on_local_message(&Message::new("SEND", r#"{"text":"reply"}"#), output)?;
        }
        Ok(())
    }
    fn filter(&self) -> reel::Receive<Self> {
        reel::Receive::Filter(|state, envelope| state.inner.accepts(envelope))
    }
}

#[test]
fn broadcast_reply_scenario_can_read_local_outputs_and_send_new_local_inputs() {
    let fixture = Fixture::new(include_str!("../examples/broadcast.py"));
    let module = PythonModule::for_model(
        fixture.0.join("solution.py"),
        "BroadcastProcess",
        Default::default(),
    )
    .unwrap();
    let processes: Vec<_> = reel_py::processes(
        module.clone(),
        (0..2)
            .map(|tid| ProcessSpec {
                name: tid.to_string(),
                arguments: format!(r#"["{tid}",["0","1"]]"#),
                initial: if tid == 0 {
                    vec![Message::new("SEND", r#"{"text":"first"}"#)]
                } else {
                    vec![]
                },
            })
            .collect(),
        Channel::Asyn,
    )
    .unwrap()
    .into_iter()
    .map(|inner| ReplyOnDelivery {
        inner,
        replied: false,
    })
    .collect();
    let report = verify(
        &processes,
        |trace| {
            for tid in 0..2 {
                let deliveries: Vec<_> = trace
                    .annotations(tid)
                    .map(|note| text(note.value))
                    .collect();
                assert_eq!(deliveries, ["first", "reply"]);
            }
            Ok(())
        },
        |_| false,
        Config {
            workers: 2,
            ..Default::default()
        },
    );
    assert!(
        matches!(report.result, verify::Result::Verified),
        "{report}"
    );
    assert!(report.stats.blocked > 0);
    for process in &processes {
        process.inner.diagnostics().check().unwrap();
    }
    module.clear_transition_cache().unwrap();
    assert_eq!(module.statistics().unwrap().live_states, 0);
}

#[test]
#[ignore = "exhaustive three-node/two-input broadcast regression (5440 terminals)"]
fn current_broadcast_two_concurrent_inputs() {
    let fixture = Fixture::new(include_str!("../examples/broadcast.py"));
    let module = PythonModule::for_model(
        fixture.0.join("solution.py"),
        "BroadcastProcess",
        Default::default(),
    )
    .unwrap();
    let processes = reel_py::processes(
        module.clone(),
        (0..3)
            .map(|tid| ProcessSpec {
                name: tid.to_string(),
                arguments: format!(r#"["{tid}",["0","1","2"]]"#),
                initial: if tid < 2 {
                    vec![Message::new("SEND", format!(r#"{{"text":"{tid}"}}"#))]
                } else {
                    vec![]
                },
            })
            .collect(),
        Channel::Asyn,
    )
    .unwrap();
    let report = verify(
        &processes,
        |trace| {
            for tid in 0..3 {
                let mut deliveries: Vec<_> = trace
                    .annotations(tid)
                    .map(|note| text(note.value))
                    .collect();
                deliveries.sort();
                assert_eq!(deliveries, ["0", "1"]);
            }
            Ok(())
        },
        |_| false,
        Config {
            workers: 1,
            ..Default::default()
        },
    );
    assert!(
        matches!(report.result, verify::Result::Verified),
        "{report}"
    );
    assert_eq!(report.stats.blocked, 5440);
    module.clear_transition_cache().unwrap();
    assert_eq!(module.statistics().unwrap().live_states, 0);
}

#[test]
fn fused_fork_preserves_closure_alias_rng_and_uses_one_request() {
    let fixture = Fixture::new(
        r#"
import random
class Solution(Process):
    def __init__(self):
        self.values = []
        self.alias = self.values
    def on_start(self, ctx):
        values = self.values
        ctx.set_predicate(lambda message: len(values) == message['length'])
    def on_message(self, msg, sender, ctx):
        self.values.append(sender)
        assert self.alias is self.values
        ctx.send_local(Message('DELIVER', {'text': str(random.random())}))
"#,
    );
    let module = fixture.module();
    let mut source = module.create("[]").unwrap();
    source.on_start(None).unwrap();
    let before = module.statistics().unwrap();
    let input = Message::new("M", "{}");
    let (branch, actions) = source.fork_on_message(&input, "other", None).unwrap();
    let after = module.statistics().unwrap();
    // statistics itself is one request; the transition is exactly one more.
    assert_eq!(after.rpc_count - before.rpc_count, 2);
    assert_eq!(after.clones - before.clones, 1);
    assert_eq!(after.callbacks - before.callbacks, 1);
    assert_eq!(after.constructors, before.constructors);
    let mut ordinary = source.try_clone().unwrap();
    assert_eq!(actions, ordinary.on_message(&input, "other", None).unwrap());
    assert!(source
        .accepts(&Message::new("M", r#"{"length":0}"#), None)
        .unwrap());
    assert!(branch
        .accepts(&Message::new("M", r#"{"length":1}"#), None)
        .unwrap());
    assert!(!source
        .accepts(&Message::new("M", r#"{"length":1}"#), None)
        .unwrap());
    drop((source, ordinary, branch));
    assert_eq!(module.statistics().unwrap().live_states, 0);
}

#[test]
fn fused_failures_distinguish_copy_and_callback_and_keep_source_alive() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def __init__(self, broken=False):
        self.broken = broken
        self.count = 0
    def __deepcopy__(self, memo):
        if self.broken:
            raise RuntimeError('copy failure')
        other = object.__new__(type(self))
        other.__dict__ = self.__dict__.copy()
        return other
    def on_message(self, msg, sender, ctx):
        self.count += 1
        raise RuntimeError('callback failure')
    def on_local_message(self, msg, ctx):
        ctx.send_local(Message('DELIVER', {'text': str(self.count)}))
"#,
    );
    let module = fixture.module();
    let message = Message::new("M", "{}");
    let mut source = module.create("[false]").unwrap();
    let broken = module.create("[true]").unwrap();
    let error = source.fork_on_message(&message, "x", None).err().unwrap();
    assert_eq!(error.kind(), reel_py::ErrorKind::Callback);
    let error = broken.fork_on_message(&message, "x", None).err().unwrap();
    assert_eq!(error.kind(), reel_py::ErrorKind::Execution);
    assert_eq!(
        local(source.on_local_message(&message, None).unwrap()),
        ["0"]
    );
    assert_eq!(module.statistics().unwrap().live_states, 2);
    drop((source, broken));
    assert_eq!(module.statistics().unwrap().live_states, 0);
}

#[test]
fn pool_keeps_clones_predicates_and_releases_on_their_original_owner() {
    let fixture = Fixture::new(
        r#"
import os
class Solution(Process):
    def __init__(self):
        self.values = []
    def on_start(self, ctx):
        ctx.set_predicate(lambda message: len(self.values) == message['length'])
    def on_message(self, msg, sender, ctx):
        self.values.append(sender)
        ctx.send_local(Message('DELIVER', {'text': str(os.getpid())}))
"#,
    );
    let module = PythonModule::new(
        fixture.0.join("solution.py"),
        "Solution",
        PythonOptions {
            workers: 3,
            ..Default::default()
        },
    )
    .unwrap();
    let mut owners = Vec::new();
    let mut states = Vec::new();
    for _ in 0..6 {
        let mut state = module.create("[]").unwrap();
        state.on_start(None).unwrap();
        states.push(state);
    }
    let branches = std::thread::scope(|scope| {
        states
            .iter()
            .map(|state| {
                scope.spawn(move || {
                    let (branch, actions) = state
                        .fork_on_message(&Message::new("M", "{}"), "x", None)
                        .unwrap();
                    assert!(branch
                        .accepts(&Message::new("M", r#"{"length":1}"#), None)
                        .unwrap());
                    (branch, local(actions).pop().unwrap())
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|task| task.join().unwrap())
            .collect::<Vec<_>>()
    });
    for (branch, owner) in &branches {
        owners.push(owner.clone());
        let (_, actions) = branch
            .fork_on_message(&Message::new("M", "{}"), "x", None)
            .unwrap();
        assert_eq!(local(actions).as_slice(), std::slice::from_ref(owner));
    }
    assert_ne!(owners[0], owners[1]);
    assert_ne!(owners[1], owners[2]);
    assert_ne!(owners[0], owners[2]);
    assert_eq!(&owners[..3], &owners[3..]);
    let stats = module.statistics().unwrap();
    assert_eq!(stats.constructors, 6);
    assert_eq!(stats.live_states, 12);
    assert!(stats.request_bytes > 0 && stats.response_bytes > 0);
    drop((states, branches));
    assert_eq!(module.statistics().unwrap().live_states, 0);
}

#[test]
fn adapter_core_uses_fused_transition_hook() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def on_start(self, ctx):
        ctx.send(Message('M', {}), 'self')
    def on_message(self, msg, sender, ctx):
        ctx.send_local(Message('DELIVER', {'text': sender}))
"#,
    );
    let (module, mut initial) = fixture.adapter();
    let mut output = Vec::new();
    initial
        .step(Input::Start, &mut Context::new(&mut output))
        .unwrap();
    let message = sent(output).pop().unwrap();
    let before_clone = module.statistics().unwrap();
    let mut branch = initial.clone();
    let before = module.statistics().unwrap();
    assert_eq!(before.clones, before_clone.clones);
    assert_eq!(before.callbacks, before_clone.callbacks);
    assert_eq!(before.rpc_count - before_clone.rpc_count, 1); // statistics only
    let mut output = Vec::new();
    branch
        .step(Input::Received(&message), &mut Context::new(&mut output))
        .unwrap();
    assert_eq!(annotations(output), ["self"]);
    let after = module.statistics().unwrap();
    assert_eq!(after.rpc_count - before.rpc_count, 2);
    assert_eq!(after.clones - before.clones, 1);
    assert_eq!(after.callbacks - before.callbacks, 1);
}

#[test]
fn fused_constructor_start_is_one_request_and_preserves_callback_errors() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def __init__(self, broken=False):
        self.broken = broken
    def on_start(self, ctx):
        ctx.check(not self.broken, 'start failure')
        ctx.send_local(Message('DELIVER', {'text': str(ctx.time())}))
"#,
    );
    let module = fixture.module();
    let before = module.statistics().unwrap();
    let (started, actions) = module.create_started("[false]", Some(2.0)).unwrap();
    assert_eq!(local(actions), ["2.0"]);
    let after = module.statistics().unwrap();
    assert_eq!(after.rpc_count - before.rpc_count, 2);
    assert_eq!(after.constructors - before.constructors, 1);
    assert_eq!(after.callbacks - before.callbacks, 1);
    let error = module.create_started("[true]", None).err().unwrap();
    assert_eq!(error.kind(), reel_py::ErrorKind::Callback);
    assert!(error.to_string().contains("start failure"));
    assert_eq!(module.statistics().unwrap().live_states, 1);
    drop(started);
    assert_eq!(module.statistics().unwrap().live_states, 0);

    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def __init__(self, field): self.field = field
    def on_start(self, ctx):
        if self.field == 'kind': ctx.send_local(Message('\ud800', {}))
        elif self.field == 'to': ctx.send(Message('M', {}), '\ud800')
        else: ctx.set_timer('\ud800', 0)
    def on_timer(self, name, ctx): self.on_start(ctx)
"#,
    );
    let module = fixture.module();
    for field in ["kind", "to", "timer"] {
        let arguments = format!("[\"{field}\"]");
        let source = module.create(&arguments).unwrap();
        let error = module.create_started(&arguments, None).err().unwrap();
        assert_eq!(error.kind(), reel_py::ErrorKind::Callback);
        let error = source.fork_on_timer("tick", None).err().unwrap();
        assert_eq!(error.kind(), reel_py::ErrorKind::Callback);
        // Invalid action strings fail before publication. The interpreter and
        // original handle remain usable; neither failed operation leaks a state.
        assert_eq!(module.statistics().unwrap().live_states, 1);
        drop(source);
        assert_eq!(module.statistics().unwrap().live_states, 0);
    }
}

#[test]
fn transition_cache_skips_ipc_but_public_clone_and_followup_mutation_copy_immediately() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def __init__(self):
        self.values = []
    def on_start(self, ctx):
        ctx.set_predicate(lambda msg: len(self.values) == msg['length'])
    def on_message(self, msg, sender, ctx):
        self.values.append(sender)
        ctx.send_local(Message('DELIVER', {'text': ','.join(self.values)}))
    def on_local_message(self, msg, ctx):
        self.values.append(msg['text'])
        ctx.send_local(Message('DELIVER', {'text': ','.join(self.values)}))
"#,
    );
    let module = PythonModule::for_model(
        fixture.0.join("solution.py"),
        "Solution",
        PythonOptions::default(),
    )
    .unwrap();
    let (source, _) = module.create_started("[]", None).unwrap();
    assert!(source.has_predicate());
    let input = Message::new("M", "{}");
    let (mut first, first_actions) = source.fork_on_message(&input, "a", None).unwrap();
    assert_eq!(local(first_actions), ["a"]);
    let equivalent = source.try_clone().unwrap();
    let before = module.statistics().unwrap();
    assert_eq!(before.transition_cache_misses, 1);
    let mut snapshots = Vec::new();
    for state in [&source, &equivalent] {
        let (branch, actions) = state.fork_on_message(&input, "a", None).unwrap();
        assert_eq!(local(actions), ["a"]);
        snapshots.push(branch);
    }
    let after = module.statistics().unwrap();
    assert_eq!(after.rpc_count - before.rpc_count, 1); // Only statistics.
    assert_eq!(
        after.transition_cache_hits - before.transition_cache_hits,
        2
    );
    assert_eq!(after.callbacks, before.callbacks);
    assert_eq!(after.clones, before.clones);
    let mut explicit_clone = snapshots[0].try_clone().unwrap();
    let cloned = module.statistics().unwrap();
    assert_eq!(cloned.clones - after.clones, 1);
    assert_eq!(cloned.rpc_count - after.rpc_count, 2); // Clone + statistics.
    let note = Message::new("LOCAL", r#"{"text":"b"}"#);
    assert_eq!(local(first.on_local_message(&note, None).unwrap()), ["a,b"]);
    assert_eq!(
        local(explicit_clone.on_local_message(&note, None).unwrap()),
        ["a,b"]
    );
    let has_one = Message::new("M", r#"{"length":1}"#);
    assert!(snapshots
        .iter()
        .all(|snapshot| snapshot.accepts(&has_one, None).unwrap()));
    assert!(source
        .accepts(&Message::new("M", r#"{"length":0}"#), None)
        .unwrap());
    module.clear_transition_cache().unwrap();
    // Eviction releases cache ownership but leaves every returned value valid.
    assert!(snapshots[0].accepts(&has_one, None).unwrap());
    drop((source, equivalent, first, explicit_clone, snapshots));
    assert_eq!(module.statistics().unwrap().live_states, 0);
}

#[test]
fn uncached_roots_share_workers_and_keep_their_own_policy_after_fork_and_clone() {
    let fixture = Fixture::new(
        r#"
import random
class Solution(Process):
    def __init__(self):
        self.count = 0
    def on_message(self, msg, sender, ctx):
        assert msg.type != 'FAIL'
        self.count += 1
        ctx.send_local(Message('VALUE', {'count': self.count, 'draw': random.random(), 'time': ctx.time()}))
"#,
    );
    let (model, _) = fixture.adapter();
    let cached = model.create("[]").unwrap();
    let input = Message::new("OK", "{}");
    let fork = |p: &reel_py::PythonProcess| p.fork_on_message(&input, "peer", Some(7.0)).unwrap();
    let (expected, actions) = fork(&cached);
    let before = model.statistics().unwrap();
    let (root, _) = model
        .without_transition_cache()
        .create_started("[]", None)
        .unwrap();
    let (mut branch, actual) = fork(&root);
    assert_eq!(actual, actions);
    assert_eq!(fork(&root.try_clone().unwrap()).1, actions);
    let second = fork(&expected).1;
    assert_eq!(
        branch.on_message(&input, "peer", Some(7.0)).unwrap(),
        second
    );
    assert!(root
        .fork_on_message(&Message::new("FAIL", "{}"), "peer", Some(7.0))
        .is_err());
    assert_eq!(fork(&root).1, actions);
    let after = model.statistics().unwrap();
    assert_eq!(after.transition_cache_hits, before.transition_cache_hits);
    assert_eq!(
        after.transition_cache_misses,
        before.transition_cache_misses + 1
    ); // expected fork
    assert_eq!(fork(&cached).1, actions);
    assert_eq!(
        model.statistics().unwrap().transition_cache_hits,
        after.transition_cache_hits + 1
    );
}

#[test]
fn transition_cache_concurrent_hits_keep_followup_callbacks_and_failures_independent() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def __init__(self):
        self.values = []
    def on_message(self, msg, sender, ctx):
        ctx.check(sender != 'fail', 'deliberate failure')
        self.values.append(sender)
        ctx.send_local(Message('DELIVER', {'text': ','.join(self.values)}))
    def on_local_message(self, msg, ctx):
        self.values.append(msg['text'])
        ctx.send_local(Message('DELIVER', {'text': ','.join(self.values)}))
"#,
    );
    let module = PythonModule::for_model(
        fixture.0.join("solution.py"),
        "Solution",
        PythonOptions::default(),
    )
    .unwrap();
    let source = module.create("[]").unwrap();
    let input = Message::new("M", "{}");
    // Populate once; all workers should obtain a shared immutable snapshot.
    drop(source.fork_on_message(&input, "a", None).unwrap());
    std::thread::scope(|scope| {
        for index in 0..8 {
            let source = &source;
            let input = &input;
            scope.spawn(move || {
                let (mut branch, actions) = source.fork_on_message(input, "a", None).unwrap();
                assert_eq!(local(actions), ["a"]);
                let suffix = index.to_string();
                let note = Message::new("LOCAL", format!(r#"{{"text":"{suffix}"}}"#));
                assert_eq!(
                    local(branch.on_local_message(&note, None).unwrap()),
                    [format!("a,{suffix}")]
                );
            });
        }
    });
    let before = module.statistics().unwrap();
    for _ in 0..2 {
        let error = source.fork_on_message(&input, "fail", None).err().unwrap();
        assert_eq!(error.kind(), reel_py::ErrorKind::Callback);
    }
    let after = module.statistics().unwrap();
    assert_eq!(after.callbacks - before.callbacks, 2);
    let (_, actions) = source.fork_on_message(&input, "a", None).unwrap();
    assert_eq!(local(actions), ["a"]);
    assert!(after.transition_cache_entries <= 4096);
    module.clear_transition_cache().unwrap();
    drop(source);
    assert_eq!(module.statistics().unwrap().live_states, 0);
}

#[test]
fn generic_adapter_rejects_general_modules_even_without_a_python_predicate() {
    let fixture = Fixture::new("class Solution(Process): pass\n");
    let error = reel_py::processes(
        fixture.module(),
        vec![ProcessSpec {
            name: "self".into(),
            arguments: "[]".into(),
            initial: vec![],
        }],
        Channel::Asyn,
    )
    .err()
    .expect("general modules cannot implement a pure model process");
    assert_eq!(error.kind(), reel_py::ErrorKind::Execution);
    assert!(error.to_string().contains("for_model"));
    let (_, model) = fixture.adapter();
    // Even without a user predicate, the model must reject stale timer tokens.
    assert!(matches!(model.filter(), reel::Receive::Filter(_)));
}

#[test]
fn general_copy_hooks_remain_observable_and_predicate_caches_independent() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def __init__(self):
        self.value = 0
    def __deepcopy__(self, memo):
        result = object.__new__(type(self))
        result.value = self.value + 1
        memo[id(self)] = result
        return result
    def on_start(self, ctx):
        ctx.set_predicate(lambda msg: msg['value'] == self.value)
    def on_message(self, msg, sender, ctx):
        ctx.send_local(Message('DELIVER', {'text': str(self.value)}))
"#,
    );
    let module = fixture.module();
    let mut original = module.create("[]").unwrap();
    original.on_start(None).unwrap();
    let zero = Message::new("M", r#"{"value":0}"#);
    let one = Message::new("M", r#"{"value":1}"#);
    assert!(original.accepts(&zero, None).unwrap());
    assert!(!original.accepts(&one, None).unwrap());
    let cloned = original.try_clone().unwrap();
    assert!(!cloned.accepts(&zero, None).unwrap());
    assert!(cloned.accepts(&one, None).unwrap());
    assert!(original.accepts(&zero, None).unwrap());
    let before = module.statistics().unwrap();
    for _ in 0..2 {
        let (_, actions) = original.fork_on_message(&zero, "a", None).unwrap();
        assert_eq!(local(actions), ["1"]);
    }
    let after = module.statistics().unwrap();
    assert_eq!(after.clones - before.clones, 2);
    assert_eq!(after.callbacks - before.callbacks, 2);
    assert_eq!(after.transition_cache_hits, 0);
}

#[test]
fn verification_rejects_tail_proof_after_a_speculative_predicate_error() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def on_start(self, ctx):
        for value in range(3):
            ctx.send(Message('M', {'value': value}), 'self')
    def on_message(self, msg, sender, ctx):
        def broken(message):
            raise ValueError('tail predicate failure')
        ctx.set_predicate(broken)
"#,
    );
    let module = PythonModule::for_model(
        fixture.0.join("solution.py"),
        "Solution",
        PythonOptions::default(),
    )
    .unwrap();
    let processes = reel_py::processes(
        module,
        vec![ProcessSpec {
            name: "self".into(),
            arguments: "[]".into(),
            initial: vec![],
        }],
        Channel::Asyn,
    )
    .unwrap();
    let report = verify(
        &processes,
        |_| Ok(()),
        |_| true,
        Config {
            workers: 4,
            ..Default::default()
        },
    );
    let verify::Result::Error { error } = report.result else {
        panic!("predicate failure must not become a proof, got {report}");
    };
    assert!(matches!(error, reel::CheckError::Infrastructure { .. }));
    assert!(error.message().contains("tail predicate failure"));
    assert_eq!(report.stats.receive_tail_pruned, 0);
}

#[test]
fn verification_quiet_tail_hint_preserves_python_outputs() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def on_start(self, ctx):
        ctx.send_local(Message('READY', {}))
        for value in range(3): ctx.send(Message('M', {'value': value}), 'self')
    def on_message(self, msg, sender, ctx):
        pass
"#,
    );
    for workers in [1, 4] {
        for hinted in [false, true] {
            let (module, process) = fixture.adapter();
            let report = verify(
                std::slice::from_ref(&process),
                |trace| {
                    let mut notes = trace.annotations(0);
                    assert_eq!(notes.next().unwrap().value.kind.as_ref(), "READY");
                    assert!(notes.next().is_none());
                    Ok(())
                },
                |_| hinted,
                reel::Config {
                    workers,
                    ..Default::default()
                },
            );
            assert!(
                matches!(report.result, verify::Result::Verified),
                "{report}"
            );
            if hinted {
                assert!(report.stats.receive_tail_pruned > 0);
            } else {
                assert_eq!(report.stats.blocked, 6);
            }
            assert_eq!(module.statistics().unwrap().constructors, 1);
            let mut initial = process;
            assert_eq!(sent(step(&mut initial, Input::Start)).len(), 3);
        }
    }
}

#[test]
fn verification_premature_hint_keeps_late_python_failures_and_replayable_witnesses() {
    for effect in [
        "ctx.send_local(Message('BAD', {}))",
        "ctx.check(False, 'late failure')",
    ] {
        let fixture = Fixture::new(&format!(
            r#"
class Solution(Process):
    def on_start(self, ctx):
        self.count = 0
        for value in range(3): ctx.send(Message('M', {{'text': str(value)}}), 'self')
    def on_message(self, msg, sender, ctx):
        self.count += 1
        if self.count == 2: {effect}
"#,
        ));
        let mut expected = None;
        for workers in [1, 4] {
            let (_, process) = fixture.adapter();
            let report = verify(
                &[process],
                |trace| {
                    if trace
                        .annotations(0)
                        .any(|note| note.value.kind.as_ref() == "BAD")
                    {
                        Err(trace.violation("late output"))
                    } else {
                        Ok(())
                    }
                },
                |_| true,
                reel::Config {
                    workers,
                    ..Default::default()
                },
            );
            let verify::Result::Violated { execution, error } = report.result else {
                panic!("expected a violation, got {report}");
            };
            assert!(error.is_violation());
            assert!(error.message().contains("late"));
            if effect.contains("ctx.check") {
                let view = execution.execution();
                assert_eq!(execution.terminal(), Terminal::Error);
                assert!(view.events().any(|entry| view
                    .error(entry.id)
                    .is_some_and(|error| error.contains("late failure"))));
            }
            let history = execution.to_string();
            if let Some(expected) = &expected {
                assert_eq!(&history, expected);
            } else {
                expected = Some(history);
            }
            assert_eq!(execution.replay().unwrap().len(), 1);
            reel::with_trace(execution.execution(), |trace| {
                if effect.contains("send_local") {
                    assert!(trace
                        .annotations(0)
                        .any(|note| note.value.kind.as_ref() == "BAD"));
                }
            });
        }
    }
}

#[test]
fn verification_reports_typed_python_infrastructure_errors_without_a_witness() {
    use std::error::Error as _;
    for source in [
        r#"
class Solution(Process):
    def on_start(self, ctx):
        ctx.send(Message('M', {}), 'self')
        def broken(msg): raise ValueError('predicate failure')
        ctx.set_predicate(broken)
"#,
        r#"
class Solution(Process):
    def on_start(self, ctx):
        self.generator = (x for x in [1, 2])
        ctx.send(Message('M', {}), 'self')
"#,
        r#"
class Solution(Process):
    def on_start(self, ctx):
        ctx.send(Message('M', {}), 'unknown')
"#,
    ] {
        let fixture = Fixture::new(source);
        for workers in [1, 4] {
            let (_, process) = fixture.adapter();
            let report = verify(
                &[process],
                |_| Ok(()),
                |_| true,
                reel::Config {
                    workers,
                    ..Default::default()
                },
            );
            let verify::Result::Error { error } = report.result else {
                panic!("expected an infrastructure error, got {report}");
            };
            assert!(matches!(error, reel::CheckError::Infrastructure { .. }));
            let python = error
                .source()
                .unwrap()
                .downcast_ref::<reel_py::Error>()
                .unwrap();
            assert_ne!(python.kind(), reel_py::ErrorKind::Callback);
        }
    }

    let fixture =
        Fixture::new("class Solution(Process):\n    def on_local_message(self, msg, ctx): pass\n");
    let (module, _) = fixture.adapter();
    let source = module.create("[]").unwrap();
    let invalid = Message::new("M", "not JSON");
    let before = module.statistics().unwrap().callbacks;
    let error = source.fork_on_local_message(&invalid, None).err().unwrap();
    assert_eq!(error.kind(), reel_py::ErrorKind::Execution);
    assert_eq!(module.statistics().unwrap().callbacks, before);
    let process = reel_py::processes(
        module,
        vec![ProcessSpec {
            name: "self".into(),
            arguments: "[]".into(),
            initial: vec![invalid],
        }],
        Channel::Asyn,
    )
    .unwrap();
    let report = verify(&process, |_| Ok(()), |_| false, Config::default());
    assert!(
        matches!(report.result, verify::Result::Error { .. }),
        "invalid external JSON must not become a model violation: {report}"
    );
}

#[test]
fn verification_preserves_clone_behavior_or_rejects_unsupported_state() {
    for case in [
        "ordered_dict",
        "hash_set",
        "hash_dict",
        "property",
        "builtin",
        "lru_cache",
        "__doc__",
        "__module__",
        "random",
        "recursive_factory",
        "array_subclass",
        "decimal_subclass",
        "container_override",
        "custom_reducer",
        "empty_dictionary",
        "slot_get",
        "slot_set",
        "__name__",
        "__qualname__",
    ] {
        let source = match case {
            "ordered_dict" => r#"
from collections import OrderedDict
class Solution(Process):
    def __init__(self):
        self.record = OrderedDict()
        self.alias = self.record.__dict__
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        self.record.changed = 1
        ctx.check(not self.alias, 'dictionary alias must see the change')
"#
            .to_owned(),
            "hash_set" | "hash_dict" => r#"
class Solution(Process):
    def __init__(self):
        self.value = 1
        self.keys = CONTAINER
    def __hash__(self): return getattr(self, 'value', 0)
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        ctx.check(self not in self.keys, 'hash container must retain membership')
"#
            .replace(
                "CONTAINER",
                if case == "hash_set" {
                    "{self}"
                } else {
                    "{self: 'stored'}"
                },
            ),
            "property" => r#"
class Solution(Process):
    def __init__(self):
        self.value = 0
        self.view = property(lambda _: self.value)
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        self.value = 1
        ctx.check(self.view.fget(None) == 0, 'getter must see the changed value')
"#
            .to_owned(),
            "builtin" => r#"
class SpecialList(list):
    def append(self, value): super().append(value * 10)
class Solution(Process):
    def __init__(self):
        self.values = SpecialList()
        self.put = list.append.__get__(self.values, SpecialList)
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        self.put(1)
        ctx.check(self.values == [10], 'saved builtin must append the original value')
"#
            .to_owned(),
            "lru_cache" => r#"
import functools
class Solution(Process):
    def __init__(self):
        self.value = 0
        self.memo = functools.lru_cache(None)(lambda: self.value)
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        self.value = 1
        self.memo.cache_clear()
        ctx.check(self.memo() == 0, 'cached closure must read value=1')
"#
            .to_owned(),
            "__doc__" | "__module__" => r#"
class Solution(Process):
    def __init__(self):
        self.items = []
        def function(): pass
        setattr(function, 'FIELD', self.items)
        self.function = function
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        getattr(self.function, 'FIELD').append(1)
        ctx.check(not self.items, 'function metadata must alias process.items')
"#
            .replace("FIELD", case),
            "random" => r#"
import random
class Solution(Process):
    def __init__(self):
        self.rng = random.Random(1)
        self.rng.tags = ['ready']
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        ctx.check(not hasattr(self.rng, 'tags'), 'copied RNG must retain tags')
"#
            .to_owned(),
            "recursive_factory" => r#"
from collections import defaultdict
class Solution(Process):
    def __init__(self):
        values = defaultdict(lambda: values)
        self.values = values
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        self.values['self']['changed'] = True
        ctx.check('changed' not in self.values, 'recursive factory must change its own dictionary')
"#
            .to_owned(),
            "array_subclass" => r#"
import array
class Buffer(array.array): pass
class Solution(Process):
    def __init__(self):
        self.buffer = Buffer('i', [1])
        self.buffer.tags = ['ready']
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        ctx.check(not hasattr(self.buffer, 'tags'), 'a copied buffer must retain tags')
"#
            .to_owned(),
            "decimal_subclass" => r#"
from decimal import Decimal
class Amount(Decimal): pass
class Solution(Process):
    def __init__(self):
        self.amount = Amount('1')
        self.amount.tags = []
        self.tags = self.amount.tags
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        self.amount.tags.append(1)
        ctx.check(not self.tags, 'a copied amount must preserve the tags alias')
"#
            .to_owned(),
            "container_override" => r#"
class Values(list):
    def append(self, value): super().append(value * 10)
class Solution(Process):
    def __init__(self): self.values = Values([1])
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        ctx.check(self.values != [1], 'copied container must retain original contents')
"#
            .to_owned(),
            "custom_reducer" => r#"
class Values(list):
    def append(self, value): super().append(value * 10)
    def __reduce_ex__(self, protocol):
        return (type(self), (), None, iter(value // 10 for value in self))
class Solution(Process):
    def __init__(self):
        self.values = Values()
        self.values.append(1)
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        ctx.check(self.values != [10], 'custom reducer must preserve the contents')
"#
            .to_owned(),
            "__name__" | "__qualname__" => r#"
class Label(str): pass
class Solution(Process):
    def __init__(self):
        self.items = []
        def function(): pass
        label = Label('function')
        label.items = self.items
        setattr(function, 'FIELD', label)
        self.function = function
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        getattr(self.function, 'FIELD').items.append(1)
        ctx.check(not self.items, 'function name metadata must preserve aliases')
"#
            .replace("FIELD", case),
            "empty_dictionary" => r#"
class Empty: pass
class Solution(Process):
    def __init__(self):
        self.record = Empty()
        self.attributes = self.record.__dict__
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        self.record.changed = 1
        ctx.check(not self.attributes, 'empty dictionary must preserve its external alias')
"#
            .to_owned(),
            "slot_get" | "slot_set" => r#"
class SlotGet:
    __slots__ = ('value',)
    def __getattribute__(self, name):
        value = object.__getattribute__(self, name)
        return value + 1 if name == 'value' else value
class SlotSet:
    __slots__ = ('value',)
    def __setattr__(self, name, value): object.__setattr__(self, name, value + 1)
class Solution(Process):
    def __init__(self):
        self.record = SLOT_CLASS()
        self.record.value = 0
    def on_start(self, ctx): ctx.set_timer('tick', 0)
    def on_timer(self, name, ctx):
        ctx.check(self.record.value != 1, 'slot copy must retain the original value')
"#
            .replace(
                "SLOT_CLASS",
                if case == "slot_get" {
                    "SlotGet"
                } else {
                    "SlotSet"
                },
            ),
            _ => unreachable!(),
        };
        let fixture = Fixture::new(&source);
        for workers in [1, 4] {
            let (module, process) = fixture.adapter();
            let mut direct = module.create("[]").unwrap();
            direct.on_start(None).unwrap();
            assert_eq!(
                direct.on_timer("tick", None).unwrap_err().kind(),
                reel_py::ErrorKind::Callback
            );
            let report = verify(
                &[process],
                |_| Ok(()),
                |_| false,
                Config {
                    workers,
                    ..Default::default()
                },
            );
            if matches!(
                case,
                "property"
                    | "hash_set"
                    | "hash_dict"
                    | "lru_cache"
                    | "array_subclass"
                    | "decimal_subclass"
                    | "__name__"
                    | "__qualname__"
            ) {
                let verify::Result::Error { error } = report.result else {
                    panic!("{case} must be rejected instead of sharing branch state: {report}");
                };
                assert!(matches!(error, reel::CheckError::Infrastructure { .. }));
            } else {
                let verify::Result::Violated { error, execution } = report.result else {
                    panic!("{case} must preserve the assertion failure: {report}");
                };
                assert!(error.message().contains("must"));
                if case == "ordered_dict" {
                    assert!(execution.replay().is_ok());
                }
            }
        }
    }
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def on_start(self, ctx): ctx.check(False, '\ud800')
"#,
    );
    let (_, process) = fixture.adapter();
    let report = verify(&[process], |_| Ok(()), |_| false, Config::default());
    let verify::Result::Violated { error, execution } = report.result else {
        panic!("non-scalar exception text must preserve the counterexample: {report}");
    };
    assert!(error.message().contains(r"\ud800"));
    assert!(execution.replay().is_ok());
}

#[test]
fn transition_cache_keys_include_complete_callback_inputs() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def on_message(self, msg, sender, ctx):
        ctx.send_local(Message('DELIVER', {'text': str((msg.type, msg['delta'], sender, ctx.time()))}))
"#,
    );
    let (module, _) = fixture.adapter();
    let source = module.create("[]").unwrap();
    let input = Message::new("ADD", r#"{"delta":1}"#);
    let (_, expected) = source.fork_on_message(&input, "other", Some(0.0)).unwrap();
    let before = module.statistics().unwrap();
    let (_, repeated) = source.fork_on_message(&input, "other", Some(0.0)).unwrap();
    assert_eq!(expected, repeated);
    assert_eq!(module.statistics().unwrap().callbacks, before.callbacks);
    for (message, sender, time) in [
        (input.clone(), "other", -0.0),
        (input.clone(), "different", 0.0),
        (Message::new("OTHER", r#"{"delta":1}"#), "other", 0.0),
        (Message::new("ADD", r#"{"delta":2}"#), "other", 0.0),
    ] {
        let (_, actions) = source
            .fork_on_message(&message, sender, Some(time))
            .unwrap();
        assert_ne!(actions, expected);
    }
    assert_eq!(module.statistics().unwrap().callbacks, before.callbacks + 4);
}

#[test]
fn failed_mutation_copy_preserves_the_cached_state_and_its_siblings() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def __init__(self):
        self.count = 0
    def __deepcopy__(self, memo):
        if self.count:
            raise RuntimeError('cannot copy successor')
        result = object.__new__(type(self))
        result.count = self.count
        memo[id(self)] = result
        return result
    def on_message(self, msg, sender, ctx):
        self.count += 1
        ctx.set_predicate(lambda message: self.count == message['count'])
        ctx.send_local(Message('DELIVER', {'text': str(self.count)}))
"#,
    );
    let (module, _) = fixture.adapter();
    let source = module.create("[]").unwrap();
    let input = Message::new("M", r#"{"count":1}"#);
    let (mut first, expected) = source.fork_on_message(&input, "a", None).unwrap();
    let (sibling, _) = source.fork_on_message(&input, "a", None).unwrap();
    let before = module.statistics().unwrap();
    let error = first.on_message(&input, "b", None).unwrap_err();
    assert_eq!(error.kind(), reel_py::ErrorKind::Execution);
    assert!(error.to_string().contains("cannot copy successor"));
    assert_eq!(module.statistics().unwrap().callbacks, before.callbacks);
    assert!(first.accepts(&input, None).unwrap());
    assert!(sibling.accepts(&input, None).unwrap());
    let (cached, actions) = source.fork_on_message(&input, "a", None).unwrap();
    assert_eq!(actions, expected);
    assert!(cached.accepts(&input, None).unwrap());
    drop((source, first, sibling, cached));
    module.clear_transition_cache().unwrap();
    assert_eq!(module.statistics().unwrap().live_states, 0);
}

#[test]
fn equal_value_states_reuse_transitions_without_changing_general_callback_outputs() {
    let fixture = Fixture::new(
        r#"
class Solution(Process):
    def __init__(self):
        self.items = []
        self.alias = self.items
    def on_message(self, msg, sender, ctx):
        if msg.type == 'ADD':
            self.items.append(sender)
        elif msg.type == 'RESET':
            self.items.clear()
        ctx.send_local(Message('DELIVER', {'text': str(self.alias)}))
"#,
    );
    let general = fixture.module();
    let (model, _) = fixture.adapter();
    let mut expected = general.create("[]").unwrap();
    let mut actual = model.create("[]").unwrap();
    for kind in ["ADD", "RESET", "READ", "ADD", "RESET", "READ"] {
        let message = Message::new(kind, "{}");
        let (next_expected, outputs) = expected.fork_on_message(&message, "a", None).unwrap();
        let (next_actual, cached_outputs) = actual.fork_on_message(&message, "a", None).unwrap();
        assert_eq!(outputs, cached_outputs);
        expected = next_expected;
        actual = next_actual;
    }
    let stats = model.statistics().unwrap();
    assert!(stats.semantic_merges > 0);
    assert!(stats.callbacks < general.statistics().unwrap().callbacks);
    assert_eq!(general.statistics().unwrap().semantic_merges, 0);
}
