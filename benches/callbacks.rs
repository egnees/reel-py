//! Allocation and time measurements for repeated, cached adapter transitions.
use reel::{Channel, Context, Event, Input, Process};
use reel_py::{Envelope, Message, ProcessSpec, PythonModule};
use std::{hint::black_box, time::Instant};

#[global_allocator]
static ALLOCATOR: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;

fn main() {
    let directory = std::env::temp_dir().join(format!("reel-py-bench-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("solution.py");
    std::fs::write(&path, "from anysystem import Process, Message\nclass Echo(Process):\n    def on_message(self, msg, sender, ctx):\n        ctx.send(msg, '0')\n        ctx.send_local(msg)\n").unwrap();
    let module = PythonModule::for_model(path, "Echo", Default::default()).unwrap();
    let mut process = reel_py::processes(
        module.clone(),
        vec![ProcessSpec {
            name: "0".into(),
            arguments: "[]".into(),
            initial: vec![],
        }],
        Channel::Asyn,
    )
    .unwrap()
    .remove(0);
    let mut output = Vec::with_capacity(2);
    process
        .step(Input::Start, &mut Context::new(&mut output))
        .unwrap();
    let message = Envelope::Network {
        sender: "0".into(),
        message: Message::new("VALUE", "{}"),
    };
    process
        .clone()
        .step(Input::Received(&message), &mut Context::new(&mut output))
        .unwrap();
    output.clear();
    let before = module.statistics().unwrap();
    let region = stats_alloc::Region::new(ALLOCATOR);
    let start = Instant::now();
    const ITERATIONS: usize = 20_000;
    for _ in 0..ITERATIONS {
        let mut branch = process.clone();
        branch
            .step(Input::Received(&message), &mut Context::new(&mut output))
            .unwrap();
        assert!(matches!(
            &output[..],
            [Event::Send { .. }, Event::Annotate(_)]
        ));
        black_box(&output);
        output.clear();
    }
    let elapsed = start.elapsed();
    let allocations = region.change();
    assert!(
        allocations.allocations <= ITERATIONS,
        "at most one successor allocation per cache hit"
    );
    assert_eq!(allocations.reallocations, 0, "the output buffer is reused");
    let after = module.statistics().unwrap();
    assert_eq!(
        after.callbacks, before.callbacks,
        "cache hits must not invoke Python"
    );
    println!("iterations={ITERATIONS} ns/call={:.1} allocations/call={:.1} bytes/call={:.1} reallocations={}",
        elapsed.as_nanos() as f64 / ITERATIONS as f64,
        allocations.allocations as f64 / ITERATIONS as f64,
        allocations.bytes_allocated as f64 / ITERATIONS as f64,
        allocations.reallocations);
    std::fs::remove_dir_all(directory).unwrap();
}
