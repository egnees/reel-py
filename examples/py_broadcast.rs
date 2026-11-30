//! Verify delivery of two concurrent inputs by the bundled Python broadcast model.
use reel::{CheckResult, Config, Trace};
use reel_py::{verify, Message, ProcessSpec, PythonModule};
use std::time::Duration;

const NODES: usize = 3;
const MESSAGES: [&str; 2] = ["0", "1"];

fn check(trace: &Trace<'_, Message>) -> CheckResult {
    for process in 0..trace.processes() {
        let mut delivered = [false; MESSAGES.len()];
        for note in trace.annotations(process) {
            if note.value.kind.as_ref() != "DELIVER" {
                continue;
            }
            let text = note.value.string_field("text");
            let index = match &text {
                Ok(Some(text)) => MESSAGES.iter().position(|expected| expected == text),
                _ => None,
            };
            let Some(index) = index else {
                return Err(trace.violation(format!(
                    "node {process} delivered an invalid payload: {text:?}"
                )));
            };
            if delivered[index] {
                return Err(trace.violation(format!(
                    "node {process} delivered {} more than once",
                    MESSAGES[index]
                )));
            }
            delivered[index] = true;
        }
        if delivered.contains(&false) {
            return Err(trace.violation(format!("node {process} is missing a delivery")));
        }
    }
    Ok(())
}

fn hint(trace: &Trace<'_, Message>) -> bool {
    (0..trace.processes()).all(|process| {
        trace
            .annotations(process)
            .filter(|note| note.value.kind.as_ref() == "DELIVER")
            .count()
            == MESSAGES.len()
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args_os().nth(1).map_or_else(
        || std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/broadcast.py"),
        std::path::PathBuf::from,
    );
    let module = PythonModule::for_model(path, "BroadcastProcess", Default::default())?;
    let specs = (0..NODES)
        .map(|tid| ProcessSpec {
            name: tid.to_string(),
            arguments: format!(r#"["{tid}",["0","1","2"]]"#),
            initial: MESSAGES.get(tid).map_or_else(Vec::new, |message| {
                vec![Message::new("SEND", format!(r#"{{"text":"{message}"}}"#))]
            }),
        })
        .collect();
    let processes = reel_py::processes(module.clone(), specs, reel::Channel::Asyn)?;
    let report = verify(
        &processes,
        check,
        hint,
        Config {
            time_limit: Some(Duration::from_secs(30)),
            send_budget: Some(24),
            ..Config::default()
        },
    );
    println!("{report}");
    println!("Python: {:?}", module.statistics()?);
    if !matches!(report.result, verify::Result::Verified) {
        return Err("broadcast verification did not complete successfully; see the report".into());
    }
    Ok(())
}
