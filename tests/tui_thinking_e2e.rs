//! `/thinking` at the process level: the real binary under a pty, the keys a
//! user types, and the run's journal as the witness.
//!
//! A thinking pick typed in a run's view goes to the run, not the session:
//! the hub records it on the run's journal, and the run's next request uses
//! the picked level.

#![cfg(unix)]

mod support;

use std::path::Path;

use serde_json::{Value, json};
use support::tui::Tui;
use support::{MOCK_MODEL, MockProvider, Reply};

/// The key that takes the row in front.
const ENTER: &[u8] = b"\r";
/// The prompt the binary gets on its command line.
const PROMPT: &str = "tell me something";
/// The label the run gets, so the test can see it on screen.
const RUN_LABEL: &str = "thinking-e2e-reader";
/// The label of the run in the status bar, when its view is in front.
const RUN_LABEL_IN_BAR: &str = "[thinking-e2e-reader]";
/// The prompt the run gets, so the test can tell its request from the
/// parent's.
const RUN_PROMPT: &str = "run-marker-42";
/// What the parent answers when its first turn ends.
const ANSWER: &str = "the run is going";
/// The tool the model calls to start a native run.
const SPAWN_TOOL: &str = "spawn";
/// The id of the tool call the model opens.
const TOOL_ID: &str = "toolu_spawn";
/// What the app draws when the run's view is in front.
const TASK_INPUT: &str = "message for this subagent";
/// What the palette offers for `/runs`.
const RUNS_COMMAND: &str = "List background runs and open their tabs";
/// What the app draws when the runs picker is open.
const RUNS_PICKER: &str = " Runs ";
/// What the palette offers for `/thinking`.
const THINKING_COMMAND: &str = "Extended thinking: pick an effort level, or set one directly";

fn args(prompt: &str) -> Vec<String> {
    vec![
        "--trust".to_owned(),
        "--yolo".to_owned(),
        "--model".to_owned(),
        MOCK_MODEL.to_owned(),
        prompt.to_owned(),
    ]
}

fn env(sandbox: &support::Sandbox, provider: &MockProvider) -> Vec<(String, String)> {
    let mut env = sandbox.child_env(provider);
    env.push(("MAKI_TRUECOLOR".to_owned(), "1".to_owned()));
    env.push(("TERM".to_owned(), "xterm-256color".to_owned()));
    env
}

fn start(args: &[String], cwd: &Path, env: &[(String, String)]) -> Option<Tui> {
    let tui = Tui::spawn(args, cwd, env);
    if tui.is_none() {
        eprintln!("skipped: this machine has no pty to show the TUI on");
    }
    tui
}

fn spawn_input() -> Value {
    json!({
        "kind": "agent",
        "description": RUN_LABEL,
        "prompt": RUN_PROMPT,
        "subagent_type": "general",
        "notify": "never",
    })
}

/// The parent's first request starts the run and ends its turn; the run's
/// request stays in flight so the run's view is live.
fn provider_for_run() -> MockProvider {
    let parents = std::sync::atomic::AtomicUsize::new(0);
    MockProvider::serve_with(move |_index, body| {
        let text = body.to_string();
        if text.contains(TOOL_ID) {
            return Reply::Body(support::text_sse(ANSWER));
        }
        if text.contains(RUN_PROMPT) {
            return Reply::Hold;
        }
        if parents.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            return Reply::Body(support::tool_use_sse(TOOL_ID, SPAWN_TOOL, &spawn_input()));
        }
        Reply::Hold
    })
}

fn run_request(provider: &MockProvider) -> Option<usize> {
    provider.requests().iter().position(|request| {
        let text = request.to_string();
        text.contains(RUN_PROMPT) && !text.contains(TOOL_ID)
    })
}

fn journal_records(sandbox: &support::Sandbox) -> Vec<Value> {
    let mut out = Vec::new();
    for path in sandbox.run_journals() {
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        for line in text.lines() {
            if let Ok(value) = serde_json::from_str::<Value>(line) {
                out.push(value);
            }
        }
    }
    out
}

#[test]
fn a_thinking_pick_in_a_run_view_reaches_the_run() {
    let sandbox = support::sandbox();
    let project = support::project();
    let provider = provider_for_run();
    let Some(mut tui) = start(&args(PROMPT), project.path(), &env(&sandbox, &provider)) else {
        return;
    };

    assert!(
        tui.wait_for(ANSWER),
        "the parent's turn ended: {}",
        tui.drawn()
    );
    assert!(
        support::wait_for(|| run_request(&provider).is_some()),
        "the run's request arrived"
    );

    // Open the run's view: the picker opens on it, and its tab takes the
    // keyboard.
    tui.write(b"/runs");
    assert!(
        tui.wait_for(RUNS_COMMAND),
        "the palette offers the runs command: {}",
        tui.drawn()
    );
    tui.write(ENTER);
    assert!(
        tui.wait_for(RUNS_PICKER),
        "the runs picker is open: {}",
        tui.drawn()
    );
    tui.write(ENTER);
    assert!(
        tui.wait_for(TASK_INPUT),
        "the run's view is in front: {}",
        tui.drawn()
    );
    assert!(
        tui.wait_for(RUN_LABEL_IN_BAR),
        "the status bar names the run: {}",
        tui.screen().join("\n")
    );

    // `/thinking high` in the run's view: the pick belongs to the run.
    tui.write(b"/thinking high");
    assert!(
        tui.wait_for(THINKING_COMMAND),
        "the palette offers the thinking command: {}",
        tui.drawn()
    );
    tui.write(ENTER);

    let got = support::wait_for(|| {
        journal_records(&sandbox).iter().any(|record| {
            record.get("t") == Some(&Value::from("thinking"))
                && record.get("thinking").and_then(|t| t.get("level")) == Some(&Value::from("high"))
        })
    });
    assert!(
        got,
        "the pick reached the run's journal: {:?}",
        journal_records(&sandbox)
            .iter()
            .filter(|r| r.get("t") == Some(&Value::from("thinking")))
            .collect::<Vec<_>>()
    );

    // The pick went to a run, not to the session: a record names a handle.
    let thinking: Vec<Value> = journal_records(&sandbox)
        .into_iter()
        .filter(|r| r.get("t") == Some(&Value::from("thinking")))
        .collect();
    assert!(
        thinking.iter().all(|r| r
            .get("handle")
            .and_then(Value::as_str)
            .is_some_and(|h| h.starts_with("ag-"))),
        "a pick target is a run: {thinking:?}"
    );
    // The session's own thinking did not move: the pick never fell through
    // to `App::set_thinking`, which persists the level to the state dir.
    let persisted = saved_thinking(&sandbox);
    assert!(
        persisted.is_empty(),
        "the session's thinking was written: {persisted:?}"
    );
    assert!(tui.alive(), "a pick is not an exit");
}

/// Every `thinking` file under the sandbox's state dirs, with its content.
fn saved_thinking(sandbox: &support::Sandbox) -> Vec<(std::path::PathBuf, String)> {
    fn walk(dir: &Path, out: &mut Vec<(std::path::PathBuf, String)>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.file_name().is_some_and(|name| name == "thinking") {
                let text = std::fs::read_to_string(&path).unwrap_or_default();
                out.push((path, text));
            }
        }
    }
    let mut out = Vec::new();
    walk(&sandbox.state_dir(), &mut out);
    out
}
