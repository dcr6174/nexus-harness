//! CLI integration tests: run the real `nexus` binary.

use std::process::{Command, Output};

use nexus_core::config::NexusConfig;
use nexus_gateway::{AppState, bind, serve};

fn nexus(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nexus"))
        .args(args)
        .env_remove("NEXUS_CONFIG")
        .env_remove("NEXUS_API_KEY")
        .env("NO_PROXY", "127.0.0.1,localhost")
        .output()
        .expect("run nexus")
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[test]
fn chat_in_process_streams_mock_answer() {
    let out = nexus(&["chat", "--model", "mock", "hello", "world"]);
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert_eq!(stdout(&out), "You said: hello world\n");
    let err = stderr(&out);
    assert!(
        err.contains("provider=mock") && err.contains("finish=Stop"),
        "{err}"
    );
    assert!(err.contains("output_tokens=4"), "{err}");
}

#[test]
fn chat_json_emits_normalized_events() {
    let out = nexus(&["chat", "--json", "hi"]);
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let types: Vec<String> = stdout(&out)
        .lines()
        .map(|l| {
            let v: serde_json::Value = serde_json::from_str(l).expect("json line");
            v["type"].as_str().expect("type").to_string()
        })
        .collect();
    assert_eq!(
        types,
        [
            "started",
            "text_delta",
            "text_delta",
            "text_delta",
            "usage",
            "completed"
        ]
    );
}

#[test]
fn chat_failure_exits_nonzero_with_kind() {
    let out = nexus(&["chat", "--model", "mock-fail-start", "x"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("kind=provider"), "{}", stderr(&out));

    let out = nexus(&["chat", "--model", "mock-hang", "--deadline-ms", "100", "x"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("kind=timeout"), "{}", stderr(&out));
}

#[test]
fn models_lists_builtin_mock_models() {
    let out = nexus(&["models"]);
    assert!(out.status.success());
    let text = stdout(&out);
    assert!(
        text.contains("mock-fail-mid") && text.contains("mock-slow"),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn chat_models_and_health_against_running_gateway() {
    let state = AppState::from_config(&NexusConfig::default(), Vec::new())
        .await
        .expect("state");
    let (listener, addr) = bind("127.0.0.1:0").await.expect("bind");
    let (_stop, rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(serve(listener, state, async {
        let _ = rx.await;
    }));
    let url = format!("http://{addr}");

    let u = url.clone();
    let out = tokio::task::spawn_blocking(move || {
        nexus(&["chat", "--url", &u, "--model", "mock", "over", "http"])
    })
    .await
    .expect("join");
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert_eq!(stdout(&out), "You said: over http\n");
    assert!(stderr(&out).contains("finish=stop"), "{}", stderr(&out));

    let u = url.clone();
    let out = tokio::task::spawn_blocking(move || nexus(&["models", "--url", &u]))
        .await
        .expect("join");
    assert!(stdout(&out).contains("mock-hang"));

    let u = url.clone();
    let out =
        tokio::task::spawn_blocking(move || nexus(&["chat", "--url", &u, "--model", "nope", "x"]))
            .await
            .expect("join");
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("404"), "{}", stderr(&out));

    let u = url.clone();
    let out = tokio::task::spawn_blocking(move || nexus(&["health", "--url", &u]))
        .await
        .expect("join");
    assert!(out.status.success());
    assert!(stdout(&out).contains("\"status\":\"ok\""));
}
