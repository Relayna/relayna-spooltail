use serde_json::{Value, json};
use std::{
    io::Write,
    process::{Command, Stdio},
};

fn cli() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_spooltailctl"));
    cmd.env("SPOOLTAIL_BROKER", "http://127.0.0.1:0/prefix/");
    cmd
}

fn json_cmd(args: &[&str], code: i32) -> Value {
    let out = cli().arg("--json").args(args).output().unwrap();
    assert_eq!(out.status.code(), Some(code), "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    serde_json::from_slice(&out.stdout).unwrap()
}

#[test]
fn discover_commands_and_validate_inputs() {
    let schema = json_cmd(&["schema"], 0);
    let publish = schema["commands"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["name"] == "publish")
        .unwrap();
    assert_eq!(publish["writes"], true);
    let help = cli().arg("--help").output().unwrap();
    let text = String::from_utf8(help.stdout).unwrap();
    for cmd in [
        "monitor", "queue", "work", "publish", "dead", "task", "request",
    ] {
        assert!(text.contains(cmd));
    }
    for args in [
        &["queue"][..],
        &["work", "ack", "jobs", "g", "--offset", "1"],
        &["work", "claim", "jobs", "g", "--lease-ms", "0"],
        &["--dry-run", "publish", "jobs", "{}"],
        &["--dry-run", "publish", "jobs", "--message", "text"],
        &["--dry-run", "queue", "create", "..", "g"],
        &["--dry-run", "queue", "list"],
        &["--broker", "http://user:secret@localhost", "doctor"],
    ] {
        let err = json_cmd(args, 2);
        assert_eq!(err["code"], "invalid_argument");
        assert!(!err.to_string().contains("secret"));
    }
}

#[test]
fn dry_run_offline_uses_exact_event_and_encoded_route() {
    let publish = json_cmd(
        &[
            "submit",
            "a/b",
            "--dry-run",
            "--message",
            "Hi",
            "--event-id",
            "E",
            "--task-id",
            "T",
            "--owner-service",
            "a&b",
        ],
        0,
    );
    assert_eq!(
        publish["url"],
        "http://127.0.0.1:0/prefix/topics/a%2Fb/records?owner_service=a%26b"
    );
    assert_eq!(
        publish["body"],
        json!({"message":"Hi","task_id":"T","event_id":"E"})
    );
    let mut child = cli()
        .args(["--json", "--dry-run", "publish", "jobs", "-f", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    write!(child.stdin.take().unwrap(), "{}", publish["body"]).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["body"],
        publish["body"]
    );
    let ack = json_cmd(
        &[
            "work",
            "ack",
            "jobs",
            "w",
            "--dry-run",
            "--offset",
            "17",
            "--generation",
            "4",
        ],
        0,
    );
    assert_eq!(ack["body"]["generation"], 4);
    assert_eq!(ack["body"]["action"], "ack");
    assert_eq!(ack["body"]["offset"], 17);
}
