//! Run with SPOOLTAIL_TEST_BROKER pointing to a normal broker build.
use serde_json::Value;
use std::{
    io::{BufRead, BufReader},
    path::Path,
    process::{Child, Command, Stdio},
};

struct Broker {
    child: Child,
    url: String,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        self.child.wait().unwrap();
    }
}

impl Broker {
    fn start(path: &Path, mode: &str, dashboard: bool) -> Self {
        let mut command = Command::new(
            std::env::var_os("SPOOLTAIL_TEST_BROKER")
                .expect("Set SPOOLTAIL_TEST_BROKER to the absolute path to spooltail"),
        );
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("SPOOLTAIL_") {
                command.env_remove(key);
            }
        }
        if path.join("access.json").is_file() {
            command.env("SPOOLTAIL_ACCESS_FILE", path.join("access.json"));
        }
        let child = command
            .env("SPOOLTAIL_DATA", path)
            .env("SPOOLTAIL_INDEX_MODE", mode)
            .env("SPOOLTAIL_LISTEN", "127.0.0.1:0")
            .env("SPOOLTAIL_DASHBOARD", if dashboard { "1" } else { "0" })
            .env(
                "SPOOLTAIL_RETENTION",
                r#"{"audit":{"hot_for":"1h","retain_for":"2h"}}"#,
            )
            .env("SPOOLTAIL_RETIRE_AUDIT_TOPICS", r#"["audit"]"#)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut b = Self {
            child,
            url: String::new(),
        };
        let mut line = String::new();
        BufReader::new(b.child.stdout.as_mut().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert!(line.starts_with("Listening 127.0.0.1:"), "{line}");
        b.url = format!("http://{}", line.split_whitespace().nth(1).unwrap());
        b
    }
    fn cli(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_spooltailctl"));
        cmd.env("SPOOLTAIL_BROKER", &self.url)
            .env_remove("SPOOLTAIL_OPERATOR_TOKEN_FILE");
        cmd
    }
    fn call(&self, args: &[&str], status: i32) -> Value {
        let out = self.cli().arg("--json").args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(status), "{args:?} {out:?}");
        serde_json::from_slice(&out.stdout).unwrap()
    }
    fn ok(&self, args: &[&str]) -> Value {
        self.call(args, 0)
    }
}

#[test]
#[ignore = "requires a normal broker binary"]
fn queue_lifecycle_in_both_index_modes() {
    for mode in ["shared", "partitioned"] {
        let dir = tempfile::tempdir().unwrap();
        let b = Broker::start(dir.path(), mode, false);
        let doctor = b.ok(&["doctor"]);
        assert_eq!(doctor["queue_discovery"], "registered");
        assert_eq!(doctor["auth"], "none");
        assert_eq!(b.call(&["request", "/ha"], 1)["http_status"], 404);
        assert_eq!(
            b.call(&["queue", "create", "audit", "workers"], 1)["http_status"],
            400
        );
        let create = ["queue", "create", "jobs", "workers"];
        assert_eq!(b.ok(&create)["created"], true);
        assert_eq!(b.ok(&create)["created"], false);
        let list = ["queue", "list"];
        assert_eq!(b.ok(&list)["items"][0]["queue_depth"], 0);
        let publish = [
            "publish",
            "jobs",
            r#"{"task_id":"T7","event_id":"Q","status":"queued"}"#,
        ];
        assert_eq!(b.ok(&publish)["offset"], 1);
        assert_eq!(b.ok(&publish)["offset"], 1);
        assert_eq!(
            b.call(
                &["publish", "jobs", r#"{"task_id":"T7","event_id":"Q"}"#],
                1
            )["code"],
            "conflict"
        );
        assert_eq!(b.ok(&["task", "show", "jobs", "T7"])["offset"], 1);
        assert_eq!(
            b.ok(&["task", "history", "jobs", "T7", "--after", "Q"])
                .as_array()
                .unwrap()
                .len(),
            0
        );
        b.ok(&["queue", "create", "jobs", "review"]);
        let snapshot = b.ok(&[
            "monitor", "--once", "--queue", "jobs", "workers", "--queue", "jobs", "review",
        ]);
        assert_eq!(snapshot["items"][1]["ready"], 1);
        b.ok(&["work", "claim", "jobs", "workers", "--dry-run"]);
        assert_eq!(b.ok(&["queue", "show", "jobs", "workers"])["leased"], 0);
        let claim = ["work", "claim", "jobs", "workers"];
        let lease = b.ok(&claim);
        assert_eq!(lease["generation"], 1);
        assert_eq!(lease["record"]["offset"], 1);
        assert_eq!(
            b.ok(&["queue", "unregister", "jobs", "workers"])["removed"],
            true
        );
        assert_eq!(b.ok(&list)["items"].as_array().unwrap().len(), 1);
        assert_eq!(b.ok(&["queue", "show", "jobs", "workers"])["leased"], 1);
        assert_eq!(b.ok(&create)["created"], true);
        b.ok(&[
            "work",
            "renew",
            "jobs",
            "workers",
            "--offset",
            "1",
            "--generation",
            "1",
            "--lease-ms",
            "60000",
        ]);
        b.ok(&[
            "work",
            "retry",
            "jobs",
            "workers",
            "--offset",
            "1",
            "--generation",
            "1",
        ]);
        let second = b.ok(&claim);
        let generation = second["generation"].to_string();
        assert_ne!(generation, "1");
        assert_eq!(
            b.call(
                &[
                    "work",
                    "ack",
                    "jobs",
                    "workers",
                    "--offset",
                    "1",
                    "--generation",
                    "1"
                ],
                1
            )["code"],
            "stale_lease"
        );
        b.ok(&[
            "work",
            "dead-letter",
            "jobs",
            "workers",
            "--offset",
            "1",
            "--generation",
            &generation,
            "--reason",
            "invalid sku",
        ]);
        assert_eq!(b.ok(&["dead", "list", "jobs", "workers"])[0]["offset"], 1);
        drop(b);
        let b = Broker::start(dir.path(), mode, true);
        let queues = b.ok(&list);
        assert_eq!(queues["scope"], "known");
        assert_eq!(queues["items"].as_array().unwrap().len(), 2);
        assert_eq!(queues["total_queue_depth"], 1);
        assert_eq!(
            b.ok(&["request", "/dashboard/api/overview"])["queue"]["groups"],
            2
        );
        let dead = b.ok(&["dead", "show", "jobs", "workers", "--offset", "1"]);
        assert_eq!(dead["reason"], "invalid sku");
        b.ok(&[
            "dead",
            "redrive",
            "jobs",
            "workers",
            "--offset",
            "1",
            "--generation",
            &dead["generation"].to_string(),
        ]);
        let lease = b.ok(&claim);
        b.ok(&[
            "work",
            "complete",
            "jobs",
            "workers",
            "--offset",
            "1",
            "--generation",
            &lease["generation"].to_string(),
            "--status-topic",
            "status",
            r#"{"task_id":"T7","event_id":"done","status":"completed"}"#,
        ]);
        assert!(b.ok(&claim).is_null());
        assert_eq!(
            b.ok(&["task", "inspect", "T7"])["items"][0]["event_id"],
            "done"
        );
        assert_eq!(b.ok(&["lag", "status", "audit"])["lag"], 1);
        let human = b
            .cli()
            .env("COLUMNS", "58")
            .args(["monitor", "--once"])
            .output()
            .unwrap();
        assert!(
            String::from_utf8(human.stdout)
                .unwrap()
                .contains("Depth 1  Ready 1")
        );
        for i in 0..24 {
            b.ok(&["queue", "create", "mail / a", &format!("team {i}")]);
        }
        let page = b.ok(&list);
        let next = b.ok(&["queue", "list", "--after", page["next"].as_str().unwrap()]);
        assert_eq!(next["items"].as_array().unwrap().len(), 2);
        assert_eq!(
            b.ok(&["monitor", "--once"])["items"]
                .as_array()
                .unwrap()
                .len(),
            26
        );
    }
}

#[test]
#[ignore = "requires a normal broker binary"]
fn operator_file_is_private_and_restricted_to_secure_endpoints() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let token = "a".repeat(32);
    std::fs::write(
        dir.join("access.json"),
        serde_json::json!({
            "tenant":"test", "operator":token, "worker":"b".repeat(32)
        })
        .to_string(),
    )
    .unwrap();
    let b = Broker::start(dir, "shared", false);
    assert_eq!(b.call(&["doctor"], 1)["http_status"], 401);
    let file = dir.join("operator.key");
    let run = |target: &str, success| {
        let out = b
            .cli()
            .env("SPOOLTAIL_BROKER", target)
            .env("SPOOLTAIL_OPERATOR_TOKEN_FILE", &file)
            .args(["--json", "doctor"])
            .output()
            .unwrap();
        assert_eq!(out.status.success(), success, "{out:?}");
        assert!(!format!("{out:?}").contains(&token));
        serde_json::from_slice::<Value>(&out.stdout).unwrap()
    };
    assert_eq!(run(&b.url, false)["code"], "invalid_argument");
    std::fs::write(&file, "short").unwrap();
    assert_eq!(run(&b.url, false)["code"], "invalid_argument");
    std::fs::write(&file, format!("{token}\n")).unwrap();
    assert_eq!(
        run("http://broker.invalid", false)["code"],
        "invalid_argument"
    );
    assert_eq!(run(&b.url, true)["auth"], "bearer");
}
