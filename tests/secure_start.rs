//! Exercise startup and recovery errors through the same binary as operators.
use serde_json::json;
use std::{fs, net::TcpListener, process::Command};

#[test]
fn protected_volume_rejects_misconfiguration_before_serving() -> std::io::Result<()> {
    let root = tempfile::tempdir()?;
    let access = root.path().join("access.json");
    let replicas = root.path().join("replicas");
    let data = root.path().join("data");
    fs::create_dir(&replicas)?;
    fs::write(
        &access,
        json!({"tenant":"jobs","worker":"w".repeat(32),
        "operator":"o".repeat(32)})
        .to_string(),
    )?;
    let reserved = TcpListener::bind("127.0.0.1:0")?;
    let command = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_spooltail"));
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("SPOOLTAIL_") {
                cmd.env_remove(key);
            }
        }
        cmd.env("SPOOLTAIL_ACCESS_FILE", &access)
            .env("SPOOLTAIL_REPLICA_DIR", &replicas)
            .env("SPOOLTAIL_DATA", &data)
            .env(
                "SPOOLTAIL_LISTEN",
                reserved.local_addr().unwrap().to_string(),
            );
        cmd
    };
    let rejected = |cmd: &mut Command, expected: &str| {
        let out = cmd.output().unwrap();
        assert!(!out.status.success() && out.stdout.is_empty(), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(expected),
            "{out:?}"
        );
    };
    rejected(command().arg("standby"), "existing volume");
    assert!(!data.exists());
    rejected(
        command()
            .args(["restore", replicas.to_str().unwrap(), "bad"])
            .env_remove("SPOOLTAIL_DATA"),
        "restore requires SPOOLTAIL_DATA",
    );
    fs::write(replicas.join("replica.json"), "broken")?;
    rejected(
        command().args(["restore", replicas.to_str().unwrap(), "bad"]),
        "manifest digest mismatch",
    );
    assert!(!data.exists());
    rejected(&mut command(), "bind broker listener");
    rejected(
        command().env_remove("SPOOLTAIL_ACCESS_FILE"),
        "requires matching broker tenant",
    );
    rejected(
        command()
            .env("SPOOLTAIL_GRPC_LISTEN", "127.0.0.1:0")
            .env("SPOOLTAIL_GRPC_TLS", "off"),
        "broker credentials require gRPC TLS",
    );
    rejected(command().arg("standby"), "bind broker listener");
    #[cfg(feature = "bench-transports")]
    rejected(
        command().env("SPOOLTAIL_BENCH_GRPC", "127.0.0.1:0"),
        "benchmark listener settings",
    );
    Ok(())
}
