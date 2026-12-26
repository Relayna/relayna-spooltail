//! Candidate and active processes use the real writer lock, listener and HTTP API.
use super::*;
use serde_json::{Value, json};
use std::fs;

const OP: &str = "operator-123456789012345678901234567890";
fn setup(root: &Path) -> Result<()> {
    fs::create_dir(root.join("copies"))?;
    for (file, suffix) in [("access", ""), ("rotated", "2")] {
        let keys = json!({
            "tenant":"test","operator":format!("{OP}{suffix}"),"worker":format!("{}{suffix}","w".repeat(36))
        });
        fs::write(root.join(file), keys.to_string())?;
    }
    Ok(())
}

fn configured(root: &Path) -> Command {
    let mut c = command(root);
    c.env("SPOOLTAIL_ACCESS_FILE", root.join("access"))
        .env("SPOOLTAIL_REPLICA_DIR", root.join("copies"))
        .env("SPOOLTAIL_REPLICA_INTERVAL_SECS", "1")
        .env("SPOOLTAIL_REPLICA_KEEP", "2");
    c
}

fn reject(cmd: &mut Command, why: &str) -> Result<()> {
    let out = cmd.output()?;
    assert!(
        !out.status.success()
            && out.stdout.is_empty()
            && String::from_utf8_lossy(&out.stderr).contains(why),
        "{out:?}"
    );
    Ok(())
}

async fn read(client: &Client, url: &str) -> Result<Value> {
    let body = client
        .get(format!("{url}/ha"))
        .bearer_auth(OP)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    Ok(serde_json::from_str(&body)?)
}

fn post(client: &Client, url: &str, path: &str, body: Value) -> reqwest::RequestBuilder {
    client
        .post(format!("{url}/topics/jobs/{path}"))
        .bearer_auth(OP)
        .header("content-type", "application/json")
        .body(body.to_string())
}

#[test]
fn only_explicit_enrollment_can_create_an_ha_volume() -> Result<()> {
    let root = tempfile::tempdir()?;
    let d = root.path();
    setup(d)?;
    reject(configured(d).args(["ha", "a"]), "existing volume")?;
    reject(
        configured(d)
            .args(["ha-init", "a"])
            .env_remove("SPOOLTAIL_ACCESS_FILE"),
        "broker access",
    )?;
    reject(
        configured(d).args(["ha-init", "wrong/id"]),
        "invalid HA cluster",
    )?;
    reject(
        configured(d).args(["ha", "a"]).env_remove("SPOOLTAIL_DATA"),
        "requires SPOOLTAIL_DATA",
    )?;
    reject(
        configured(d)
            .args(["ha", "a"])
            .env_remove("SPOOLTAIL_REPLICA_DIR"),
        "requires SPOOLTAIL_REPLICA_DIR",
    )?;
    assert!(!d.join("data").exists());
    let (mut old, _, _) = Process::start(&mut configured(d))?;
    old.0.kill()?;
    old.0.wait()?;
    reject(
        configured(d)
            .args(["ha-init", "a"])
            .env("SPOOLTAIL_DATA", d.join("data/broker")),
        "volume root",
    )?;
    for key in ["SPOOLTAIL_REPLICA_INTERVAL_SECS", "SPOOLTAIL_REPLICA_KEEP"] {
        reject(configured(d).args(["ha", "a"]).env(key, "0"), key)?;
    }
    reject(
        configured(d)
            .args(["ha", "a"])
            .env("SPOOLTAIL_REPLICA_DIR", d.join("data")),
        "separate directory",
    )?;

    reject(configured(d).args(["ha", "a"]), "not been initialized")?;
    for _ in 0..2 {
        assert!(
            configured(d)
                .args(["ha-init", "a"])
                .output()?
                .status
                .success()
        );
    }
    reject(&mut configured(d), "enrolled volume")?;
    reject(configured(d).arg("standby"), "enrolled volume")?;
    reject(configured(d).args(["ha", "b"]), "wrong HA cluster")?;
    reject(configured(d).args(["ha-init", "b"]), "wrong HA cluster")?;
    Ok(())
}

#[tokio::test]
async fn candidate_takes_over_same_address_and_fences_old_work() -> Result<()> {
    let root = tempfile::tempdir()?;
    let d = root.path();
    setup(d)?;
    assert!(
        configured(d)
            .args(["ha-init", "a"])
            .output()?
            .status
            .success()
    );
    let (mut active, url, _) = Process::start(configured(d).args(["ha", "a"]))?;
    let client = Client::new();
    assert_eq!(
        client.get(format!("{url}/ha")).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(read(&client, &url).await?["writer_epoch"], 1);
    let event = json!({"task_id":"t","event_id":"queued"});
    post(&client, &url, "records", event.clone())
        .send()
        .await?
        .error_for_status()?;
    let lease = json!({"lease_ms":600000});
    let claim = "work/workers/claim";
    let old: Value = serde_json::from_str(
        &post(&client, &url, claim, lease.clone())
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
    )?;
    let mut candidate = Process(
        configured(d)
            .args(["ha", "a"])
            .env("SPOOLTAIL_LISTEN", url.trim_start_matches("http://"))
            .spawn()?,
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(candidate.0.try_wait()?.is_none());
    assert_eq!(read(&client, &url).await?["writer_epoch"], 1);
    active.0.kill()?;
    active.0.wait()?;
    timeout(Duration::from_secs(10), async {
        loop {
            assert!(candidate.0.try_wait().unwrap().is_none());
            if let Ok(info) = read(&client, &url).await
                && info["writer_epoch"] == 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?;
    let stale = json!({"action":"ack","offset":1,"generation":old["generation"],"delay_ms":0});
    assert_eq!(
        post(&client, &url, "work/workers/settle", stale)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let new: Value = serde_json::from_str(
        &post(&client, &url, claim, lease)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
    )?;
    assert_eq!(new["record"]["event"], event);
    assert!(new["generation"].as_i64().unwrap() > old["generation"].as_i64().unwrap());
    candidate.stop("-TERM").await?;
    Ok(())
}

#[tokio::test]
async fn automatic_copies_retry_rotate_and_require_guarded_restore() -> Result<()> {
    let root = tempfile::tempdir()?;
    let d = root.path();
    setup(d)?;
    let copies = d.join("copies");
    assert!(
        configured(d)
            .args(["ha-init", "a"])
            .env("SPOOLTAIL_INDEX_MODE", "partitioned")
            .output()?
            .status
            .success()
    );
    let lock = fs::File::create(copies.join("replica.lock"))?;
    lock.lock()?;
    let (mut active, url, _) = Process::start(configured(d).args(["ha", "a"]))?;
    let client = Client::new();
    timeout(Duration::from_secs(5), async {
        while read(&client, &url).await.unwrap()["failures"] == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    assert_eq!(read(&client, &url).await?["latest"], Value::Null);
    let event = json!({"task_id":"retained","event_id":"start"});
    post(&client, &url, "records", event.clone())
        .send()
        .await?
        .error_for_status()?;
    drop(lock);
    // The automatic retry can acquire replica.lock immediately after we
    // release it. Honor the API's busy response while the copy completes.
    let manual: Value = timeout(Duration::from_secs(5), async {
        loop {
            let response = client
                .post(format!("{url}/replicas"))
                .bearer_auth(OP)
                .send()
                .await?;
            if response.status() == StatusCode::CONFLICT {
                assert!(response.text().await?.contains("snapshot busy"));
                tokio::time::sleep(Duration::from_millis(30)).await;
                continue;
            }
            return Ok::<Value, anyhow::Error>(serde_json::from_str(
                &response.error_for_status()?.text().await?,
            )?);
        }
    })
    .await??;
    let mut seen = std::collections::BTreeSet::new();
    let latest = timeout(Duration::from_secs(15), async {
        loop {
            let info = read(&client, &url).await.unwrap();
            if let Some(name) = info["latest"]["snapshot"].as_str() {
                assert_eq!(info["latest"]["high_water"], 1);
                assert_eq!(info["lag_offsets"], 0);
                seen.insert(name.to_owned());
                if seen.len() >= 3 && info["copying"] == false {
                    break info["latest"].clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await?;
    assert_eq!(
        seen.iter()
            .filter(|name| copies.join(name).is_dir())
            .count(),
        2
    );
    assert!(copies.join(manual["snapshot"].as_str().unwrap()).is_dir());
    let metrics = client
        .get(format!("{url}/metrics"))
        .bearer_auth(OP)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    assert!(metrics.contains("spooltail_ha_replica_available 1"));
    assert!(metrics.contains("spooltail_ha_writer_epoch 1"));
    active.stop("-TERM").await?;
    let dst = d.join("recovered");
    let path = copies.join(latest["snapshot"].as_str().unwrap());
    let src = path.to_str().unwrap();
    let pin = latest["sha256"].as_str().unwrap();
    let mut cmd = configured(d);
    cmd.env("SPOOLTAIL_DATA", &dst)
        .env("SPOOLTAIL_ACCESS_FILE", d.join("rotated"));
    reject(cmd.args(["restore", src, pin]), "require restore-ha")?;
    let restore = |cluster: &str, age: &str| {
        let mut cmd = configured(d);
        cmd.env("SPOOLTAIL_DATA", &dst)
            .env("SPOOLTAIL_ACCESS_FILE", d.join("rotated"))
            .args(["restore-ha", cluster, src, pin, age, "--source-fenced"]);
        cmd
    };
    reject(
        configured(d).args(["restore-ha", "a", src, pin, "60"]),
        "Usage",
    )?;
    reject(&mut restore("wrong", "60"), "wrong HA cluster")?;
    reject(&mut restore("a", "0"), "too old")?;
    reject(
        restore("a", "60").env("SPOOLTAIL_ACCESS_FILE", d.join("access")),
        "fresh operator",
    )?;
    assert!(!dst.exists());
    let out = restore("a", "60").output()?;
    assert!(out.status.success(), "{out:?}");
    reject(&mut restore("a", "60"), "new directory")?;
    reject(
        configured(d).env("SPOOLTAIL_DATA", &dst).args(["ha", "a"]),
        "retired",
    )?;
    let (mut recovered, url, _) = Process::start(
        configured(d)
            .env("SPOOLTAIL_DATA", &dst)
            .env("SPOOLTAIL_ACCESS_FILE", d.join("rotated"))
            .args(["ha", "a"]),
    )?;
    let result: Value = serde_json::from_str(
        &client
            .get(format!("{url}/topics/jobs/tasks/retained/latest"))
            .bearer_auth(format!("{OP}2"))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
    )?;
    assert_eq!(result["event"], event);
    recovered.stop("-TERM").await?;
    Ok(())
}
