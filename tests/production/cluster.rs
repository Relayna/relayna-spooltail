//! Three real members, separate durable volumes and TLS voter connections.
use super::*;
use serde_json::{Value, json};
use std::{fs, net::TcpListener as Socket};

const TOKEN: &str = "operator-123456789012345678901234567890";

fn certificates(dir: &Path) -> Result<()> {
    let run = |args: &[&str]| -> Result<()> {
        let out = Command::new("openssl")
            .current_dir(dir)
            .args(args)
            .output()?;
        anyhow::ensure!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(())
    };
    run(&[
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=Voters",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-keyout",
        "ca.key",
        "-out",
        "ca.pem",
    ])?;
    fs::write(
        dir.join("ext"),
        "subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth,clientAuth\n",
    )?;
    run(&[
        "req",
        "-new",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-subj",
        "/CN=peer",
        "-keyout",
        "key",
        "-out",
        "csr",
    ])?;
    run(&[
        "x509",
        "-req",
        "-in",
        "csr",
        "-CA",
        "ca.pem",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-days",
        "1",
        "-extfile",
        "ext",
        "-out",
        "cert",
    ])?;
    Ok(())
}

async fn serving(client: &Client, urls: &[String]) -> Result<usize> {
    Ok(timeout(Duration::from_secs(16), async {
        loop {
            for (id, url) in urls.iter().enumerate() {
                if client
                    .get(format!("{url}/readyz"))
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success())
                {
                    return id;
                }
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
    })
    .await?)
}

#[tokio::test]
async fn quorum_failover_catchup_and_isolation() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let dir = temp.path();
    certificates(dir)?;
    fs::write(
        dir.join("access"),
        json!({"tenant":"test","operator":TOKEN,"worker":"w".repeat(36)}).to_string(),
    )?;
    let sockets = (0..6)
        .map(|_| Socket::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let ports = sockets
        .iter()
        .map(|s| s.local_addr().unwrap().to_string())
        .collect::<Vec<_>>();
    // Exercise both the persisted IP format and DNS/TLS hostname path.
    let mut peers = ports[..3].to_vec();
    peers[1] = peers[1].replace("127.0.0.1", "localhost");
    let urls = ports[3..]
        .iter()
        .map(|p| format!("http://{p}"))
        .collect::<Vec<_>>();
    let cmd = |i: usize, action: &str| {
        let mut c = command(dir);
        c.env("SPOOLTAIL_DATA", dir.join(format!("data{i}")))
            .env("SPOOLTAIL_ACCESS_FILE", dir.join("access"))
            .env("SPOOLTAIL_LISTEN", &ports[3 + i]);
        if !action.is_empty() {
            c.arg(action).arg(dir.join(format!("config{i}")));
        }
        c
    };
    for i in 0..3 {
        fs::write(dir.join(format!("config{i}")),json!({
            "cluster":"blue","node":i,"peers":peers,"ca":dir.join("ca.pem"),"cert":dir.join("cert"),"key":dir.join("key")
        }).to_string())?;
        assert!(cmd(i, "cluster-init").output()?.status.success());
    }
    assert!(!cmd(0, "cluster-init").output()?.status.success());
    assert!(!cmd(0, "").output()?.status.success());
    assert!(
        !cmd(0, "cluster")
            .env("SPOOLTAIL_INDEX_MODE", "partitioned")
            .output()?
            .status
            .success()
    );
    assert!(
        !cmd(1, "cluster")
            .env("SPOOLTAIL_DATA", dir.join("data0"))
            .output()?
            .status
            .success()
    );
    let launch = |i| {
        cmd(i, "cluster")
            .stderr(Stdio::inherit())
            .spawn()
            .map(Process)
    };
    drop(sockets);
    let mut nodes = (0..3).map(launch).collect::<std::io::Result<Vec<_>>>()?;
    let client = Client::builder().timeout(Duration::from_secs(5)).build()?;
    let leader = serving(&client, &urls).await?;
    let inspect = format!("{}/cluster", urls[leader]);
    assert_eq!(
        client.get(&inspect).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let info: Value = serde_json::from_str(
        &client
            .get(&inspect)
            .bearer_auth(TOKEN)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
    )?;
    assert_eq!(info["leader"], leader);
    assert_eq!(info["in_sync"], json!([0, 1, 2]));
    assert!(info["image_bytes"].as_u64().unwrap() > 0);
    let post = |id: usize, route: &str, value: Value| {
        client
            .post(format!("{}/topics/jobs/{route}", urls[id]))
            .bearer_auth(TOKEN)
            .header("content-type", "application/json")
            .body(value.to_string())
    };
    let event = json!({"task_id":"task","event_id":"queued"});
    let lagging = (leader + 1) % 3;
    // Followers must honor SIGTERM before they ever open client ports.
    assert!(
        Command::new("kill")
            .args(["-TERM", &nodes[lagging].0.id().to_string()])
            .status()?
            .success()
    );
    timeout(Duration::from_secs(5), async {
        loop {
            if let Some(exit) = nodes[lagging].0.try_wait().unwrap() {
                assert!(exit.success());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    assert!(!cmd(lagging, "cluster-ready").output()?.status.success());
    post(leader, "records", event.clone())
        .send()
        .await?
        .error_for_status()?;
    client
        .put(format!("{}/partitions/1", urls[leader]))
        .bearer_auth(TOKEN)
        .send()
        .await?
        .error_for_status()?;
    client
        .post(format!("{}/tasks/task/move", urls[leader]))
        .bearer_auth(TOKEN)
        .header("content-type", "application/json")
        .body(r#"{"from_partition":0,"to_partition":1}"#)
        .send()
        .await?
        .error_for_status()?;
    let claim = json!({"lease_ms":600000});
    let old: Value = serde_json::from_str(
        &post(leader, "work/w/claim", claim.clone())
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
    )?;
    let seal = |generation: &Value| json!({"offset":1,"generation":generation,"status_topic":"result","control_topic":"feedback"});
    let original = post(leader, "work/w/seal-feedback", seal(&old["generation"]))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    post(leader, "streams/a/commit", json!({"offset":1}))
        .send()
        .await?
        .error_for_status()?;
    // Start a stale voter. Require its accepted stamp to match the writer.
    nodes[lagging] = launch(lagging)?;
    let status = || -> Result<Vec<Value>> {
        let out = cmd(0, "cluster-status").output()?;
        Ok(serde_json::from_slice(&out.stdout)?)
    };
    timeout(Duration::from_secs(8), async {
        loop {
            let rows = status().unwrap();
            if rows.iter().all(|r| {
                r["ready"] == true && r["stamp"].is_array() && r["stamp"] == rows[leader]["stamp"]
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await?;
    for i in 0..3 {
        assert!(cmd(i, "cluster-ready").output()?.status.success());
    }
    nodes[leader].0.kill()?;
    nodes[leader].0.wait()?;
    let next = serving(&client, &urls).await?;
    assert_ne!(next, leader);
    let degraded: Value = serde_json::from_str(
        &client
            .get(format!("{}/cluster", urls[next]))
            .bearer_auth(TOKEN)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
    )?;
    assert_eq!(degraded["leader"], next);
    assert!(degraded["ballot"].as_i64() > info["ballot"].as_i64());
    assert_eq!(degraded["in_sync"].as_array().unwrap().len(), 2);
    let placement = client
        .get(format!("{}/tasks/task/partition", urls[next]))
        .bearer_auth(TOKEN)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    assert_eq!(serde_json::from_str::<Value>(&placement)?["partition"], 1);
    let stale = json!({"action":"ack","offset":1,"generation":old["generation"]});
    assert_eq!(
        post(next, "work/w/settle", stale).send().await?.status(),
        StatusCode::CONFLICT
    );
    let new: Value = serde_json::from_str(
        &post(next, "work/w/claim", claim)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
    )?;
    assert_eq!(new["record"]["event"], event);
    assert_eq!(
        post(next, "work/w/seal-feedback", seal(&new["generation"]))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
        original
    );
    assert!(new["generation"].as_i64() > old["generation"].as_i64());
    assert_eq!(
        client
            .get(format!("{}/topics/jobs/streams/a/next", urls[next]))
            .bearer_auth(TOKEN)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
        "null"
    );
    post(
        next,
        "work/w/settle",
        json!({"action":"ack","offset":1,"generation":new["generation"]}),
    )
    .send()
    .await?
    .error_for_status()?;
    client
        .post(format!("{}/tasks/task/move", urls[next]))
        .bearer_auth(TOKEN)
        .header("content-type", "application/json")
        .body(r#"{"from_partition":1,"to_partition":0}"#)
        .send()
        .await?
        .error_for_status()?;
    nodes[leader] = launch(leader)?;
    timeout(Duration::from_secs(8), async {
        loop {
            let health: Value = serde_json::from_str(
                &client
                    .get(format!("{}/cluster", urls[next]))
                    .bearer_auth(TOKEN)
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await?,
            )?;
            if health["in_sync"] == json!([0, 1, 2]) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    // Roll the leader. A committed settlement must survive another election.
    assert!(
        Command::new("kill")
            .args(["-TERM", &nodes[next].0.id().to_string()])
            .status()?
            .success()
    );
    assert!(nodes[next].0.wait()?.success());
    let last = serving(&client, &urls).await?;
    assert_eq!(
        post(last, "work/w/claim", json!({"lease_ms":1000}))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
        "null"
    );
    let committed = json!({"task_id":"durable","event_id":"confirmed"});
    post(last, "records", committed.clone())
        .send()
        .await?
        .error_for_status()?;
    // Keep a status reader open. An isolated local append must never leak
    // through the live fast path before the quorum confirms it.
    let mut stream = client
        .get(format!("{}/topics/jobs/tasks/lost/events", urls[last]))
        .bearer_auth(TOKEN)
        .send()
        .await?
        .error_for_status()?;
    assert!(String::from_utf8_lossy(&stream.chunk().await?.unwrap()).contains("ready"));
    let other = 3 - next - last;
    nodes[other].0.kill()?;
    nodes[other].0.wait()?;
    let result = post(
        last,
        "records",
        json!({"task_id":"lost","event_id":"attempt"}),
    )
    .send()
    .await;
    assert!(!result.is_ok_and(|r| r.status().is_success()));
    assert_eq!(nodes[last].0.wait()?.code(), Some(75));
    while let Ok(Some(bytes)) = stream.chunk().await {
        assert!(!String::from_utf8_lossy(&bytes).contains("attempt"));
    }
    // Re-form a majority without the isolated writer. One disk is behind
    // and the other is the sole surviving copy of the last acknowledged event.
    nodes[next] = launch(next)?;
    // Give the stale disk the first campaign, even if its slot has the
    // longest timeout. It must fetch the higher stamp before it can serve.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    nodes[other] = launch(other)?;
    let recovered = serving(&client, &urls).await?;
    let latest = |task: &str| {
        client
            .get(format!(
                "{}/topics/jobs/tasks/{task}/latest",
                urls[recovered]
            ))
            .bearer_auth(TOKEN)
    };
    let row: Value = serde_json::from_str(
        &latest("durable")
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
    )?;
    assert_eq!(row["event"], committed);
    assert_eq!(latest("lost").send().await?.status(), StatusCode::NOT_FOUND);
    assert!(
        Command::new("kill")
            .args(["-TERM", &nodes[recovered].0.id().to_string()])
            .status()?
            .success()
    );
    assert!(nodes[recovered].0.wait()?.success());
    Ok(())
}
