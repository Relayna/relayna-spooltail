use super::*;
use crate::journal::segment_path;
use serde_json::json;

fn database() -> Result<Connection> {
    let db = Connection::open_in_memory()?;
    db.execute_batch(image::SCHEMA)?;
    Ok(db)
}

#[test]
fn packing_and_retirement_replace_files_in_lagging_copy() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut s = Store::open(dir.path())?;
    s.enable_replication()?;
    s.ensure_partition(1)?;
    let db = database()?;
    image::capture(&db, &mut s, (3, 1))?;
    let target = database()?;
    let mut data = Vec::new();
    image::send(&db, (0, 0), &mut data)?;
    image::receive(&target, (3, 1), true, data.as_slice())?;
    for p in [0, 1] {
        s.packed.insert((p, 0), 4);
        s.dirty_segment(p, 0);
        let partition = crate::journal::partition_dir(dir.path(), p);
        fs::write(crate::packing::packed_path(&partition, 0), b"test")?;
    }
    image::capture(&db, &mut s, (3, 2))?;
    s.packed.insert((0, 0), 0);
    s.dirty_segment(0, 0);
    image::capture(&db, &mut s, (3, 3))?;
    data.clear();
    image::send(&db, (3, 1), &mut data)?;
    image::receive(&target, (3, 3), false, data.as_slice())?;
    let out = tempfile::tempdir()?;
    image::install(&target, Some(out.path()))?;
    assert!(!segment_path(out.path(), 0).exists());
    assert!(!crate::packing::packed_path(out.path(), 0).exists());
    let restored = crate::journal::partition_dir(out.path(), 1);
    assert!(!segment_path(&restored, 0).exists());
    assert_eq!(
        fs::read(crate::packing::packed_path(&restored, 0))?,
        b"test"
    );
    Ok(())
}

#[test]
fn delta_matches_checkpoint_after_growth_and_rollback() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut store = Store::open(dir.path())?;
    store.enable_replication()?;
    let db = database()?;
    let target = database()?;
    let mut after = (0, 0);
    for seq in 1..=4 {
        if seq == 2 {
            store.db.execute_batch(
                "CREATE TABLE padding(a); INSERT INTO padding VALUES(zeroblob(6000000));",
            )?;
        } else if seq == 3 {
            store
                .db
                .execute_batch("BEGIN; UPDATE padding SET a=randomblob(7000000); ROLLBACK;")?;
        } else if seq == 4 {
            store.db.execute_batch("DROP TABLE padding; VACUUM;")?;
        }
        let event = json!({"task_id":"task","event_id":seq.to_string(),"body":"x".repeat(68000)});
        let offset = store.append("jobs", event.clone())?;
        let stamp = (3, seq);
        image::capture(&db, &mut store, stamp)?;
        let mut data = vec![];
        let sent = image::send(&db, after, &mut data)?;
        assert_eq!(sent, data.len() as u64);
        if seq == 3 {
            assert!(data.len() < 1_000_000);
        }
        image::receive(&target, stamp, seq == 1, data.as_slice())?;
        let out = tempfile::tempdir()?;
        image::install(&target, Some(out.path()))?;
        for path in [
            PathBuf::from("index.sqlite"),
            segment_path(Path::new(""), 0),
        ] {
            assert!(fs::read(out.path().join(&path))? == fs::read(dir.path().join(path))?);
        }
        let restored = Store::open(out.path())?;
        assert_eq!(restored.read(offset)?.event, event);
        after = stamp;
    }
    Ok(())
}

#[test]
fn atomic_vote_survives_broken_streams_and_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut s = Store::open(dir.path())?;
    s.enable_replication()?;
    let db = database()?;
    image::capture(&db, &mut s, (3, 1))?;
    let mut data = vec![];
    image::send(&db, (0, 0), &mut data)?;
    let target = tempfile::tempdir()?;
    let path = target.path().join("quorum.sqlite");
    let mut voter = Voter {
        db: Connection::open(&path)?,
        contact: Instant::now(),
        synced: None,
    };
    voter.db.execute_batch(image::SCHEMA)?;
    voter.db.execute_batch(
        "CREATE TABLE voter(promise,ballot,seq); INSERT INTO voter VALUES (3,0,0);",
    )?;
    let mut q = Packet {
        domain: "test".into(),
        op: Op::Sync,
        id: 0,
        promise: 3,
        stamp: (3, 1),
        ok: false,
        ready: false,
        version: String::new(),
        bytes: image::size(&db)?,
    };
    voter.receive(&q, true, data.as_slice())?;
    s.append("jobs", json!({"task_id":"test","event_id":"new"}))?;
    image::capture(&db, &mut s, (3, 2))?;
    data.clear();
    image::send(&db, (3, 1), &mut data)?;
    q.stamp = (3, 2);
    q.bytes = image::size(&db)?;
    assert!(voter.receive(&q, true, &data[..data.len() / 2]).is_err());
    assert!(
        voter
            .receive(&q, false, u32::MAX.to_be_bytes().as_slice())
            .is_err()
    );
    *data.last_mut().unwrap() ^= 1;
    assert!(voter.receive(&q, false, data.as_slice()).is_err());
    drop(voter);
    let voter = Voter {
        db: Connection::open(path)?,
        contact: Instant::now(),
        synced: None,
    };
    assert_eq!(voter.state()?, (3, (3, 1)));
    assert!(image::size(&voter.db)? < q.bytes);
    image::install(&voter.db, None)?;
    voter.db.execute("UPDATE blocks SET crc=crc+1", [])?;
    assert!(image::install(&voter.db, None).is_err());
    assert!(image::send(&voter.db, (0, 0), std::io::sink()).is_err());
    Ok(())
}

#[test]
fn legacy_conversion_keeps_promise_and_committed_bytes() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    db.execute_batch("CREATE TABLE voter(id,domain,promise,ballot,seq,image,checksum,workspace);")?;
    // Protocol 1 protobuf with an index and a single raw segment.
    let mut raw = vec![];
    prost::encoding::bytes::encode(1, &b"index".to_vec(), &mut raw);
    let mut segment = vec![];
    prost::encoding::bytes::encode(4, &b"records".to_vec(), &mut segment);
    prost::encoding::bytes::encode(2, &segment, &mut raw);
    let data = zstd::encode_all(raw.as_slice(), 1)?;
    db.execute("INSERT INTO voter VALUES(1,'v1',9,7,3,?,0,NULL)", [&data])?;
    assert!(image::upgrade(&mut db, 1, "v1", "v2").is_err());
    db.execute("UPDATE voter SET checksum=?", [crc32fast::hash(&data)])?;
    image::upgrade(&mut db, 1, "v1", "v2")?;
    image::upgrade(&mut db, 1, "v1", "v2")?;
    let dir = tempfile::tempdir()?;
    image::install(&db, Some(dir.path()))?;
    assert_eq!(fs::read(dir.path().join("index.sqlite"))?, b"index");
    assert_eq!(fs::read(segment_path(dir.path(), 0))?, b"records");
    assert_eq!(
        Voter {
            db,
            contact: Instant::now(),
            synced: None
        }
        .state()?,
        (9, (7, 3))
    );
    Ok(())
}

#[test]
fn membership_pins_dns_names_and_preserves_ip_domains() -> Result<()> {
    // Enrollment is offline. DNS records only appear when pods start.
    let peers: [Peer; 3] = serde_json::from_str(
        r#"["Node-0.Peers.Tasks.svc.cluster.local:7480","10.0.0.2:7480","[::1]:7480"]"#,
    )?;
    assert_eq!(
        serde_json::to_string(&peers)?,
        r#"["node-0.peers.tasks.svc.cluster.local:7480","10.0.0.2:7480","[::1]:7480"]"#,
    );
    let ip: SocketAddr = "10.0.0.2:7480".parse()?;
    assert_eq!(
        serde_json::to_string(&ip)?,
        serde_json::to_string(&peers[1])?
    );
    for bad in [
        "peer",
        "peer:0",
        "0.0.0.0:7480",
        "[::]:7480",
        "a..b:7480",
        "-bad:7480",
        "bad-:7480",
        "peer/other:7480",
        "*.svc:7480",
        "peer:65536",
    ] {
        assert!(Peer::try_from(bad.to_owned()).is_err(), "{bad}");
    }
    Ok(())
}
