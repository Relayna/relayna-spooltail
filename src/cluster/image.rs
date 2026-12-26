//! A voter keeps one materialized copy, indexed by the last change to each
//! block. A lagging peer can skip intermediate versions. File lengths and
//! removal receipts travel with block data, in the same transaction as the vote.
use super::Stamp;
use crate::{
    Store,
    journal::{partition_dir, segment_path},
    packing::packed_path,
};
use anyhow::{Result, ensure};
use prost::Message;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

const BLOCK: i64 = 64 * 1024;
pub(super) const SCHEMA: &str = "
CREATE TABLE files(name TEXT PRIMARY KEY, size INTEGER NOT NULL, term INTEGER, seq INTEGER) WITHOUT ROWID;
CREATE TABLE blocks(name TEXT, pos INTEGER, data BLOB NOT NULL, crc INTEGER,
    term INTEGER, seq INTEGER, PRIMARY KEY(name,pos)) WITHOUT ROWID;
CREATE INDEX changed_files ON files(term,seq);
CREATE INDEX changed_blocks ON blocks(term,seq);
CREATE TABLE volume(bytes INTEGER NOT NULL, stored INTEGER NOT NULL);
INSERT INTO volume VALUES(0,0);
CREATE TRIGGER add_block AFTER INSERT ON blocks BEGIN
    UPDATE volume SET stored=stored+length(new.data);
END;
CREATE TRIGGER update_block AFTER UPDATE ON blocks BEGIN
    UPDATE volume SET stored=stored+length(new.data)-length(old.data);
END;
CREATE TRIGGER drop_block AFTER DELETE ON blocks BEGIN
    UPDATE volume SET stored=stored-length(old.data);
END;
CREATE TRIGGER add_file AFTER INSERT ON files BEGIN
    UPDATE volume SET bytes=bytes+max(0,new.size);
END;
CREATE TRIGGER resize_file AFTER UPDATE ON files BEGIN
    UPDATE volume SET bytes=bytes+max(0,new.size)-max(0,old.size);
END;
CREATE TRIGGER drop_file AFTER DELETE ON files BEGIN
    UPDATE volume SET bytes=bytes-max(0,old.size);
END;";

#[derive(Serialize, Deserialize, Copy, Clone, Debug)]
pub(super) enum Name {
    Database,
    Journal(u32, u64, bool),
}

impl Name {
    fn path(self, root: &Path) -> PathBuf {
        match self {
            Self::Database => root.join("index.sqlite"),
            Self::Journal(p, n, false) => segment_path(&partition_dir(root, p), n),
            Self::Journal(p, n, true) => packed_path(&partition_dir(root, p), n),
        }
    }
}

pub(super) fn size(db: &Connection) -> Result<i64> {
    let (expected, stored): (i64, i64) =
        db.query_row("SELECT bytes,stored FROM volume", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    ensure!(stored == expected, "incomplete voter state");
    Ok(stored)
}

fn resize(db: &Connection, name: &str, len: i64, stamp: Stamp) -> Result<()> {
    db.prepare_cached("DELETE FROM blocks WHERE name=? AND pos>=?")?
        .execute(params![name, len])?;
    db.prepare_cached(
        "INSERT INTO files VALUES(?1,?2,?3,?4) ON CONFLICT(name)
        DO UPDATE SET size=?2,term=?3,seq=?4 WHERE size!=?2",
    )?
    .execute(params![name, len, stamp.0, stamp.1])?;
    Ok(())
}

fn checksum(name: &str, pos: i64, data: &[u8]) -> u32 {
    let mut crc = crc32fast::Hasher::new();
    crc.update(name.as_bytes());
    crc.update(&pos.to_be_bytes());
    crc.update(data);
    crc.finalize()
}

fn put(db: &Connection, name: &str, pos: i64, data: &[u8], stamp: Stamp) -> Result<()> {
    db.prepare_cached(
        "INSERT INTO blocks VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(name,pos)
        DO UPDATE SET data=?3,crc=?4,term=?5,seq=?6 WHERE data!=?3",
    )?
    .execute(params![
        name,
        pos,
        data,
        checksum(name, pos, data),
        stamp.0,
        stamp.1
    ])?;
    Ok(())
}

// Only the private leader workspace writes this WAL. Start each operation
// with a truncated WAL and disable auto-checkpoints. SQLite determines the
// committed prefix and performs the checkpoint. Use only frame page numbers
// as dirty hints, never WAL payloads, including after a rollback.
// https://www.sqlite.org/fileformat2.html#walformat
fn checkpoint(s: &Store, initial: bool) -> Result<BTreeSet<i64>> {
    let mut dirty = BTreeSet::new();
    let (busy, frames, copied): (i64, i64, i64) =
        s.db.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?;
    ensure!(
        busy == 0 && frames >= 0 && frames == copied,
        "incomplete coordinator checkpoint"
    );
    if !initial && frames > 0 {
        let mut wal = File::open(s.data_dir().join("index.sqlite-wal"))?;
        let page: i64 = s.db.query_row("PRAGMA page_size", [], |r| r.get(0))?;
        for i in 0..frames {
            wal.seek(SeekFrom::Start((32 + i * (24 + page)) as u64))?;
            let mut bytes = [0; 4];
            wal.read_exact(&mut bytes)?;
            let n = i64::from(u32::from_be_bytes(bytes));
            ensure!(n > 0, "invalid WAL page");
            dirty.insert((n - 1) * page / BLOCK * BLOCK);
        }
    }
    let status: i64 =
        s.db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
    ensure!(status == 0, "busy coordinator checkpoint");
    Ok(dirty)
}

fn capture_file(
    db: &Connection,
    root: &Path,
    key: Name,
    stamp: Stamp,
    dirty: Option<BTreeSet<i64>>,
) -> Result<()> {
    let name = serde_json::to_string(&key)?;
    let mut file = File::open(key.path(root))?;
    let len = i64::try_from(file.metadata()?.len())?;
    let prev: i64 = db
        .query_row("SELECT size FROM files WHERE name=?", [&name], |r| r.get(0))
        .optional()?
        .unwrap_or(0);
    resize(db, &name, len, stamp)?;
    let mut buf = vec![0; BLOCK as usize];
    let mut save = |pos: i64| -> Result<()> {
        if pos < len {
            let bytes = &mut buf[..(len - pos).min(BLOCK) as usize];
            file.seek(SeekFrom::Start(pos as u64))?;
            file.read_exact(bytes)?;
            put(db, &name, pos, bytes, stamp)?;
        }
        Ok(())
    };
    let scan = matches!(key, Name::Database) && stamp.1 == 1;
    let start = if scan {
        0
    } else if len == prev {
        len
    } else {
        prev.min(len).max(0) / BLOCK * BLOCK
    };
    if let Some(changes) = dirty {
        for pos in changes.range(..start) {
            save(*pos)?;
        }
    }
    // Journal segments are append-only until packed or removed. Rewrite
    // just the previous partial block plus the newly appended suffix.
    for pos in (start..len).step_by(BLOCK as usize) {
        save(pos)?;
    }
    Ok(())
}

pub(super) fn capture(db: &Connection, s: &mut Store, stamp: Stamp) -> Result<()> {
    s.ensure_writable()?;
    let initial = stamp.1 == 1;
    let dirty = checkpoint(s, initial)?;
    capture_file(db, s.data_dir(), Name::Database, stamp, Some(dirty))?;
    let mut changes = std::mem::take(s.replication.as_mut().unwrap());
    if initial {
        db.execute("DELETE FROM files WHERE size<0 AND term<?", [stamp.0])?;
        for p in s.partition_ids() {
            let last = s.journal(p)?.try_lock()?.active_segment();
            for n in 0..=last {
                if s.packed.get(&(p, n)) != Some(&0) {
                    changes.insert((p, n));
                }
            }
        }
    }
    for (p, n) in changes {
        let packed = s.packed.get(&(p, n));
        if packed.is_some() {
            let old = Name::Journal(p, n, packed == Some(&0));
            resize(db, &serde_json::to_string(&old)?, -1, stamp)?;
        }
        if packed != Some(&0) {
            capture_file(
                db,
                s.data_dir(),
                Name::Journal(p, n, packed.is_some()),
                stamp,
                None,
            )?;
        }
    }
    size(db)?;
    Ok(())
}

// A transfer carries file lengths first, then changed blocks. A bounded
// frame and an explicit checksum trailer make EOF different from success.
#[derive(prost::Message)]
struct Frame {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(int64, tag = "2")]
    pos: i64,
    #[prost(int64, tag = "3")]
    size: i64,
    #[prost(bytes, tag = "4")]
    data: Vec<u8>,
}

pub(super) fn send(db: &Connection, after: Stamp, mut out: impl Write) -> Result<u64> {
    let mut crc = crc32fast::Hasher::new();
    let mut bytes = 0;
    let mut buf = Vec::new();
    let mut write = |frame: Frame| -> Result<()> {
        // Send the prefix with the body, but checksum only the protobuf bytes.
        buf.clear();
        buf.extend_from_slice(&[0; 4]);
        frame.encode(&mut buf)?;
        let len = (buf.len() - 4) as u32;
        buf[..4].copy_from_slice(&len.to_be_bytes());
        crc.update(&buf[4..]);
        out.write_all(&buf)?;
        bytes += buf.len() as u64;
        Ok(())
    };
    let mut files = db.prepare("SELECT name,size FROM files WHERE (term,seq)>(?,?)")?;
    let mut rows = files.query(params![after.0, after.1])?;
    while let Some(r) = rows.next()? {
        write(Frame {
            name: r.get(0)?,
            pos: -1,
            size: r.get(1)?,
            data: vec![],
        })?;
    }
    let mut blocks = db.prepare("SELECT name,pos,data,crc FROM blocks WHERE (term,seq)>(?,?)")?;
    let mut rows = blocks.query(params![after.0, after.1])?;
    while let Some(r) = rows.next()? {
        let name: String = r.get(0)?;
        let pos: i64 = r.get(1)?;
        let data: Vec<u8> = r.get(2)?;
        ensure!(
            checksum(&name, pos, &data) == r.get::<_, u32>(3)?,
            "corrupt voter block"
        );
        write(Frame {
            name,
            pos,
            size: 0,
            data,
        })?;
    }
    out.write_all(&0u32.to_be_bytes())?;
    out.write_all(&crc.finalize().to_be_bytes())?;
    out.flush()?;
    Ok(bytes + 8)
}

pub(super) fn receive(
    db: &Connection,
    stamp: Stamp,
    full: bool,
    mut input: impl Read,
) -> Result<()> {
    if full {
        db.execute_batch("DELETE FROM blocks; DELETE FROM files;")?;
    }
    let mut crc = crc32fast::Hasher::new();
    let mut buf = vec![0; BLOCK as usize + 256];
    loop {
        let mut n = [0; 4];
        input.read_exact(&mut n)?;
        let len = u32::from_be_bytes(n) as usize;
        if len == 0 {
            input.read_exact(&mut n)?;
            ensure!(crc.finalize() == u32::from_be_bytes(n), "corrupt transfer");
            break;
        }
        ensure!(len <= buf.len(), "oversize replication frame");
        input.read_exact(&mut buf[..len])?;
        crc.update(&buf[..len]);
        let f = Frame::decode(&buf[..len])?;
        let key: Name = serde_json::from_str(&f.name)?;
        ensure!(serde_json::to_string(&key)? == f.name, "invalid file name");
        if f.pos == -1 {
            ensure!(
                f.size >= -1 && f.data.is_empty() && (!matches!(key, Name::Database) || f.size > 0),
                "invalid file length"
            );
            resize(db, &f.name, f.size, stamp)?;
        } else {
            let length: i64 = db
                .prepare_cached("SELECT size FROM files WHERE name=?")?
                .query_row([&f.name], |r| r.get(0))?;
            ensure!(
                f.pos >= 0
                    && f.pos < length
                    && f.pos % BLOCK == 0
                    && f.data.len() as i64 == (length - f.pos).min(BLOCK),
                "invalid block"
            );
            put(db, &f.name, f.pos, &f.data, stamp)?;
        }
    }
    Ok(())
}

pub(super) fn install(db: &Connection, root: Option<&Path>) -> Result<()> {
    let mut total = 0;
    let mut index = false;
    let mut files = db.prepare("SELECT name,size FROM files WHERE size>=0")?;
    let mut blocks = db.prepare("SELECT pos,data,crc FROM blocks WHERE name=? ORDER BY pos")?;
    let mut rows = files.query([])?;
    while let Some(r) = rows.next()? {
        let name: String = r.get(0)?;
        let key: Name = serde_json::from_str(&name)?;
        index |= matches!(key, Name::Database);
        let mut file = if let Some(root) = root {
            let path = key.path(root);
            fs::create_dir_all(path.parent().unwrap())?;
            Some(File::create_new(path)?)
        } else {
            None
        };
        let mut offset = 0i64;
        let mut parts = blocks.query([&name])?;
        while let Some(part) = parts.next()? {
            let data = part.get_ref(1)?.as_blob()?;
            ensure!(
                part.get::<_, i64>(0)? == offset
                    && part.get::<_, u32>(2)? == checksum(&name, offset, data),
                "invalid voter block"
            );
            if let Some(f) = file.as_mut() {
                f.write_all(data)?;
            }
            offset += data.len() as i64;
        }
        ensure!(offset == r.get::<_, i64>(1)?, "incomplete voter file");
        total += offset;
    }
    ensure!(
        total == size(db)? && (index || total == 0),
        "incomplete replica"
    );
    Ok(())
}

// Protocol 1 stored one compressed protobuf in the vote. Convert it under
// the voter lock in a single transaction before opening the peer listener.
#[derive(Message)]
struct Image {
    #[prost(bytes, tag = "1")]
    database: Vec<u8>,
    #[prost(message, repeated, tag = "2")]
    segments: Vec<Segment>,
}

#[derive(Message)]
struct Segment {
    #[prost(uint32, tag = "1")]
    partition: u32,
    #[prost(uint64, tag = "2")]
    number: u64,
    #[prost(bool, tag = "3")]
    packed: bool,
    #[prost(bytes, tag = "4")]
    bytes: Vec<u8>,
}

pub(super) fn upgrade(db: &mut Connection, id: i64, old: &str, domain: &str) -> Result<()> {
    let legacy: bool = db.query_row(
        "SELECT id=? AND domain=? FROM voter",
        params![id, old],
        |r| r.get(0),
    )?;
    if !legacy {
        return Ok(());
    }
    let tx = db.transaction()?;
    let (data, crc, stamp): (Vec<u8>, u32, Stamp) =
        tx.query_row("SELECT image,checksum,ballot,seq FROM voter", [], |r| {
            Ok((r.get(0)?, r.get(1)?, (r.get(2)?, r.get(3)?)))
        })?;
    ensure!(crc32fast::hash(&data) == crc, "legacy checksum mismatch");
    tx.execute_batch(SCHEMA)?;
    if !data.is_empty() {
        let mut bytes = vec![];
        // Only v1 blobs had this bound. Limit expansion of corrupt old data.
        const LEGACY_MAX: u64 = 256 << 20;
        zstd::Decoder::new(data.as_slice())?
            .take(LEGACY_MAX + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() as u64 <= LEGACY_MAX, "invalid legacy image");
        let image = Image::decode(bytes.as_slice())?;
        ensure!(!image.database.is_empty(), "missing legacy index");
        let save = |key: Name, data: &[u8]| -> Result<()> {
            let name = serde_json::to_string(&key)?;
            resize(&tx, &name, data.len() as i64, stamp)?;
            for (i, block) in data.chunks(BLOCK as usize).enumerate() {
                put(&tx, &name, i as i64 * BLOCK, block, stamp)?;
            }
            Ok(())
        };
        save(Name::Database, &image.database)?;
        for s in image.segments {
            save(Name::Journal(s.partition, s.number, s.packed), &s.bytes)?;
        }
    }
    tx.execute_batch(
        "ALTER TABLE voter DROP COLUMN image; ALTER TABLE voter DROP COLUMN checksum;",
    )?;
    tx.execute("UPDATE voter SET domain=?", [domain])?;
    tx.commit()?;
    Ok(())
}
