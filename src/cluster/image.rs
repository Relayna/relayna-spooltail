//! Capture every authoritative file under the broker operation gate. A voter
//! never opens these files. Only a newly elected writer materializes a copy.
use crate::{
    Store,
    journal::{partition_dir, segment_path},
    packing::packed_path,
};
use anyhow::{Result, ensure};
use prost::Message;
use std::{fs, io::Read, path::Path};

pub(super) const LIMIT: usize = 256 * 1024 * 1024;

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

impl Segment {
    fn path(&self, root: &Path) -> std::path::PathBuf {
        let dir = partition_dir(root, self.partition);
        if self.packed {
            packed_path(&dir, self.number)
        } else {
            segment_path(&dir, self.number)
        }
    }
}

pub(super) fn capture(store: &Store) -> Result<(Vec<u8>, usize)> {
    store.ensure_writable()?;
    let root = store.data_dir();
    let tmp = tempfile::tempdir_in(root)?;
    let path = tmp.path().join("index.sqlite");
    store
        .db
        .backup("main", &path, rusqlite::backup::NO_PROGRESS)?;
    let mut image = Image {
        database: fs::read(path)?,
        segments: Vec::new(),
    };
    let mut size = image.encoded_len();
    for partition in store.partition_ids() {
        let last = store.journal(partition)?.try_lock()?.active_segment();
        for number in 0..=last {
            let packed = store.packed.get(&(partition, number));
            if packed == Some(&0) {
                continue;
            }
            let mut segment = Segment {
                partition,
                number,
                packed: packed.is_some(),
                bytes: Vec::new(),
            };
            segment.bytes = fs::read(segment.path(root))?;
            size += segment.bytes.len();
            ensure!(size <= LIMIT, "cluster image too large");
            image.segments.push(segment);
        }
    }
    ensure!(image.encoded_len() <= LIMIT, "cluster image too large");
    let data = zstd::encode_all(image.encode_to_vec().as_slice(), 1)?;
    ensure!(data.len() <= LIMIT, "compressed cluster image too large");
    Ok((data, image.encoded_len()))
}

pub(super) fn install(root: &Path, data: &[u8]) -> Result<()> {
    if data.is_empty() {
        return Ok(());
    }
    let mut bytes = Vec::new();
    zstd::Decoder::new(data)?
        .take(LIMIT as u64 + 1)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= LIMIT, "cluster image too large");
    let image = Image::decode(bytes.as_slice())?;
    ensure!(!image.database.is_empty(), "empty cluster database");
    fs::write(root.join("index.sqlite"), image.database)?;
    for segment in image.segments {
        fs::create_dir_all(partition_dir(root, segment.partition))?;
        fs::write(segment.path(root), segment.bytes)?;
    }
    Ok(())
}
