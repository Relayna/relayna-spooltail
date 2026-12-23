//! Disk admission and volume accounting.
use crate::{Broker, Problem, Store, journal::partition_dir};
use anyhow::{Context, Result};
use serde::Serialize;
use std::{fs, path::Path};

const METADATA_ALLOWANCE: u64 = 64 * 1024;

#[derive(Default)]
pub(crate) struct Space {
    pub reserve: u64,
    pub limit: u64,
    pack_bytes: u64,
    packing_space_pauses: u64,
}

impl Space {
    pub fn configure() -> Result<Self> {
        fn bytes(key: &str) -> Result<u64> {
            match std::env::var(key) {
                Ok(value) => value
                    .parse()
                    .with_context(|| format!("{key} must be a nonnegative integer")),
                Err(std::env::VarError::NotPresent) => Ok(0),
                Err(error) => Err(error).with_context(|| format!("read {key}")),
            }
        }
        Ok(Self {
            limit: bytes("SPOOLTAIL_DISK_LIMIT_BYTES")?,
            reserve: bytes("SPOOLTAIL_DISK_RESERVE_BYTES")?,
            ..Self::default()
        })
    }
}

// The volume may be expanded while the broker is running.
pub(crate) fn floor(total: u64, reserve: u64, limit: u64) -> u64 {
    if limit == 0 {
        reserve
    } else {
        reserve.max(total.saturating_sub(limit))
    }
}

#[cfg(unix)]
pub(crate) fn volume_space(path: &Path) -> Result<(u64, u64)> {
    use std::{ffi::CString, mem::MaybeUninit, os::unix::ffi::OsStrExt};
    let path = CString::new(path.as_os_str().as_bytes())?;
    let mut stats = MaybeUninit::<libc::statvfs>::uninit();
    // statvfs initializes the object on success and does not retain either pointer.
    if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error()).context("measure broker volume free space");
    }
    let stats = unsafe { stats.assume_init() };
    let bytes =
        |blocks: u128| (blocks * u128::from(stats.f_frsize)).min(u128::from(u64::MAX)) as u64;
    Ok((bytes(stats.f_bavail.into()), bytes(stats.f_blocks.into())))
}

#[cfg(not(unix))]
pub(crate) fn volume_space(_: &Path) -> Result<(u64, u64)> {
    anyhow::bail!("volume space measurement requires Unix")
}

impl Store {
    fn append_reservations(&self) -> Result<u64> {
        Ok(self
            .db
            .query_row(
                "SELECT COALESCE(SUM(reserved_bytes),0) FROM appending",
                [],
                |r| r.get::<_, i64>(0),
            )?
            .try_into()?)
    }

    pub(crate) fn disk_reservations(&self) -> Result<u64> {
        Ok(self
            .space
            .pack_bytes
            .saturating_add(self.append_reservations()?))
    }

    pub fn admit_disk_write(&self, body: u64, allow_reserve: bool) -> Result<u64> {
        self.check_space(body, allow_reserve, self.space.limit)
    }

    // Packing and archiving make reclamation possible even at the admission
    // limit. They must still respect the physical reserve.
    pub(crate) fn admit_maintenance(&self, body: u64) -> Result<u64> {
        self.check_space(body, false, 0)
    }

    fn check_space(&self, body: u64, allow_reserve: bool, limit: u64) -> Result<u64> {
        if self.space.reserve == 0 && self.space.limit == 0 {
            return Ok(0);
        }
        let needed = body.saturating_add(METADATA_ALLOWANCE);
        let (free, total) = volume_space(self.data_dir())?;
        let floor = if allow_reserve {
            0
        } else {
            floor(total, self.space.reserve, limit)
        };
        let threshold = floor
            .saturating_add(self.disk_reservations()?)
            .saturating_add(needed);
        if free < threshold {
            return Err(Problem::Capacity.into());
        }
        Ok(needed)
    }

    pub fn reserve_pack_space(&mut self, bytes: u64) -> Result<bool> {
        match self.admit_maintenance(bytes) {
            Ok(reserved) => {
                self.space.pack_bytes = reserved;
                Ok(true)
            }
            Err(error) if matches!(error.downcast_ref(), Some(Problem::Capacity)) => {
                self.space.packing_space_pauses += 1;
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    pub fn release_pack_space(&mut self) {
        self.space.pack_bytes = 0;
    }
}

#[derive(Serialize)]
pub(crate) struct Stats {
    pub payload_reads: u64,
    pub recovered_frames: u64,
    pub automatic_task_moves: u64,
    pub free_bytes: u64,
    pub disk_reserve_bytes: u64,
    pub raw_journal_bytes: u64,
    pub packed_journal_bytes: u64,
    pub archive_pending_records: u64,
    pub retired_segments: u64,
    pub packing_space_pauses: u64,
    pub disk_limit_bytes: u64,
    pub admission_available_bytes: u64,
    pub coordinator_reusable_bytes: u64,
}

impl Broker {
    pub async fn stats(&self) -> Result<Stats> {
        Ok(self.stats_with_volume().await?.0)
    }

    pub(crate) async fn stats_with_volume(&self) -> Result<(Stats, u64)> {
        let (mut stats, dir, partitions, reserved) = self
            .run(|store| {
                let pending: i64 = store.db.query_row(
                    "SELECT COALESCE(SUM((SELECT COUNT(*) FROM records AS r
                    WHERE r.topic=p.topic AND r.offset>=COALESCE(
                        (SELECT first_offset FROM floors WHERE topic=p.topic),1))),0)
                 FROM retention_policies AS p",
                    [],
                    |r| r.get(0),
                )?;
                let reusable: i64 = store.db.query_row(
                    "SELECT page_size * freelist_count FROM pragma_page_size(), pragma_freelist_count()",
                    [],
                    |row| row.get(0),
                )?;
                Ok((
                    Stats {
                        payload_reads: store.payload_reads.get(),
                        recovered_frames: store.recovered_frames.try_into()?,
                        automatic_task_moves: store.automatic_moves,
                        free_bytes: 0,
                        disk_limit_bytes: store.space.limit,
                        admission_available_bytes: 0,
                        coordinator_reusable_bytes: reusable.try_into()?,
                        disk_reserve_bytes: store.space.reserve,
                        raw_journal_bytes: 0,
                        packed_journal_bytes: 0,
                        archive_pending_records: pending.try_into()?,
                        packing_space_pauses: store.space.packing_space_pauses,
                        retired_segments: store
                            .packed
                            .values()
                            .filter(|&&len| len == 0)
                            .count()
                            .try_into()?,
                    },
                    store.data_dir().to_owned(),
                    store.partition_ids(),
                    store.disk_reservations()?,
                ))
            })
            .await?;
        tokio::task::spawn_blocking(move || {
            let (free, total_bytes) = volume_space(&dir)?;
            stats.free_bytes = free;
            stats.admission_available_bytes = free
                .saturating_sub(floor(
                    total_bytes,
                    stats.disk_reserve_bytes,
                    stats.disk_limit_bytes,
                ))
                .saturating_sub(reserved);
            for partition in partitions {
                for entry in fs::read_dir(partition_dir(&dir, partition))? {
                    let entry = entry?;
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    let total = if name.ends_with(".seg") {
                        &mut stats.raw_journal_bytes
                    } else if name.ends_with(".seg.zst") {
                        &mut stats.packed_journal_bytes
                    } else {
                        continue;
                    };
                    match entry.metadata() {
                        Ok(m) if m.is_file() => *total += m.len(),
                        Ok(_) => {}
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                        Err(err) => return Err(err.into()),
                    }
                }
            }
            Ok((stats, total_bytes))
        })
        .await?
    }
}
