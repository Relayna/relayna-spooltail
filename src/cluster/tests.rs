use super::*;
use crate::journal::segment_path;

#[test]
fn image_restores_partition_files_and_skips_retired_segments() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut s = Store::open(dir.path())?;
    s.ensure_partition(1)?;
    // Exercise both manifest cases with synthetic files. The capture layer
    // must obey coordinator receipts even before obsolete files are unlinked.
    s.packed.insert((0, 0), 0);
    s.packed.insert((1, 0), 4);
    let partition = crate::journal::partition_dir(dir.path(), 1);
    fs::write(crate::packing::packed_path(&partition, 0), b"test")?;
    let (bytes, size) = image::capture(&s)?;
    assert!(size > 0);
    let target = tempfile::tempdir()?;
    image::install(target.path(), &bytes)?;
    assert!(!segment_path(target.path(), 0).exists());
    let restored = crate::journal::partition_dir(target.path(), 1);
    assert_eq!(
        fs::read(crate::packing::packed_path(&restored, 0))?,
        b"test"
    );
    assert!(image::install(target.path(), &bytes[..bytes.len() / 2]).is_err());
    Ok(())
}
