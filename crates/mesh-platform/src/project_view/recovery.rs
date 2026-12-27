//! Opaque stop receipts in the private profile. Only the project coordinator
//! interprets a receipt or decides when a new round may replace the old one.
use super::{invalid, profile};
use crate::{os, publish_exclusive_hardlink, PlatformError};
use std::{
    fs,
    io::{ErrorKind, Read, Write},
    path::Path,
};

pub const OUTBOX: &str = "project-stop.out";
pub const INBOX: &str = "project-stop.in";
pub const OFFLINE: &str = "project-link.offline";
const LIMIT: usize = 4096;

/// A drill marker only disables this project's link. Any directory entry,
/// including a dangling link, or a failed check counts as offline.
pub fn offline(data: &Path) -> bool {
    let Ok(root) = profile(data) else {
        return true;
    };
    !matches!(fs::symlink_metadata(root.join(OFFLINE)), Err(e) if e.kind() == ErrorKind::NotFound)
}

fn read(path: &Path) -> Result<Option<(String, Vec<u8>)>, PlatformError> {
    let meta = match fs::symlink_metadata(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        other => other?,
    };
    os::project_file(path)?;
    if !(1..=LIMIT as u64).contains(&meta.len()) {
        return Err(invalid());
    }
    let identity = os::project_location(path)?;
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(LIMIT as u64 + 1)
        .read_to_end(&mut bytes)?;
    os::project_file(path)?;
    if bytes.len() as u64 != meta.len()
        || identity != os::project_location(path)?
        || meta.modified()? != fs::symlink_metadata(path)?.modified()?
    {
        return Err(invalid());
    }
    Ok(Some((identity, bytes)))
}

/// Read without consuming the inbox. Absence and failed validation are distinct.
pub fn load(data: &Path) -> Result<Option<Vec<u8>>, PlatformError> {
    Ok(read(&profile(data)?.join(INBOX))?.map(|(_, bytes)| bytes))
}

/// The caller owns the profile writer lock. Preserve an identical receipt and
/// never overwrite an existing entry that failed validation.
pub fn publish(data: &Path, bytes: &[u8]) -> Result<(), PlatformError> {
    if !(1..=LIMIT).contains(&bytes.len()) {
        return Err(invalid());
    }
    let root = profile(data)?;
    let root_id = os::project_location(&root)?;
    let out = root.join(OUTBOX);
    let previous = read(&out)?;
    if previous.as_ref().is_some_and(|(_, old)| old == bytes) {
        return os::sync_directory(&root);
    }

    // Verify the inherited file ACL before writing any receipt bytes. The
    // exclusive helper creates an empty, single-link file in the same folder.
    let name = format!(".project-stop.{}.tmp", uuid::Uuid::new_v4().simple());
    if !publish_exclusive_hardlink(&root, &name, &[])? {
        return Err(invalid());
    }
    let stage = root.join(name);
    let result = (|| {
        os::project_file(&stage)?;
        let stage_id = os::project_location(&stage)?;
        let mut file = fs::OpenOptions::new().write(true).open(&stage)?;
        if file.metadata()?.len() != 0 || os::project_location(&stage)? != stage_id {
            return Err(invalid());
        }
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        let (id, written) = read(&stage)?.ok_or_else(invalid)?;
        if id != stage_id
            || written != bytes
            || os::project_location(&profile(data)?)? != root_id
            || read(&out)? != previous
        {
            return Err(invalid());
        }
        fs::rename(&stage, &out)?;
        os::project_file(&out)?;
        os::sync_directory(&root)
    })();
    if result.is_err() {
        let _ = fs::remove_file(stage);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{project_view::create_profile, resolve_local_dir_for_config, write_private_atomic};
    use std::path::PathBuf;

    fn setup() -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let root = PathBuf::from(resolve_local_dir_for_config(temp.path()).unwrap()).join("pair");
        create_profile(&root).unwrap();
        (temp, root)
    }

    #[test]
    fn opaque_receipts_are_atomic_idempotent_and_directional() {
        let (_temp, root) = setup();
        let out = root.join(OUTBOX);
        let first = [0xff];
        let next = [0; LIMIT];
        publish(&root, &first).unwrap();
        let original = os::project_location(&out).unwrap();
        assert!(load(&root).unwrap().is_none());
        publish(&root, &first).unwrap();
        assert_eq!(os::project_location(&out).unwrap(), original);
        publish(&root, &next).unwrap();
        assert_ne!(os::project_location(&out).unwrap(), original);
        os::project_file(&out).unwrap();
        assert_eq!(fs::read(&out).unwrap(), next);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
        for bytes in [first.as_slice(), next.as_slice()] {
            write_private_atomic(&root.join(INBOX), bytes).unwrap();
            assert_eq!(load(&root).unwrap().as_deref(), Some(bytes));
            assert_eq!(load(&root).unwrap().as_deref(), Some(bytes));
        }
    }

    #[test]
    fn malformed_lengths_are_never_read_published_or_replaced() {
        let (_temp, root) = setup();
        let out = root.join(OUTBOX);
        for bytes in [&[][..], &[0; LIMIT + 1][..]] {
            write_private_atomic(&out, b"original").unwrap();
            assert!(publish(&root, bytes).is_err());
            assert_eq!(fs::read(&out).unwrap(), b"original");
            write_private_atomic(&root.join(INBOX), bytes).unwrap();
            write_private_atomic(&out, bytes).unwrap();
            assert!(load(&root).is_err());
            assert!(publish(&root, b"new").is_err());
            assert_eq!(fs::read(&out).unwrap(), bytes);
        }
    }

    #[test]
    fn reject_aliases_even_for_matching_content_and_preserve_abnormal_entries() {
        let (_temp, root) = setup();
        let out = root.join(OUTBOX);
        let inbox = root.join(INBOX);
        publish(&root, b"old").unwrap();
        fs::hard_link(&out, &inbox).unwrap();
        assert!(load(&root).is_err());
        assert!(publish(&root, b"old").is_err());
        assert!(publish(&root, b"new").is_err());
        assert_eq!(fs::read(&out).unwrap(), b"old");
        for path in [&inbox, &out] {
            fs::remove_file(path).unwrap();
            fs::create_dir(path).unwrap();
        }
        assert!(load(&root).is_err());
        assert!(publish(&root, b"new").is_err());
        assert!(out.is_dir());
    }

    #[test]
    fn offline_is_local_and_does_not_block_receipt_exchange() {
        let (_temp, root) = setup();
        let other = root.join("other");
        assert!(offline(&other));
        assert!(load(&other).is_err());
        assert!(publish(&other, b"new").is_err());
        assert!(!other.exists());
        create_profile(&other).unwrap();
        let marker = root.join(OFFLINE);
        assert!(!offline(&root));
        write_private_atomic(&marker, b"").unwrap();
        assert!(offline(&root));
        assert!(!offline(&other));
        publish(&root, b"old").unwrap();
        write_private_atomic(&root.join(INBOX), b"new").unwrap();
        assert!(load(&root).unwrap().is_some());
        fs::remove_file(&marker).unwrap();
        assert!(!offline(&root));
        fs::create_dir(&marker).unwrap();
        assert!(offline(&root));
    }
}
