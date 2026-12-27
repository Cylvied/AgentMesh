//! A private, per-profile checkpoint, separate from both the communication
//! database and the account's writable project register. The caller holds the
//! profile instance lock for the lifetime of a writer.
mod checklist;
mod delivery;
pub use checklist::checklist_bytes;
pub use delivery::DeliveryFile;
pub mod recovery;

use crate::{os, verify_allowed_folder, write_private_atomic, PlatformError};
use std::{
    fs,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

pub const GRANT_FILE: &str = "project-view.json";
const DIR: &str = "project-view-v1";
const HEAD: &str = "view.head";
const SLOTS: [&str; 2] = ["view-a.json", "view-b.json"];
const MAX_BYTES: u64 = 24 * 1024 * 1024;
fn invalid() -> PlatformError {
    PlatformError::InsecurePermissions("project view unavailable".into())
}
fn profile(data: &Path) -> Result<PathBuf, PlatformError> {
    let base = verify_allowed_folder(data.to_str().ok_or_else(invalid)?)?;
    os::project_dir(&base)?;
    Ok(base)
}
/// Create a private directory with inheritable account-only permissions.
pub fn create_profile(data: &Path) -> Result<(), PlatformError> {
    let parent = data.parent().ok_or_else(invalid)?;
    verify_allowed_folder(parent.to_str().ok_or_else(invalid)?)?;
    if data.try_exists()? {
        return Err(invalid());
    }
    os::project_dir(data)?;
    profile(data)?;
    Ok(())
}
pub fn grant_bytes(data: &Path) -> Result<Vec<u8>, PlatformError> {
    permission(data, GRANT_FILE)
}
/// Paired grants are installed once. A deleted or replaced permission,
/// even with the same text, must not revive a dormant transfer.
pub fn handoff_bytes(data: &Path) -> Result<(Vec<u8>, String), PlatformError> {
    let root = profile(data)?;
    let name = mesh_protocol::handoff::FILE;
    let file = root.join(name);
    let identity = || -> Result<String, PlatformError> {
        os::project_file(&file)?;
        let modified = fs::metadata(&file)?
            .modified()?
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| invalid())?
            .as_nanos();
        Ok(format!("{}/{modified}", os::project_location(&file)?))
    };
    let before = identity()?;
    let bytes = permission(&root, name)?;
    if before != identity()? {
        return Err(invalid());
    }
    Ok((bytes, mesh_protocol::sha256_hex(before.as_bytes())))
}
fn permission(data: &Path, filename: &str) -> Result<Vec<u8>, PlatformError> {
    let root = profile(data)?;
    os::project_file(&root.join("config.json"))?;
    let path = root.join(filename);
    os::project_file(&path)?;
    if fs::metadata(&path)?.len() > 4096 {
        return Err(invalid());
    }
    Ok(fs::read(path)?)
}
pub fn initialized(data: &Path) -> bool {
    data.join(DIR).try_exists().unwrap_or(true)
}
fn location(root: &Path, reader: bool) -> Result<String, PlatformError> {
    let owner = root.parent().ok_or_else(invalid)?;
    Ok(format!(
        "{}/{}/{}",
        os::project_location(owner)?,
        os::project_location(root)?,
        if reader { "reader" } else { "source" }
    ))
}
// A small, preallocated stop record lives on the locked file, independent
// of the much larger alternating image slots. Torn records fail closed.
const FENCE_BYTES: usize = 73;
fn fence_bytes(identity: &str, epoch: u64, conflict: bool) -> Vec<u8> {
    let mut mark = epoch.to_be_bytes().to_vec();
    mark.push(u8::from(conflict));
    let mut input = identity.as_bytes().to_vec();
    input.extend_from_slice(&mark);
    mark.extend_from_slice(mesh_protocol::sha256_hex(&input).as_bytes());
    mark
}
fn initial_lock(identity: &str) -> Vec<u8> {
    let mut mark = identity.as_bytes().to_vec();
    mark.extend(fence_bytes(identity, 0, false));
    mark.extend_from_slice(b"/first");
    mark
}
pub struct ViewHome {
    root: PathBuf,
    identity: String,
    handle: fs::File,
    lock_id: String,
    reader: bool,
}
impl ViewHome {
    pub fn open(data: &Path, create: bool) -> Result<Self, PlatformError> {
        Self::open_role(data, create, false)
    }
    pub fn open_reader(data: &Path, create: bool) -> Result<Self, PlatformError> {
        Self::open_role(data, create, true)
    }
    fn open_role(data: &Path, create: bool, reader: bool) -> Result<Self, PlatformError> {
        let root = profile(data)?.join(DIR);
        let fresh = !root.try_exists()?;
        if fresh && !create {
            return Err(invalid());
        }
        if !fresh {
            verify_allowed_folder(root.to_str().ok_or_else(invalid)?)?;
        }
        os::project_dir(&root)?;
        let identity = location(&root, reader)?;
        // File identity is shared even across Windows logon sessions and
        // case variants of the same directory.
        let lock = root.join("view.lock");
        if fresh
            && !crate::publish_exclusive_hardlink(&root, "view.lock", &initial_lock(&identity))?
        {
            return Err(invalid());
        }
        os::project_file(&lock)?;
        let handle = fs::OpenOptions::new().read(true).write(true).open(&lock)?;
        handle
            .try_lock()
            .map_err(|_| PlatformError::AlreadyRunning)?;
        let home = Self {
            handle,
            reader,
            lock_id: os::project_location(&lock)?,
            root,
            identity,
        };
        home.current()?;
        if fresh {
            os::sync_directory(data)?;
        }
        Ok(home)
    }
    fn lock_state(&self) -> Result<(bool, u64, bool), PlatformError> {
        verify_allowed_folder(self.root.to_str().ok_or_else(invalid)?)?;
        os::project_dir(&self.root)?;
        let lock = self.root.join("view.lock");
        os::project_file(&lock)?;
        let mut handle = &self.handle;
        handle.seek(SeekFrom::Start(0))?;
        let mut mark = Vec::new();
        handle.take(2048).read_to_end(&mut mark)?;
        let bytes = mark
            .strip_prefix(self.identity.as_bytes())
            .ok_or_else(invalid)?;
        let initial = bytes.len() == FENCE_BYTES + 6 && bytes.ends_with(b"/first");
        if os::project_location(&lock)? != self.lock_id
            || (!initial && bytes.len() != FENCE_BYTES)
            || location(&self.root, self.reader)? != self.identity
        {
            return Err(invalid());
        }
        let epoch = u64::from_be_bytes(bytes[..8].try_into().map_err(|_| invalid())?);
        let conflict = bytes[8] == 1;
        if fence_bytes(&self.identity, epoch, conflict) != bytes[..FENCE_BYTES] {
            return Err(invalid());
        }
        Ok((initial, epoch, conflict))
    }
    pub fn fence(&self) -> Result<Option<(u64, bool)>, PlatformError> {
        let (_, epoch, disputed) = self.lock_state()?;
        Ok((epoch != 0).then_some((epoch, disputed)))
    }
    pub fn restrict(&self, epoch: u64, disputed: bool) -> Result<(), PlatformError> {
        if epoch == 0 {
            return Err(invalid());
        }
        let (_, old, conflict) = self.lock_state()?;
        if old > epoch || (old == epoch && (conflict || !disputed)) {
            return Ok(());
        }
        let mut handle = &self.handle;
        handle.seek(SeekFrom::Start(self.identity.len() as u64))?;
        handle.write_all(&fence_bytes(&self.identity, epoch, disputed))?;
        handle.sync_all()?;
        if self.fence()? != Some((epoch, disputed)) {
            return Err(invalid());
        }
        Ok(())
    }
    fn current(&self) -> Result<Option<(usize, String)>, PlatformError> {
        let (initial, epoch, _) = self.lock_state()?;
        for name in SLOTS {
            let path = self.root.join(name);
            match fs::symlink_metadata(&path) {
                Ok(m) if m.len() <= MAX_BYTES => os::project_file(&path)?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                _ => return Err(invalid()),
            }
        }
        let path = self.root.join(HEAD);
        if initial && !path.try_exists()? && epoch == 0 {
            return Ok(None);
        }
        os::project_file(&path)?;
        if path.metadata()?.len() != 65 {
            return Err(invalid());
        }
        let head = fs::read_to_string(path)?;
        let slot = match *head.as_bytes().first().ok_or_else(invalid)? {
            b'0' => 0,
            b'1' => 1,
            _ => return Err(invalid()),
        };
        if !mesh_protocol::project_view::digest(&head[1..]) {
            return Err(invalid());
        }
        os::project_file(&self.root.join(SLOTS[slot]))?;
        if initial {
            self.handle
                .set_len((self.identity.len() + FENCE_BYTES) as u64)?;
            self.handle.sync_all()?;
        }
        Ok(Some((slot, head[1..].into())))
    }
    pub fn identity(&self) -> &str {
        &self.identity
    }
    pub fn load(&self) -> Result<Option<Vec<u8>>, PlatformError> {
        let Some((slot, hash)) = self.current()? else {
            return Ok(None);
        };
        let bytes = fs::read(self.root.join(SLOTS[slot]))?;
        if mesh_protocol::sha256_hex(&bytes) != hash {
            return Err(invalid());
        }
        Ok(Some(bytes))
    }
    // Write only the inactive slot and flush it before replacing the pointer.
    // A missing, stale or damaged active slot never falls back to the old copy.
    pub fn save(&self, bytes: &[u8]) -> Result<(), PlatformError> {
        if bytes.is_empty() || bytes.len() as u64 > MAX_BYTES {
            return Err(invalid());
        }
        let next = self.current()?.map_or(0, |(slot, _)| 1 - slot);
        let target = self.root.join(SLOTS[next]);
        write_private_atomic(&target, bytes)?;
        os::project_file(&target)?;
        os::sync_directory(&self.root)?;
        let mark = format!("{next}{}", mesh_protocol::sha256_hex(bytes));
        write_private_atomic(&self.root.join(HEAD), mark.as_bytes())?;
        os::sync_directory(&self.root)?;
        self.current()?.ok_or_else(invalid)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn setup() -> (tempfile::TempDir, PathBuf) {
        let d = tempfile::tempdir().unwrap();
        let root =
            PathBuf::from(crate::resolve_local_dir_for_config(d.path()).unwrap()).join("pair");
        create_profile(&root).unwrap();
        (d, root)
    }
    #[test]
    fn one_owner_interruption_and_no_fallback_to_a_previous_grant() {
        let (_temp, dir) = setup();
        let home = ViewHome::open(&dir, true).unwrap();
        assert!(ViewHome::open(&dir, true).is_err());
        drop(home);
        let home = ViewHome::open(&dir, true).unwrap();
        assert!(home.load().unwrap().is_none());
        home.save(b"granted").unwrap();
        let inactive = home.root.join(SLOTS[1]);
        write_private_atomic(&inactive, b"incomplete").unwrap();
        drop(home);
        let home = ViewHome::open(&dir, false).unwrap();
        assert_eq!(home.load().unwrap().unwrap(), b"granted");
        home.save(b"revoked").unwrap();
        assert_eq!(home.load().unwrap().unwrap(), b"revoked");
        drop(home);
        write_private_atomic(&inactive, b"granted").unwrap();
        let home = ViewHome::open(&dir, false).unwrap();
        assert!(home.load().is_err());
        drop(home);
        fs::remove_file(dir.join(DIR).join(HEAD)).unwrap();
        assert!(ViewHome::open(&dir, true).is_err());
    }
    #[test]
    fn stop_record_is_independent_monotone_and_bound_to_the_original_role() {
        let (_temp, dir) = setup();
        let home = ViewHome::open_reader(&dir, true).unwrap();
        drop(home);
        assert!(ViewHome::open(&dir, true).is_err());
        let home = ViewHome::open_reader(&dir, false).unwrap();
        home.save(b"previous checkpoint").unwrap();
        let alias = dir.join("alias");
        fs::hard_link(home.root.join(SLOTS[0]), &alias).unwrap();
        assert!(home.save(b"replacement").is_err());
        home.restrict(3, true).unwrap();
        home.restrict(3, false).unwrap();
        home.restrict(1, false).unwrap();
        fs::remove_file(alias).unwrap();
        drop(home);
        let home = ViewHome::open_reader(&dir, false).unwrap();
        assert_eq!(home.load().unwrap().unwrap(), b"previous checkpoint");
        assert_eq!(home.fence().unwrap(), Some((3, true)));
        let lock = home.root.join("view.lock");
        let mut mark = initial_lock(home.identity());
        drop(home);
        mark.truncate(mark.len() - 6);
        *mark.last_mut().unwrap() ^= 1;
        write_private_atomic(&lock, &mark).unwrap();
        assert!(ViewHome::open_reader(&dir, false).is_err());
        assert!(ViewHome::open(&dir, true).is_err());
    }
    #[test]
    fn profile_grant_and_slots_reject_aliases_and_moved_storage() {
        let (_d, dir) = setup();
        let cfg = dir.join("config.json");
        write_private_atomic(&cfg, b"{}").unwrap();
        fs::hard_link(&cfg, dir.join(GRANT_FILE)).unwrap();
        assert!(grant_bytes(&dir).is_err());
        let home = ViewHome::open(&dir, true).unwrap();
        home.save(b"known").unwrap();
        let alias = dir.join("slot");
        fs::hard_link(home.root.join(SLOTS[0]), &alias).unwrap();
        assert!(home.load().is_err());
        fs::remove_file(alias).unwrap();
        drop(home);
        let target = dir.join("other");
        create_profile(&target).unwrap();
        fs::rename(dir.join(DIR), target.join(DIR)).unwrap();
        assert!(ViewHome::open(&target, false).is_err());
    }
}
