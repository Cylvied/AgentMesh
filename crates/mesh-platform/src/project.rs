//! The project register is per OS account, not per daemon data directory.
use crate::{
    os, publish_exclusive_hardlink, verify_allowed_folder, write_private_atomic, PlatformError,
};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Command;

const DATABASE: &str = "projects.sqlite";
const CHECKPOINT: &str = "checkpoint.json";
const LOCK: &str = "coordinator.lock";

fn invalid() -> PlatformError {
    PlatformError::InsecurePermissions("project registration cannot be verified".into())
}

pub fn directory_identity(raw: &str) -> Result<String, PlatformError> {
    let path = verify_allowed_folder(raw)?;
    os::project_location(&path)
}

pub fn codex_command() -> Option<Command> {
    os::packaged_codex()
}

pub struct ProjectHome {
    lock: File,
    root: PathBuf,
    identity: String,
    database_identity: String,
    lock_identity: String,
}

fn initial_phase(mut file: &File, identity: &str) -> Result<bool, PlatformError> {
    file.seek(SeekFrom::Start(0))?;
    let mut mark = Vec::new();
    file.take(1024).read_to_end(&mut mark)?;
    if mark == identity.as_bytes() {
        return Ok(false);
    }
    if mark == format!("{identity}/initial-1").as_bytes() {
        return Ok(true);
    }
    Err(invalid())
}

impl ProjectHome {
    pub fn acquire() -> Result<Self, PlatformError> {
        Self::open(os::project_root().ok_or_else(invalid)?)
    }
    fn open(root: PathBuf) -> Result<Self, PlatformError> {
        os::project_dir(&root)?;
        let root = verify_allowed_folder(root.to_str().ok_or_else(invalid)?)?;
        let identity = os::project_location(&root)?;
        let lock = root.join(LOCK);
        // Publish the initial phase with the lock. After the first sealed checkpoint,
        // truncate the suffix exactly once on the locked file, never replace its inode.
        if !lock.try_exists()? {
            for name in [
                CHECKPOINT,
                DATABASE,
                "projects.sqlite-wal",
                "projects.sqlite-shm",
                "projects.sqlite-journal",
            ] {
                if root.join(name).try_exists()? {
                    return Err(invalid());
                }
            }
            let mark = format!("{identity}/initial-1");
            publish_exclusive_hardlink(&root, LOCK, mark.as_bytes())?;
            os::sync_directory(&root)?;
        }
        os::project_file(&lock)?;
        let handle = OpenOptions::new().read(true).write(true).open(&lock)?;
        handle
            .try_lock()
            .map_err(|_| PlatformError::AlreadyRunning)?;
        if initial_phase(&handle, &identity)? && !root.join(DATABASE).try_exists()? {
            if root.join(CHECKPOINT).try_exists()?
                || !publish_exclusive_hardlink(&root, DATABASE, &[])?
            {
                return Err(invalid());
            }
            os::sync_directory(&root)?;
        }
        let database_identity = os::project_location(&root.join(DATABASE))?;
        let lock_identity = os::project_location(&lock)?;
        let storage = Self {
            lock: handle,
            root,
            identity,
            database_identity,
            lock_identity,
        };
        storage.check()?;
        Ok(storage)
    }
    pub fn database(&self) -> PathBuf {
        self.root.join(DATABASE)
    }
    pub fn check(&self) -> Result<(), PlatformError> {
        os::project_dir(&self.root)?;
        os::project_file(&self.root.join(LOCK))?;
        initial_phase(&self.lock, &self.identity)?;
        if os::project_location(&self.root)? != self.identity {
            return Err(invalid());
        }
        os::project_file(&self.database())?;
        if os::project_location(&self.database())? != self.database_identity
            || os::project_location(&self.root.join(LOCK))? != self.lock_identity
        {
            return Err(invalid());
        }
        for suffix in ["-wal", "-shm", "-journal"] {
            let path = self.root.join(format!("{DATABASE}{suffix}"));
            match fs::symlink_metadata(&path) {
                Ok(_) => os::project_file(&path)?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
    pub fn checkpoint(&self) -> Result<Option<Vec<u8>>, PlatformError> {
        self.check()?;
        let file = self.root.join(CHECKPOINT);
        if initial_phase(&self.lock, &self.identity)? && !file.try_exists()? {
            return Ok(None);
        }
        os::project_file(&file)?;
        if file.metadata()?.len() > 4096 {
            return Err(invalid());
        }
        fs::read(file).map(Some).map_err(Into::into)
    }
    pub fn publish(&self, bytes: &[u8]) -> Result<(), PlatformError> {
        self.check()?;
        let file = self.root.join(CHECKPOINT);
        write_private_atomic(&file, bytes)?;
        os::project_file(&file)?;
        os::sync_directory(&self.root)?;
        if initial_phase(&self.lock, &self.identity)? {
            self.lock.set_len(self.identity.len() as u64)?;
            self.lock.sync_all()?;
        }
        Ok(())
    }
    pub fn scratch(&self) -> Result<SessionHome, PlatformError> {
        // Only the writer reads the locked registration file. The preparation thread
        // verifies the directory independently and never seeks the writer's file.
        os::project_dir(&self.root)?;
        if os::project_location(&self.root)? != self.identity {
            return Err(invalid());
        }
        let path = self.root.join(format!("codex-{}", uuid::Uuid::new_v4()));
        if path.try_exists()? {
            return Err(invalid());
        }
        os::project_dir(&path)?;
        let identity = os::project_location(&path)?;
        Ok(SessionHome { path, identity })
    }
}

/// Empty, private CODEX_HOME with no login, saved conversations, projects or MCP config.
pub struct SessionHome {
    path: PathBuf,
    identity: String,
}
impl SessionHome {
    pub fn path(&self) -> &Path {
        &self.path
    }
}
impl Drop for SessionHome {
    fn drop(&mut self) {
        if os::project_location(&self.path).as_ref().ok() == Some(&self.identity) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn account_lock_and_register_do_not_follow_daemon_overrides() {
        let d = tempfile::tempdir().unwrap();
        let root =
            PathBuf::from(crate::resolve_local_dir_for_config(d.path()).unwrap()).join("coord");
        let a = ProjectHome::open(root.clone()).unwrap();
        assert!(matches!(
            ProjectHome::open(root.clone()),
            Err(PlatformError::AlreadyRunning)
        ));
        assert!(a.checkpoint().unwrap().is_none());
        a.publish(b"one").unwrap();
        a.publish(b"two").unwrap();
        let scratch = a.scratch().unwrap();
        let p = scratch.path().to_owned();
        assert!(p.is_dir());
        drop(scratch);
        assert!(!p.exists());
        drop(a);
        let b = ProjectHome::open(root.clone()).unwrap();
        assert_eq!(b.checkpoint().unwrap().unwrap(), b"two");
        drop(b);
        fs::remove_file(root.join(CHECKPOINT)).unwrap();
        assert!(ProjectHome::open(root).unwrap().checkpoint().is_err());
    }
    #[test]
    fn replacing_a_file_during_a_run_is_not_a_new_registration() {
        for name in [LOCK, DATABASE] {
            let d = tempfile::tempdir().unwrap();
            let root =
                PathBuf::from(crate::resolve_local_dir_for_config(d.path()).unwrap()).join("coord");
            let a = ProjectHome::open(root.clone()).unwrap();
            let path = root.join(name);
            if fs::rename(&path, root.join("saved")).is_ok() {
                write_private_atomic(&path, b"replacement").unwrap();
                assert!(a.check().is_err());
            } else {
                // Some systems deny renaming an open locked file.
                assert!(a.check().is_ok());
            }
        }
    }
    #[test]
    fn private_file_with_a_second_link_or_moved_store_is_rejected() {
        let d = tempfile::tempdir().unwrap();
        let root =
            PathBuf::from(crate::resolve_local_dir_for_config(d.path()).unwrap()).join("coord");
        let a = ProjectHome::open(root.clone()).unwrap();
        fs::hard_link(a.database(), root.join("copy")).unwrap();
        assert!(a.check().is_err());
        drop(a);
        fs::remove_file(root.join("copy")).unwrap();
        fs::write(root.join(LOCK), b"wrong directory").unwrap();
        assert!(ProjectHome::open(root).is_err());
    }
}

#[cfg(test)]
#[test]
fn review_first_open_interrupted_before_checkpoint() {
    let d = tempfile::tempdir().unwrap();
    let root = PathBuf::from(crate::resolve_local_dir_for_config(d.path()).unwrap()).join("coord");
    let first = ProjectHome::open(root.clone()).unwrap();
    assert!(first.checkpoint().unwrap().is_none());
    assert_eq!(first.database().metadata().unwrap().len(), 0);
    drop(first);
    for _ in 1..=2 {
        let next = ProjectHome::open(root.clone()).unwrap();
        assert!(next.checkpoint().unwrap().is_none());
    }
    let ready = ProjectHome::open(root.clone()).unwrap();
    ready.publish(b"first").unwrap();
    assert_eq!(ready.checkpoint().unwrap(), Some(b"first".to_vec()));
    drop(ready);
    fs::remove_file(root.join(CHECKPOINT)).unwrap();
    assert!(ProjectHome::open(root.clone())
        .unwrap()
        .checkpoint()
        .is_err());
    fs::remove_file(root.join(LOCK)).unwrap();
    assert!(ProjectHome::open(root).is_err());
}
