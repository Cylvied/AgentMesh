//! The V4 worker's private, per-profile delivery database. The coordinator
//! owns the account and profile locks, and seals the pin in its local grant.
use super::{invalid, profile};
use crate::{os, publish_exclusive_hardlink, PlatformError};
use mesh_protocol::sha256_hex;
use std::{
    fs, io,
    path::{Path, PathBuf},
};

const FILE: &str = "project-delivery.sqlite";

#[derive(Clone)]
pub struct DeliveryFile {
    path: PathBuf,
    pin: String,
}

// Do not follow even a dangling symlink when testing for absence. WAL and SHM
// may legitimately disappear on close. Rollback journals are never reopened.
fn check_sidecars(root: &Path, fresh: bool) -> Result<(), PlatformError> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let path = root.join(format!("{FILE}{suffix}"));
        match fs::symlink_metadata(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
            Ok(_) if fresh || suffix == "-journal" => return Err(invalid()),
            Ok(_) => os::project_file(&path)?,
        }
    }
    Ok(())
}

impl DeliveryFile {
    /// Publish privately with exclusive creation. No fallback on an existing
    /// database, a failed first boot or a sidecar left by an earlier database.
    pub fn create(data: &Path) -> Result<Self, PlatformError> {
        let root = profile(data)?;
        let before = os::project_location(&root)?;
        check_sidecars(&root, true)?;
        if !publish_exclusive_hardlink(&root, FILE, &[])? {
            return Err(invalid());
        }
        os::sync_directory(&root)?;
        let file = Self::open(data)?;
        if os::project_location(&root)? != before || file.path.metadata()?.len() != 0 {
            return Err(invalid());
        }
        check_sidecars(&root, true)?;
        Ok(file)
    }

    /// Validate before SQLite opens any file. Use metadata only, since
    /// opening and closing an extra database descriptor can drop SQLite locks.
    pub fn open(data: &Path) -> Result<Self, PlatformError> {
        let root = profile(data)?;
        let path = root.join(FILE);
        let directory = os::project_location(&root)?;
        os::project_file(&path)?;
        let database = os::project_location(&path)?;
        check_sidecars(&root, false)?;
        if os::project_location(&root)? != directory || os::project_location(&path)? != database {
            return Err(invalid());
        }
        let tag = serde_json::to_vec(&("project-delivery-file-v4", directory, database))
            .map_err(|_| invalid())?;
        Ok(Self {
            path,
            pin: sha256_hex(&tag),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn pin(&self) -> &str {
        &self.pin
    }

    pub fn check(&self) -> Result<(), PlatformError> {
        let file = Self::open(self.path.parent().ok_or_else(invalid)?)?;
        if self.pin != file.pin {
            return Err(invalid());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{project_view::create_profile, resolve_local_dir_for_config, write_private_atomic};

    fn setup() -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let root = PathBuf::from(resolve_local_dir_for_config(temp.path()).unwrap()).join("pair");
        create_profile(&root).unwrap();
        (temp, root)
    }

    #[test]
    fn delivery_file_is_exclusive_and_bound_to_profile_and_database() {
        let (_temp, root) = setup();
        assert!(DeliveryFile::open(&root).is_err());
        let db = DeliveryFile::create(&root).unwrap();
        assert!(DeliveryFile::create(&root).is_err());
        assert!(mesh_protocol::project_view::digest(db.pin()));
        fs::write(db.path(), b"data").unwrap();
        assert_eq!(DeliveryFile::open(&root).unwrap().pin(), db.pin());
        db.check().unwrap();

        let alias = root.join("alias");
        fs::hard_link(db.path(), &alias).unwrap();
        assert!(db.check().is_err());
        fs::remove_file(alias).unwrap();

        let other = root.join("other");
        create_profile(&other).unwrap();
        fs::rename(db.path(), other.join(FILE)).unwrap();
        assert_ne!(DeliveryFile::open(&other).unwrap().pin(), db.pin());
        assert!(db.check().is_err());
        write_private_atomic(db.path(), b"data").unwrap();
        assert!(db.check().is_err());
        assert_ne!(DeliveryFile::open(&root).unwrap().pin(), db.pin());
    }

    #[test]
    fn delivery_sidecars_must_be_absent_at_creation_and_private_afterwards() {
        let (_temp, root) = setup();
        for suffix in ["-wal", "-shm", "-journal"] {
            let path = root.join(format!("{FILE}{suffix}"));
            write_private_atomic(&path, b"orphan").unwrap();
            assert!(DeliveryFile::create(&root).is_err());
            assert!(!root.join(FILE).exists());
            fs::remove_file(path).unwrap();
        }
        let db = DeliveryFile::create(&root).unwrap();
        for suffix in ["-wal", "-shm"] {
            let path = root.join(format!("{FILE}{suffix}"));
            let alias = root.join("alias");
            write_private_atomic(&path, b"private").unwrap();
            db.check().unwrap();
            fs::hard_link(&path, &alias).unwrap();
            assert!(db.check().is_err());
            fs::remove_file(alias).unwrap();
            fs::remove_file(&path).unwrap();
            fs::create_dir(&path).unwrap();
            assert!(db.check().is_err());
            fs::remove_dir(path).unwrap();
        }
        db.check().unwrap();
        write_private_atomic(&root.join(format!("{FILE}-journal")), b"unknown").unwrap();
        assert!(db.check().is_err());
    }
}
