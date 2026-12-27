//! Fixed local input. Call only after selecting a V3 dispatch grant.
//! Its file binding is local to this profile and must never go over the wire.
use super::{invalid, profile};
use crate::{os, PlatformError};
use mesh_protocol::checklist::{FILE, MAX_BYTES};
use std::{fs, io::Read, path::Path, time::UNIX_EPOCH};

pub fn checklist_bytes(data: &Path) -> Result<(Vec<u8>, String), PlatformError> {
    let root = profile(data)?;
    let config = root.join("config.json");
    let path = root.join(FILE);
    let snapshot = || {
        os::project_file(&config)?;
        os::project_file(&path)?;
        let meta = fs::symlink_metadata(&path)?;
        if !(1..=MAX_BYTES as u64).contains(&meta.len()) {
            return Err(invalid());
        }
        Ok((
            os::project_location(&root)?,
            os::project_location(&config)?,
            os::project_location(&path)?,
            meta.modified()?
                .duration_since(UNIX_EPOCH)
                .map_err(|_| invalid())?
                .as_nanos(),
            meta.len(),
        ))
    };

    let before = snapshot()?;
    // Verify the actual open object, including when the name was exchanged
    // between the metadata check and open. Bound reads even if the file grows.
    let (file, id) = os::project_input(&path)?;
    if id != before.2 || file.metadata()?.len() != before.4 {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    (&file).take(MAX_BYTES as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != before.4 || profile(data)? != root || snapshot()? != before {
        return Err(invalid());
    }
    let tag = serde_json::to_vec(&(
        "project-checklist-file-v1",
        before,
        mesh_protocol::sha256_hex(&bytes),
    ))
    .map_err(|_| invalid())?;
    Ok((bytes, mesh_protocol::sha256_hex(&tag)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{project_view::create_profile, resolve_local_dir_for_config, write_private_atomic};
    use mesh_protocol::checklist::Checklist;
    use std::path::PathBuf;

    const EXAMPLE: &[u8] = br#"{"version":1,"items":[2,0,2,3]}"#;
    fn setup() -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let root = PathBuf::from(resolve_local_dir_for_config(temp.path()).unwrap()).join("pair");
        create_profile(&root).unwrap();
        write_private_atomic(&root.join("config.json"), b"{}").unwrap();
        (temp, root)
    }

    #[test]
    fn private_binding_distinguishes_replacement_without_rewriting_input() {
        let (_temp, root) = setup();
        let path = root.join(FILE);
        assert!(checklist_bytes(&root).is_err());
        assert!(!path.exists());
        write_private_atomic(&path, EXAMPLE).unwrap();
        let first = checklist_bytes(&root).unwrap();
        assert_eq!(first.0, EXAMPLE);
        assert_eq!(first, checklist_bytes(&root).unwrap());
        let digest = Checklist::parse(&first.0).unwrap().digest();
        assert_ne!(first.1, digest);
        write_private_atomic(&path, EXAMPLE).unwrap();
        let second = checklist_bytes(&root).unwrap();
        assert_ne!(first.1, second.1);
        assert_eq!(Checklist::parse(&second.0).unwrap().digest(), digest);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 2);
    }

    #[test]
    fn checklist_reads_only_the_fixed_regular_file_within_the_limit() {
        let (_temp, root) = setup();
        let path = root.join(FILE);
        let target = root.join("other");
        write_private_atomic(&target, EXAMPLE).unwrap();
        assert!(checklist_bytes(&root).is_err());
        fs::hard_link(&target, &path).unwrap();
        assert!(checklist_bytes(&root).is_err());
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(checklist_bytes(&root).is_err());
        fs::remove_dir(&path).unwrap();
        for size in [0, MAX_BYTES, MAX_BYTES + 1] {
            let mut bytes = EXAMPLE.to_vec();
            bytes.resize(size, b' ');
            write_private_atomic(&path, &bytes).unwrap();
            let read = checklist_bytes(&root);
            if size == MAX_BYTES {
                let (raw, _) = read.unwrap();
                assert_eq!(raw, bytes);
                assert!(Checklist::parse(&raw).is_some());
            } else {
                assert!(read.is_err());
            }
        }
    }

    #[test]
    fn checklist_needs_a_private_config_and_leaves_other_grants_unchanged() {
        let (_temp, root) = setup();
        let cfg = root.join("config.json");
        let handoff = root.join(mesh_protocol::handoff::FILE);
        write_private_atomic(&handoff, b"paired").unwrap();
        let grant = crate::project_view::handoff_bytes(&root).unwrap();
        write_private_atomic(&root.join(FILE), EXAMPLE).unwrap();
        assert_eq!(grant, crate::project_view::handoff_bytes(&root).unwrap());
        assert!(checklist_bytes(&root).is_ok());
        fs::hard_link(&cfg, root.join("alias")).unwrap();
        assert!(checklist_bytes(&root).is_err());
        fs::remove_file(&cfg).unwrap();
        assert!(checklist_bytes(&root).is_err());
        assert!(!cfg.exists());
    }
}
