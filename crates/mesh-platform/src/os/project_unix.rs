use super::imp::{ensure_private_dir, verify_private_file};
use crate::PlatformError;
use std::ffi::{CStr, OsStr};
use std::fs::{self, File};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

pub(crate) fn project_root() -> Option<PathBuf> {
    // The communication daemon permits HOME / --data-dir overrides. Project
    // coordination is instead bound to the OS account on this machine.
    let mut buf = vec![0u8; 16384];
    let mut pw = std::mem::MaybeUninit::<libc::passwd>::uninit();
    let mut out = std::ptr::null_mut();
    let home = unsafe {
        if libc::getpwuid_r(
            libc::geteuid(),
            pw.as_mut_ptr(),
            buf.as_mut_ptr().cast(),
            buf.len(),
            &mut out,
        ) != 0
            || out.is_null()
            || (*out).pw_dir.is_null()
        {
            return None;
        }
        CStr::from_ptr((*out).pw_dir).to_bytes()
    };
    let base = PathBuf::from(OsStr::from_bytes(home));
    base.is_absolute()
        .then(|| base.join(".agent-mesh-projects"))
}

pub(crate) fn project_dir(path: &Path) -> Result<(), PlatformError> {
    ensure_private_dir(path)
}
pub(crate) fn project_file(path: &Path) -> Result<(), PlatformError> {
    verify_private_file(path)?;
    if fs::symlink_metadata(path)?.nlink() != 1 {
        return Err(PlatformError::InsecurePermissions(
            "project file has aliases".into(),
        ));
    }
    Ok(())
}
fn location(m: &fs::Metadata) -> String {
    let created = m.created().ok();
    format!("{}:{}:{created:?}", m.dev(), m.ino())
}
pub(crate) fn project_location(path: &Path) -> Result<String, PlatformError> {
    Ok(location(&fs::symlink_metadata(path)?))
}
pub(crate) fn project_input(path: &Path) -> Result<(File, String), PlatformError> {
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let m = file.metadata()?;
    if !m.is_file()
        || m.nlink() != 1
        || m.uid() != unsafe { libc::geteuid() }
        || m.mode() & 0o077 != 0
    {
        return Err(PlatformError::InsecurePermissions(
            "project input unavailable".into(),
        ));
    }
    Ok((file, location(&m)))
}
pub(crate) fn sync_directory(path: &Path) -> Result<(), PlatformError> {
    File::open(path)?.sync_all()?;
    Ok(())
}

#[cfg(target_os = "macos")]
pub(crate) fn packaged_codex() -> Option<Command> {
    [
        "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex",
        "/Applications/Codex.app/Contents/Resources/codex",
    ]
    .into_iter()
    .map(Path::new)
    .find(|p| p.is_file() && p.canonicalize().as_deref().ok() == Some(*p))
    .map(Command::new)
}
#[cfg(not(target_os = "macos"))]
pub(crate) fn packaged_codex() -> Option<Command> {
    None
}

#[test]
fn checklist_rejects_broad_permissions_and_symlinks() {
    use crate::project_view::{checklist_bytes, create_profile};
    use crate::{resolve_local_dir_for_config, write_private_atomic};
    use std::os::unix::fs::{symlink, PermissionsExt};

    let temp = tempfile::tempdir().unwrap();
    let root = PathBuf::from(resolve_local_dir_for_config(temp.path()).unwrap()).join("pair");
    create_profile(&root).unwrap();
    let file = root.join(mesh_protocol::checklist::FILE);
    let cfg = root.join("config.json");
    write_private_atomic(&cfg, b"{}").unwrap();
    write_private_atomic(&file, br#"{"version":1,"items":[2]}"#).unwrap();
    for (path, mode) in [(&root, 0o700), (&file, 0o600), (&cfg, 0o600)] {
        fs::set_permissions(path, fs::Permissions::from_mode(mode | 0o040)).unwrap();
        assert!(checklist_bytes(&root).is_err());
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        assert!(checklist_bytes(&root).is_ok());
    }
    let other = root.join("other");
    fs::rename(&file, &other).unwrap();
    symlink(&other, &file).unwrap();
    assert!(checklist_bytes(&root).is_err());
    assert!(project_input(&file).is_err());
}
