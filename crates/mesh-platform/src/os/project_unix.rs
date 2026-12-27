use super::imp::{ensure_private_dir, verify_private_file};
use crate::PlatformError;
use std::ffi::{CStr, OsStr};
use std::fs::{self, File};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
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
pub(crate) fn project_location(path: &Path) -> Result<String, PlatformError> {
    let m = fs::symlink_metadata(path)?;
    let created = m.created().ok();
    Ok(format!("{}:{}:{created:?}", m.dev(), m.ino()))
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
