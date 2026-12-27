use super::imp::{
    current_user_sid_bytes, discover_codex_via_appmodel, to_wide, verify_path_owner,
    verify_private_file, OwnedSecurityDescriptor,
};
use crate::PlatformError;
use std::ffi::OsStr;
use std::os::windows::ffi::OsStringExt;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::AsRawHandle;
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{fs, io, ptr};
use windows_sys::Win32::Security::Authorization::{
    ConvertStringSecurityDescriptorToSecurityDescriptorW, GetNamedSecurityInfoW, SDDL_REVISION_1,
    SE_FILE_OBJECT,
};
use windows_sys::Win32::Security::{
    EqualSid, GetAce, ACCESS_ALLOWED_ACE, DACL_SECURITY_INFORMATION, SECURITY_ATTRIBUTES,
    TOKEN_USER,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateDirectoryW, GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    FILE_SHARE_READ,
};
use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;
use windows_sys::Win32::UI::Shell::{SHGetFolderPathW, CSIDL_LOCAL_APPDATA, SHGFP_TYPE_CURRENT};

pub(crate) fn project_root() -> Option<PathBuf> {
    let mut raw = [0u16; 260];
    if unsafe {
        SHGetFolderPathW(
            ptr::null_mut(),
            CSIDL_LOCAL_APPDATA as i32,
            ptr::null_mut(),
            SHGFP_TYPE_CURRENT as u32,
            raw.as_mut_ptr(),
        )
    } != 0
    {
        return None;
    }
    let len = raw.iter().position(|v| *v == 0)?;
    let base = PathBuf::from(std::ffi::OsString::from_wide(&raw[..len]));
    base.is_absolute().then(|| base.join("AgentMeshProjects"))
}

fn insecure() -> PlatformError {
    PlatformError::InsecurePermissions("cannot establish private project storage".into())
}
fn check_access(path: &Path) -> Result<(), PlatformError> {
    verify_path_owner(path)?;
    let wide = to_wide(path.as_os_str());
    let mut sd = ptr::null_mut();
    let mut acl = ptr::null_mut();
    // The protected parent and every inherited file must grant the user alone access.
    unsafe {
        if GetNamedSecurityInfoW(
            wide.as_ptr(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            &mut acl,
            ptr::null_mut(),
            &mut sd,
        ) != 0
        {
            return Err(insecure());
        }
        let _guard = OwnedSecurityDescriptor(sd);
        let mut ace = ptr::null_mut();
        if acl.is_null() || (*acl).AceCount != 1 || GetAce(acl, 0, &mut ace) == 0 || ace.is_null() {
            return Err(insecure());
        }
        let allow = ace.cast::<ACCESS_ALLOWED_ACE>();
        let (user, _) = current_user_sid_bytes()?;
        // ACCESS_ALLOWED_ACE_TYPE is 0; do not accept object/callback or deny ACEs.
        if (*allow).Header.AceType != 0
            || EqualSid(
                ptr::addr_of_mut!((*allow).SidStart).cast(),
                (*user.as_ptr().cast::<TOKEN_USER>()).User.Sid,
            ) == 0
        {
            return Err(insecure());
        }
    }
    Ok(())
}
pub(crate) fn project_dir(path: &Path) -> Result<(), PlatformError> {
    if !path.try_exists()? {
        let (_, sid) = current_user_sid_bytes()?;
        let descriptor = to_wide(OsStr::new(&format!("D:P(A;OICI;FA;;;{sid})")));
        let mut sd = ptr::null_mut();
        unsafe {
            if ConvertStringSecurityDescriptorToSecurityDescriptorW(
                descriptor.as_ptr(),
                SDDL_REVISION_1,
                &mut sd,
                ptr::null_mut(),
            ) == 0
                || sd.is_null()
            {
                return Err(insecure());
            }
            let guard = OwnedSecurityDescriptor(sd);
            let attrs = SECURITY_ATTRIBUTES {
                nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
                lpSecurityDescriptor: guard.0,
                bInheritHandle: 0,
            };
            if CreateDirectoryW(to_wide(path.as_os_str()).as_ptr(), &attrs) == 0 {
                return Err(PlatformError::Io(io::Error::last_os_error()));
            }
        }
    }
    if !path.is_dir() {
        return Err(insecure());
    }
    check_access(path)
}
fn info(path: &Path) -> Result<BY_HANDLE_FILE_INFORMATION, PlatformError> {
    let f = fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?;
    handle_info(&f)
}
fn handle_info(f: &fs::File) -> Result<BY_HANDLE_FILE_INFORMATION, PlatformError> {
    let mut raw = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(f.as_raw_handle(), &mut raw) } == 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(raw)
}
pub(crate) fn project_file(path: &Path) -> Result<(), PlatformError> {
    verify_private_file(path)?;
    check_access(path)?;
    if info(path)?.nNumberOfLinks != 1 {
        return Err(insecure());
    }
    Ok(())
}
fn location(m: &BY_HANDLE_FILE_INFORMATION) -> String {
    format!(
        "{}:{}:{}:{}:{}",
        m.dwVolumeSerialNumber,
        m.nFileIndexHigh,
        m.nFileIndexLow,
        m.ftCreationTime.dwHighDateTime,
        m.ftCreationTime.dwLowDateTime
    )
}
pub(crate) fn project_location(path: &Path) -> Result<String, PlatformError> {
    Ok(location(&info(path)?))
}
pub(crate) fn project_input(path: &Path) -> Result<(fs::File, String), PlatformError> {
    let file = fs::OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let m = handle_info(&file)?;
    if !file.metadata()?.is_file()
        || m.nNumberOfLinks != 1
        || m.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
    {
        return Err(insecure());
    }
    Ok((file, location(&m)))
}
pub(crate) fn sync_directory(_: &Path) -> Result<(), PlatformError> {
    Ok(())
}
pub(crate) fn packaged_codex() -> Option<Command> {
    let path = discover_codex_via_appmodel()?;
    if !path.is_file() || !path.is_absolute() {
        return None;
    }
    let mut command = Command::new(path);
    command.creation_flags(CREATE_NO_WINDOW);
    Some(command)
}
