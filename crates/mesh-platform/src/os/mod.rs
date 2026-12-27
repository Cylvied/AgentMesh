#[cfg(unix)]
#[path = "unix.rs"]
mod imp;

#[cfg(target_os = "windows")]
#[path = "windows.rs"]
mod imp;

pub use imp::*;

#[cfg(unix)]
#[path="project_unix.rs"]
mod project_os;
#[cfg(target_os="windows")]
#[path="project_windows.rs"]
mod project_os;
pub(crate) use project_os::*;
