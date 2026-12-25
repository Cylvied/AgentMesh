pub mod antigravity;
pub mod codex;
pub mod mailbox_plugin;

fn percent_decode_utf8(input: &str) -> String {
    let raw = input.as_bytes();
    let mut bytes = Vec::with_capacity(raw.len());
    let mut i = 0;
    while i < raw.len() {
        if raw[i] == b'%' && i + 2 < raw.len() {
            if let Ok(hex) = std::str::from_utf8(&raw[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex, 16) {
                    bytes.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        bytes.push(raw[i]);
        i += 1;
    }
    String::from_utf8(bytes).unwrap_or_else(|_| input.to_owned())
}

/// Derives a safe, single-segment workspace folder basename from a local path or `file://` URI
/// without ever exposing parent directories, usernames, or opaque IDs.
pub fn safe_folder_basename_alias(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || (!trimmed.contains('/') && !trimmed.contains('\\')) {
        return None;
    }
    let without_query = trimmed.split(['?', '#']).next().unwrap_or(trimmed);
    let decoded = percent_decode_utf8(without_query);
    let candidate = decoded
        .rsplit(['/', '\\'])
        .map(str::trim)
        .find(|seg| !seg.is_empty() && *seg != "." && *seg != "..")?;
    if candidate.ends_with(':') || candidate.contains("://") {
        return None;
    }
    if candidate.chars().any(char::is_control) {
        return None;
    }
    let lower = candidate.to_ascii_lowercase();
    if matches!(lower.as_str(), "users" | "home" | "root" | "tmp" | "temp") {
        return None;
    }
    let out: String = candidate.chars().take(64).collect();
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

pub use antigravity::{
    parse_language_server_from_wrapper, resolve_language_server_binary, AntigravityAdapter,
    AntigravityAdapterConfig, AntigravityConversationSummary, AntigravityHostFlavor,
    AntigravityLocalExecutor, AntigravitySidecarConfig, SidecarCommand, SidecarCommandResult,
    SidecarRegistration, SidecarRegistry, SIDECAR_TTL_MS,
};
pub use codex::{
    CodexAdapter, CodexAdapterConfig, CodexAppServerClient, CodexQueueItem, CodexQueueSubmitOutcome,
};
pub use mailbox_plugin::{
    is_opencode_heartbeat_supported, is_opencode_version_supported, parse_semver_triple,
    DshCallNote, DshCallerResolution, MailboxPluginAdapter, MailboxPluginAdapterConfig,
    PluginPresenceHeartbeat, PluginPresenceRegistry, PluginSessionInfo,
};
