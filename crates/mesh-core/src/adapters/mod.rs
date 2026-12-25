pub mod antigravity;
pub mod codex;
pub mod mailbox_plugin;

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
