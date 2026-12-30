//! Configuration: a TOML file with no secrets in it.
//!
//! Secrets (IRC session tokens, River identity keys) live beside it in the
//! runtime `data_dir`, each in its own file with its own permissions, so the
//! config file itself is safe to commit, copy between hosts, or paste into an
//! issue.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub river: RiverConfig,
    /// One entry per River identity the gateway can speak as.
    #[serde(default, rename = "persona")]
    pub personas: Vec<PersonaConfig>,
    /// Where this config was read from. Not part of the document — it is how a
    /// *running* gateway writes a room-list change back to the file the
    /// operator pointed it at, and it is skipped on the way in and out so a
    /// written config never grows a `path = "..."` line of its own.
    #[serde(skip)]
    pub path: Option<PathBuf>,
}

impl Default for Config {
    /// Every field carries a serde default, so the default config *is* the
    /// empty document. Parsing it here keeps one source of truth for the
    /// defaults (the `default_*` functions) instead of a second copy.
    fn default() -> Self {
        toml::from_str("").expect("an empty TOML document must parse into the default config")
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// Address to listen on. Defaults to a loopback port; widen deliberately.
    #[serde(default = "default_bind")]
    pub bind: String,
    /// Numeric/name this server identifies itself with in `001`/`004`.
    #[serde(default = "default_server_name")]
    pub name: String,
    /// The IRC network name advertised in `005 NETWORK=`.
    #[serde(default = "default_network")]
    pub network: String,
    /// Refuse to register a client that has not authenticated with a token.
    #[serde(default = "default_true")]
    pub require_auth: bool,
    /// The channel the built-in `river` help bot lives in.
    #[serde(default = "default_control_channel")]
    pub control_channel: String,
    /// MOTD lines, sent as `372`.
    #[serde(default = "default_motd")]
    pub motd: Vec<String>,
    /// Maximum simultaneous client connections.
    #[serde(default = "default_max_clients")]
    pub max_clients: usize,
    /// Seconds between server-initiated `PING`s to an idle client.
    #[serde(default = "default_ping_interval")]
    pub ping_interval_secs: u64,
    /// Seconds to wait for a `PONG` before disconnecting.
    #[serde(default = "default_ping_timeout")]
    pub ping_timeout_secs: u64,
    /// Byte budget for the PRIVMSG body before a River message is split into
    /// `[i/n]` chunks. Lower it for clients behind a strict proxy.
    #[serde(default = "default_split_bytes")]
    pub line_split_bytes: usize,
    /// How many recent River message ids to remember for de-duplication when
    /// two personas are in the same room (so a message is never printed twice).
    #[serde(default = "default_dedupe")]
    pub recent_message_ids: usize,
    /// Also send the human-readable `NOTICE` line for a reaction change, an
    /// edit or a deletion, next to the IRCv3 form.
    ///
    /// The IRCv3 form is invisible to a client that does not render it: a
    /// `+draft/react` `TAGMSG` shows nothing at all, and a client that did not
    /// negotiate `message-tags` never even receives the tags. So by default
    /// every client keeps seeing the old one-line notice.
    ///
    /// Set it to false for a pure IRCv3 line: clients that render the tags stop
    /// seeing the duplicated notice. Clients that did not negotiate
    /// `message-tags` (or `draft/message-redaction` for a deletion) still get
    /// the notice, because it is the only form they can understand.
    #[serde(default = "default_true")]
    pub ircv3_fallback_notices: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RiverConfig {
    /// Path to the `riverctl` binary. Resolved on `PATH` when not absolute.
    #[serde(default = "default_riverctl")]
    pub riverctl: PathBuf,
    /// Freenet node client-API websocket URL passed as `--node-url`.
    /// Left unset, riverctl uses its own default (`ws://127.0.0.1:7509`).
    #[serde(default)]
    pub node_url: Option<String>,
    /// Runtime state: token store, per-persona riverctl config dirs, logs.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    /// Delay before restarting a River event stream that exited.
    #[serde(default = "default_restart_delay")]
    pub stream_restart_delay_secs: u64,
    /// After this many consecutive rapid stream failures, say so on the
    /// control channel instead of failing silently forever.
    #[serde(default = "default_rapid_failures")]
    pub stream_rapid_failure_threshold: u32,
    /// Pass `--no-version-check` to riverctl, so it never makes its daily
    /// crates.io request from a server.
    #[serde(default = "default_true")]
    pub no_version_check: bool,
    /// Seconds between room-roster refreshes (`riverctl member list`).
    #[serde(default = "default_roster_refresh")]
    pub roster_refresh_secs: u64,
    /// Use riverctl's Freenet *subscription* instead of polling. Lower
    /// latency, but after a room re-key a subscription keeps failing until
    /// riverctl is upgraded, where polling keeps working. Off by default.
    #[serde(default)]
    pub subscribe: bool,
    /// Polling interval, in milliseconds, when `subscribe` is false.
    #[serde(default = "default_poll_interval")]
    pub poll_interval_ms: u64,
    /// Hard upper bound, in seconds, on the age of one `riverctl message
    /// stream`. When a Freenet node restarts, the stream's connection to it
    /// goes dead without the process noticing: it keeps spinning, printing
    /// nothing and delivering nothing, so a supervisor that only reacts to
    /// exits never learns. Reaching this age makes riverctl exit cleanly and
    /// the supervisor start a fresh stream. 0 disables the bound (and then
    /// `node_probe_interval_secs` is the only recovery path).
    #[serde(default = "default_stream_max_age")]
    pub stream_max_age_secs: u64,
    /// Seconds the shape canary spends watching one real
    /// `riverctl message stream` (its one-shot checks run regardless).
    ///
    /// riverctl's JSON is not a versioned contract, and this gateway's parsers
    /// are deliberately tolerant, so a *renamed* field reads as absent rather
    /// than as an error. The canary asks whether the keys the bridge reads are
    /// still in the payload, over the real commands and the real flags, so an
    /// upstream change is loud instead of silent. 0 turns it off entirely.
    #[serde(default = "default_canary_secs")]
    pub canary_secs: u64,

    /// Run the shape canary once at startup, logging what it finds. Findings
    /// never stop the gateway: it keeps relaying whatever still works.
    #[serde(default = "default_true")]
    pub canary_on_startup: bool,

    /// Drop River's own "joined the room" message.
    ///
    /// River posts one into the room whenever a member joins, so every join
    /// arrives twice on IRC: as the `JOIN` the gateway synthesises from the
    /// room's membership, and as this message. The membership event is the
    /// accurate one, so the message is noise. Only that exact text is dropped:
    /// a member who types it themselves is a member who typed it.
    #[serde(default = "default_true")]
    pub suppress_join_messages: bool,

    /// How many recent messages a restarted stream replays, so the seconds
    /// between the old stream and the new one are not a hole. The bridge
    /// drops the ones it has already shown (see `recent_message_ids`), so
    /// this costs nothing but a little network traffic.
    #[serde(default = "default_stream_initial_messages")]
    pub stream_initial_messages: u64,
    /// Seconds between checks that the Freenet node is answering on its
    /// client API (`riverctl debug websocket`). A node that went away and
    /// came back has orphaned every stream, so a recovery restarts them all
    /// at once. 0 disables the probe.
    #[serde(default = "default_node_probe_interval")]
    pub node_probe_interval_secs: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PersonaConfig {
    /// Stable internal name, used by the token store and CLI.
    pub name: String,
    /// The IRC nickname this persona appears as, before collision mangling.
    pub nick: String,
    #[serde(default)]
    pub mode: PersonaMode,
    /// Rooms this persona is a member of. The persona's River identity (its
    /// signing key) is whatever lives in its own riverctl config dir.
    #[serde(default, rename = "room")]
    pub rooms: Vec<RoomConfig>,
    /// Join this persona's channels automatically when it authenticates.
    #[serde(default = "default_true")]
    pub auto_join: bool,
    /// Allow only one connected client per persona; a new session replaces the
    /// old one instead of running alongside it.
    #[serde(default)]
    pub single_session: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PersonaMode {
    /// The persona holds a real River identity (an imported `IdentityExport`
    /// token), so its messages are signed by the user's own key and it appears
    /// in River as the user. This is the mode you want for yourself.
    #[default]
    Puppet,
    /// The persona holds a gateway-minted identity and prefixes everything it
    /// says with the IRC nick, so other River clients can tell speakers apart.
    Relay,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RoomConfig {
    /// Room owner's verifying key (base58), or a short handle to resolve.
    pub room: String,
    /// Channel name override. Otherwise derived from the room's own name.
    #[serde(default)]
    pub channel: Option<String>,
    /// Allow IRC messages to be sent into this room. Set false for a
    /// read-only view.
    #[serde(default = "default_true")]
    pub send: bool,
}

fn default_bind() -> String {
    "127.0.0.1:6667".to_string()
}
fn default_server_name() -> String {
    "river-gateway".to_string()
}
fn default_network() -> String {
    "River".to_string()
}
fn default_true() -> bool {
    true
}
fn default_control_channel() -> String {
    "#river".to_string()
}
fn default_motd() -> Vec<String> {
    vec![
        "River IRC gateway.".to_string(),
        "Type /msg river HELP for the room list, or /join a room channel.".to_string(),
    ]
}
fn default_max_clients() -> usize {
    64
}
fn default_ping_interval() -> u64 {
    90
}
fn default_ping_timeout() -> u64 {
    90
}
fn default_split_bytes() -> usize {
    380
}
fn default_dedupe() -> usize {
    4096
}
fn default_riverctl() -> PathBuf {
    PathBuf::from("riverctl")
}
fn default_data_dir() -> PathBuf {
    default_config_dir().join("data")
}
fn default_restart_delay() -> u64 {
    5
}
fn default_rapid_failures() -> u32 {
    5
}
fn default_roster_refresh() -> u64 {
    300
}
fn default_poll_interval() -> u64 {
    1000
}
fn default_stream_max_age() -> u64 {
    300
}
fn default_canary_secs() -> u64 {
    5
}

fn default_stream_initial_messages() -> u64 {
    5
}
fn default_node_probe_interval() -> u64 {
    20
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            name: default_server_name(),
            network: default_network(),
            require_auth: default_true(),
            control_channel: default_control_channel(),
            motd: default_motd(),
            max_clients: default_max_clients(),
            ping_interval_secs: default_ping_interval(),
            ping_timeout_secs: default_ping_timeout(),
            line_split_bytes: default_split_bytes(),
            recent_message_ids: default_dedupe(),
            ircv3_fallback_notices: default_true(),
        }
    }
}

impl Default for RiverConfig {
    fn default() -> Self {
        Self {
            riverctl: default_riverctl(),
            node_url: None,
            data_dir: default_data_dir(),
            stream_restart_delay_secs: default_restart_delay(),
            stream_rapid_failure_threshold: default_rapid_failures(),
            no_version_check: default_true(),
            roster_refresh_secs: default_roster_refresh(),
            subscribe: false,
            poll_interval_ms: default_poll_interval(),
            stream_max_age_secs: default_stream_max_age(),
            canary_secs: default_canary_secs(),
            canary_on_startup: default_true(),
            suppress_join_messages: default_true(),
            stream_initial_messages: default_stream_initial_messages(),
            node_probe_interval_secs: default_node_probe_interval(),
        }
    }
}

impl RiverConfig {
    /// The node's client-API TCP port: taken from `node_url` when it names
    /// one, else riverctl's own default. Only used to recognise a stream's
    /// live connection to the node.
    pub fn node_port(&self) -> u16 {
        self.node_url
            .as_deref()
            .and_then(|url| url.rsplit(':').next())
            .and_then(|tail| tail.split(['/', '?']).next())
            .and_then(|port| port.parse().ok())
            .unwrap_or(7509)
    }
}

/// Where a config file is looked for when `--config` is not given.
pub fn default_config_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("RIVER_IRC_CONFIG_DIR") {
        return PathBuf::from(dir);
    }
    if let Ok(dir) = std::env::var("XDG_CONFIG_HOME") {
        if !dir.is_empty() {
            return PathBuf::from(dir).join("river-irc-gateway");
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        return PathBuf::from(home).join(".config/river-irc-gateway");
    }
    PathBuf::from("/etc/river-irc-gateway")
}

pub fn default_config_path() -> PathBuf {
    default_config_dir().join("config.toml")
}

/// Expand a leading `~` to `$HOME`. A config file that spells a path the way
/// a shell would is what people expect to work.
pub fn expand_tilde(path: &Path) -> PathBuf {
    let text = path.to_string_lossy();
    if text == "~" {
        if let Ok(home) = std::env::var("HOME") {
            return PathBuf::from(home);
        }
    }
    if let Some(rest) = text.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    path.to_path_buf()
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config file {}", path.display()))?;
        let mut cfg: Config = toml::from_str(&text)
            .with_context(|| format!("parsing config file {}", path.display()))?;
        cfg.path = Some(path.to_path_buf());
        cfg.river.data_dir = expand_tilde(&cfg.river.data_dir);
        cfg.river.riverctl = expand_tilde(&cfg.river.riverctl);
        cfg.validate()?;
        Ok(cfg)
    }

    /// Write a starter config file with a working, conservative default.
    pub fn write_example(path: &Path) -> Result<()> {
        let example = include_str!("../config.example.toml");
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        std::fs::write(path, example)?;
        Ok(())
    }

    /// Structural checks that should fail loudly at startup rather than
    /// confusingly at 3am.
    pub fn validate(&self) -> Result<()> {
        let errs = self.problems();
        if !errs.is_empty() {
            bail!("config is invalid:\n  - {}", errs.join("\n  - "));
        }
        Ok(())
    }

    /// Non-fatal-ish problems, returned as a list for `doctor`.
    pub fn problems(&self) -> Vec<String> {
        let mut errs = Vec::new();
        if self.server.max_clients == 0 {
            errs.push("server.max_clients must be at least 1".to_string());
        }
        if self.server.line_split_bytes < 32 {
            errs.push("server.line_split_bytes must be at least 32".to_string());
        }
        if !self.server.control_channel.starts_with('#') {
            errs.push("server.control_channel must start with '#'".to_string());
        }
        if self.river.data_dir.as_os_str().is_empty() {
            errs.push("river.data_dir must not be empty".to_string());
        }
        if self.river.stream_restart_delay_secs == 0 {
            errs.push(
                "river.stream_restart_delay_secs should not be 0: riverctl exits 75 when River \
                 re-keys a room, and an immediate respawn spins"
                    .to_string(),
            );
        }

        let mut names = HashSet::new();
        let mut nicks = HashSet::new();
        let mut channels = HashSet::new();
        channels.insert(lower(&self.server.control_channel));
        for p in &self.personas {
            if p.name.trim().is_empty() {
                errs.push("a persona has an empty name".to_string());
                continue;
            }
            if !names.insert(p.name.clone()) {
                errs.push(format!("duplicate persona name `{}`", p.name));
            }
            if !nicks.insert(lower(&p.nick)) {
                errs.push(format!(
                    "duplicate persona nick `{}` (IRC nicks are case-insensitive)",
                    p.nick
                ));
            }
            if !valid_irc_nick(&p.nick) {
                errs.push(format!(
                    "persona `{}` has nick `{}`, which is not a valid IRC nickname",
                    p.name, p.nick
                ));
            }
            let mut seen_rooms = HashSet::new();
            for r in &p.rooms {
                if r.room.trim().is_empty() {
                    errs.push(format!("persona `{}` has a room with an empty key", p.name));
                    continue;
                }
                if !seen_rooms.insert(r.room.clone()) {
                    errs.push(format!(
                        "persona `{}` lists room `{}` twice",
                        p.name, r.room
                    ));
                }
                if let Some(chan) = &r.channel {
                    if !chan.starts_with('#') {
                        errs.push(format!(
                            "persona `{}` room `{}` has channel `{}` (must start with '#')",
                            p.name, r.room, chan
                        ));
                    }
                    if !channels.insert(lower(chan)) {
                        errs.push(format!(
                            "two rooms want the same channel `{}`; set a distinct `channel`",
                            chan
                        ));
                    }
                }
            }
        }
        errs
    }

    pub fn persona(&self, name: &str) -> Option<&PersonaConfig> {
        self.personas.iter().find(|p| p.name == name)
    }

    pub fn enabled_personas(&self) -> impl Iterator<Item = &PersonaConfig> {
        self.personas.iter().filter(|p| p.enabled)
    }

    /// The channel a room is presented as, before name resolution has run.
    /// `hint` is the room's own display name when it is known.
    pub fn channel_for(&self, room: &RoomConfig, hint: Option<&str>) -> String {
        if let Some(chan) = &room.channel {
            return chan.clone();
        }
        derive_channel(&room.room, hint)
    }

    /// Every channel name this gateway will ever offer, for `LIST`.
    pub fn channel_hints(&self) -> Vec<String> {
        let mut out = Vec::new();
        for p in self.enabled_personas() {
            for r in &p.rooms {
                let c = self.channel_for(r, None);
                if !out.contains(&c) {
                    out.push(c);
                }
            }
        }
        out
    }

    /// The riverctl config dir for a persona: its River identity lives here,
    /// one identity per persona, so no two personas can clobber each other's
    /// signing key.
    pub fn persona_dir(&self, persona: &str) -> PathBuf {
        self.river.data_dir.join("personas").join(persona)
    }

    pub fn token_store_path(&self) -> PathBuf {
        self.river.data_dir.join("tokens.json")
    }

    /// The directory holding one riverctl config dir per persona.
    pub fn personas_dir(&self) -> PathBuf {
        self.river.data_dir.join("personas")
    }

    /// Create the runtime directories and make sure they are owner-only.
    ///
    /// River signing keys and IRC session tokens live under here, so a data dir
    /// left at the default umask (0775) would let another local user read the
    /// file names, and would make `doctor` complain forever. Called by every
    /// command that touches the data dir, so an older, wider directory heals on
    /// the next run.
    pub fn ensure_secure_dirs(&self) -> Result<()> {
        for dir in [self.river.data_dir.clone(), self.personas_dir()] {
            crate::auth::secure_dir(&dir)?;
        }
        for p in &self.personas {
            crate::auth::secure_dir(&self.persona_dir(&p.name))?;
        }
        Ok(())
    }
}

fn lower(s: &str) -> String {
    crate::irc::protocol::irc_lower(s)
}

/// `#river-<slug>-<hash4>`, derived from the room key and its display name.
///
/// The 4-hex-character suffix is a hash of the room's verifying key, so the
/// same room always maps to the same channel across restarts and hosts, and
/// two different rooms never collide.
pub fn derive_channel(room: &str, name_hint: Option<&str>) -> String {
    let slug = match name_hint {
        Some(n) if !n.trim().is_empty() => slugify(n),
        _ => "room".to_string(),
    };
    format!("#river-{}-{}", slug, short_hash(room))
}

/// Lowercase, ASCII-alnum-and-dash slug of a room name. IRC channel names may
/// not contain spaces, commas or control characters, and a screen reader
/// reads `-` better than `_`, so everything else becomes `-`.
pub fn slugify(name: &str) -> String {
    let mut out = String::new();
    let mut last_dash = false;
    for c in name.chars() {
        let c = c.to_ascii_lowercase();
        if c.is_ascii_alphanumeric() {
            out.push(c);
            last_dash = false;
            if out.len() >= 24 {
                break;
            }
        } else if !last_dash && !out.is_empty() {
            out.push('-');
            last_dash = true;
        }
    }
    let trimmed = out.trim_matches('-').to_string();
    if trimmed.is_empty() {
        "room".to_string()
    } else {
        trimmed
    }
}

/// First 4 hex characters of the SHA-256 of the room key. Stable, and short
/// enough that a channel name stays readable.
pub fn short_hash(room: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(room.as_bytes());
    let digest = hasher.finalize();
    format!("{:02x}{:02x}", digest[0], digest[1])
}

/// Is this a syntactically valid IRC nickname (RFC 2812)?
pub fn valid_irc_nick(nick: &str) -> bool {
    let mut chars = nick.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    let first_ok = first.is_ascii_alphabetic() || "[]\\`_^{|}".contains(first);
    first_ok
        && nick.len() <= 30
        && chars.all(|c| c.is_ascii_alphanumeric() || "-[]\\`_^{|}".contains(c))
}

/// Turn an arbitrary (untrusted, non-IRC-safe) River nickname into a valid IRC
/// nickname. Non-conforming characters are dropped rather than replaced, so a
/// screen reader does not have to listen through a row of underscores.
pub fn sanitize_nick(name: &str, fallback_seed: &str) -> String {
    let mut out = String::new();
    for c in name.chars() {
        if out.len() >= 24 {
            break;
        }
        if c.is_ascii_alphanumeric() || "-[]\\`_^{|}".contains(c) {
            out.push(c);
        } else if c == ' ' || c == '_' || c == '.' {
            out.push('-');
        }
    }
    while out.starts_with('-') {
        out.remove(0);
    }
    while out.ends_with('-') {
        out.pop();
    }
    if out.is_empty() {
        // The name was made entirely of characters IRC cannot carry (emoji,
        // CJK, punctuation). Without this, every such user would collapse to
        // the same nickname; hash the seed instead so they stay distinct.
        return format!("user-{}", &short_hash(fallback_seed));
    }
    let first_ok = out
        .chars()
        .next()
        .map(|c| c.is_ascii_alphabetic() || "[]\\`_^{|}".contains(c))
        .unwrap_or(false);
    if !first_ok {
        // Prefix rather than discard: keeps the name recognisable.
        out = format!("u{}", out);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_cfg(toml_text: &str) -> Config {
        toml::from_str(toml_text).expect("parse")
    }

    #[test]
    fn parses_a_minimal_config_with_defaults() {
        let cfg = parse_cfg("");
        assert_eq!(cfg.server.bind, "127.0.0.1:6667");
        assert_eq!(cfg.server.control_channel, "#river");
        assert!(cfg.server.require_auth);
        assert_eq!(cfg.river.riverctl, PathBuf::from("riverctl"));
        assert_eq!(cfg.river.stream_restart_delay_secs, 5);
        // The two liveness bounds: a stream is recycled before it can go deaf
        // forever, and the node is probed often enough to catch a restart.
        assert_eq!(cfg.river.stream_max_age_secs, 300);
        assert_eq!(cfg.river.stream_initial_messages, 5);
        assert_eq!(cfg.river.node_probe_interval_secs, 20);
        assert!(cfg.personas.is_empty());
    }

    #[test]
    fn rejects_unknown_fields_loudly() {
        let err = toml::from_str::<Config>("[server]\nbnid = \"1.2.3.4:6667\"\n").unwrap_err();
        assert!(err.to_string().contains("bnid") || err.to_string().contains("unknown"));
    }

    #[test]
    fn validates_duplicate_persona_names() {
        let cfg = parse_cfg(
            r#"
[[persona]]
name = "sam"
nick = "sam"

[[persona]]
name = "sam"
nick = "other"
"#,
        );
        assert!(cfg
            .problems()
            .iter()
            .any(|e| e.contains("duplicate persona name")));
    }

    #[test]
    fn validates_nick_collisions_case_insensitively() {
        let cfg = parse_cfg(
            r#"
[[persona]]
name = "a"
nick = "Sam"

[[persona]]
name = "b"
nick = "sam"
"#,
        );
        assert!(cfg
            .problems()
            .iter()
            .any(|e| e.contains("duplicate persona nick")));
    }

    #[test]
    fn validates_bad_nicks() {
        let cfg = parse_cfg("[[persona]]\nname = \"a\"\nnick = \"1sam\"\n");
        assert!(cfg
            .problems()
            .iter()
            .any(|e| e.contains("not a valid IRC nickname")));
    }

    #[test]
    fn validates_channel_clashes() {
        let cfg = parse_cfg(
            r##"
[[persona]]
name = "a"
nick = "a"
room = [{ room = "KEY1", channel = "#same" }]

[[persona]]
name = "b"
nick = "b"
room = [{ room = "KEY2", channel = "#same" }]
"##,
        );
        assert!(cfg
            .problems()
            .iter()
            .any(|e| e.contains("two rooms want the same channel")));
    }

    #[test]
    fn validate_returns_err_with_every_problem() {
        let cfg = parse_cfg("[[persona]]\nname = \"\"\nnick = \"\"\n");
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("empty name"));
    }

    #[test]
    fn channel_is_derived_from_room_name_and_key() {
        let chan = derive_channel("ABC123", Some("The Lounge Room!"));
        assert!(chan.starts_with("#river-the-lounge-room-"));
        assert_eq!(chan, derive_channel("ABC123", Some("The Lounge Room!")));
    }

    #[test]
    fn channel_differs_for_different_rooms_with_the_same_name() {
        let a = derive_channel("KEYA", Some("General"));
        let b = derive_channel("KEYB", Some("General"));
        assert_ne!(a, b);
    }

    #[test]
    fn channel_without_a_name_still_gets_a_hash() {
        let chan = derive_channel("KEYA", None);
        assert!(chan.starts_with("#river-room-"));
    }

    #[test]
    fn slugify_handles_punctuation_and_unicode() {
        assert_eq!(slugify("Café — Général!"), "caf-g-n-ral");
        assert_eq!(slugify("###"), "room");
        assert_eq!(slugify("   "), "room");
    }

    #[test]
    fn slugify_is_length_bounded() {
        assert!(slugify(&"a".repeat(200)).len() <= 24);
    }

    #[test]
    fn sanitize_nick_makes_valid_nicks() {
        assert_eq!(sanitize_nick("Sam", "seed"), "Sam");
        assert_eq!(sanitize_nick("Sam Fing", "seed"), "Sam-Fing");
        assert!(sanitize_nick("🍕🍕", "seed").starts_with("user-"));
        assert!(valid_irc_nick(&sanitize_nick("Sam Fing", "seed")));
        assert!(valid_irc_nick(&sanitize_nick("1234", "seed")));
        assert!(valid_irc_nick(&sanitize_nick("", "seed")));
    }

    #[test]
    fn sanitize_nick_is_length_bounded() {
        let n = sanitize_nick(&"x".repeat(100), "seed");
        assert!(n.len() <= 25, "got {} chars", n.len());
    }

    #[test]
    fn valid_irc_nick_accepts_specials_and_rejects_junk() {
        assert!(valid_irc_nick("[sam]"));
        assert!(valid_irc_nick("sam-1"));
        assert!(!valid_irc_nick("sam bob"));
        assert!(!valid_irc_nick(""));
        assert!(!valid_irc_nick("-sam"));
        assert!(!valid_irc_nick(&"x".repeat(31)));
    }

    #[test]
    fn persona_dir_is_scoped_to_the_data_dir() {
        let cfg = parse_cfg("[river]\ndata_dir = \"/tmp/rig\"\n");
        assert_eq!(
            cfg.persona_dir("sam"),
            PathBuf::from("/tmp/rig/personas/sam")
        );
        assert_eq!(
            cfg.token_store_path(),
            PathBuf::from("/tmp/rig/tokens.json")
        );
    }
}
