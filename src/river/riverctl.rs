//! Running `riverctl` and reading its JSON.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use serde::Deserialize;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::config::RiverConfig;

/// How long any single `riverctl` invocation may take before it is killed.
/// Every one of these talks to the Freenet network, so the bar is generous;
/// a wedged invocation must still not wedge the gateway.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(180);

/// How long a node liveness probe may take. The node is local, so anything
/// slower than this means it is not answering.
const PROBE_TIMEOUT: Duration = Duration::from_secs(20);

/// A typed view of `riverctl room list --format json`.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct StoredRoom {
    pub name: Option<String>,
    /// The room owner's verifying key in base58: the room's identity.
    pub owner_key: Option<String>,
    pub contract_key: Option<String>,
    pub self_member_id: Option<String>,
    pub signing_key_source: Option<String>,
}

/// One row of `riverctl member list --format json`.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct MemberRow {
    pub member_id: Option<String>,
    pub nickname: Option<String>,
    /// The member's full base58 ed25519 key, or null when unknown. This is the
    /// only field a trust decision may be based on.
    pub verifying_key: Option<String>,
    pub provisional: Option<bool>,
    pub invited_by: Option<String>,
    pub invited_by_verifying_key: Option<String>,
}

/// A typed view of `riverctl room create --format json`.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct CreatedRoom {
    pub room_name: Option<String>,
    /// The room's identity: its owner key, which is what the config stores.
    pub owner_key: Option<String>,
    pub contract_key: Option<String>,
}

/// A typed view of `riverctl room short-link --format json`.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct ShortLink {
    pub handle: Option<String>,
    /// The canonical share link, containing the full owner key.
    pub long_link: Option<String>,
    /// The same link with the handle instead of the key. It only resolves once
    /// the resolver entry has been published.
    pub short_link: Option<String>,
    pub entry_exists: bool,
}

/// A row of `riverctl identity whoami --format json`.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct IdentityInfo {
    pub room: Option<String>,
    pub member_id: Option<String>,
    pub verifying_key: Option<String>,
    pub nickname: Option<String>,
    pub is_owner: Option<bool>,
    /// `inline`, `override` or `stored`.
    pub signing_key_source: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CmdOutput {
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

impl CmdOutput {
    pub fn ok(&self) -> bool {
        self.code == Some(0)
    }
}

/// Spawn a command, retrying `ETXTBSY` ("Text file busy") for a short while.
///
/// A file that was just written (a test's fake riverctl) or is being replaced
/// on disk (an operator upgrading riverctl, or a wrapper script) can briefly
/// refuse to be executed. That is transient by nature, so a few short retries
/// turn it from a failure into a hiccup. Everywhere the gateway starts
/// riverctl goes through here.
pub async fn spawn_retrying(cmd: &mut Command) -> std::io::Result<tokio::process::Child> {
    const ATTEMPTS: u32 = 6;
    /// `ETXTBSY` on Linux; never produced elsewhere, so the retry simply
    /// never fires on other platforms.
    const ETXTBSY: i32 = 26;
    for attempt in 1..=ATTEMPTS {
        match cmd.spawn() {
            Ok(child) => return Ok(child),
            Err(e) if e.raw_os_error() == Some(ETXTBSY) && attempt < ATTEMPTS => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!()
}

/// The `riverctl` binary and the options every invocation shares.
#[derive(Debug, Clone)]
pub struct RiverCtl {
    pub program: PathBuf,
    pub node_url: Option<String>,
    pub no_version_check: bool,
}

impl RiverCtl {
    pub fn from_config(cfg: &RiverConfig) -> Self {
        Self {
            program: cfg.riverctl.clone(),
            node_url: cfg.node_url.clone(),
            no_version_check: cfg.no_version_check,
        }
    }

    /// A command with the global options already applied. `--config-dir` is
    /// what keeps each persona's River identity in its own file, so every
    /// invocation is scoped to exactly one persona.
    fn command(&self, config_dir: &Path) -> Command {
        let mut cmd = Command::new(&self.program);
        cmd.arg("--config-dir").arg(config_dir);
        if let Some(url) = &self.node_url {
            cmd.arg("--node-url").arg(url);
        }
        if self.no_version_check {
            cmd.env("RIVERCTL_NO_VERSION_CHECK", "1");
        }
        cmd.stdin(Stdio::null());
        cmd.kill_on_drop(true);
        cmd
    }

    /// Build a long-lived stream command (the caller spawns it).
    pub fn stream_command(&self, spec: &crate::river::StreamSpec, cfg: &RiverConfig) -> Command {
        let mut cmd = self.command(&spec.config_dir);
        cmd.arg("-f")
            .arg("json")
            .arg("message")
            .arg("stream")
            .arg(&spec.room);
        cmd.arg("--events").arg(&spec.events);
        // Replay a few recent messages on every (re)start: the seconds between
        // a dead stream and its replacement are otherwise a hole, and the
        // bridge drops anything it has already shown.
        cmd.arg("--initial-messages")
            .arg(cfg.stream_initial_messages.to_string());
        // Never let one stream run forever. A node restart leaves the stream's
        // connection dead while the process keeps running and reporting
        // nothing, which no exit-based supervisor can see; this bounds that
        // silence. See `stream_max_age_secs`.
        if cfg.stream_max_age_secs > 0 {
            cmd.arg("--timeout")
                .arg(cfg.stream_max_age_secs.to_string());
        }
        if cfg.subscribe {
            cmd.arg("--subscribe");
        } else {
            cmd.arg("--poll-interval")
                .arg(cfg.poll_interval_ms.to_string());
        }
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        cmd
    }

    pub async fn run(&self, config_dir: &Path, args: &[&str]) -> Result<CmdOutput> {
        let mut cmd = self.command(config_dir);
        cmd.args(args);
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        let child = spawn_retrying(&mut cmd).await.with_context(|| {
            format!(
                "running `{}` (is riverctl installed?)",
                self.program.display()
            )
        })?;

        let output = tokio::time::timeout(COMMAND_TIMEOUT, child.wait_with_output())
            .await
            .map_err(|_| {
                anyhow!(
                    "`{} {}` did not finish within {}s",
                    self.program.display(),
                    args.join(" "),
                    COMMAND_TIMEOUT.as_secs()
                )
            })?
            .with_context(|| {
                format!(
                    "waiting for `{} {}`",
                    self.program.display(),
                    args.join(" ")
                )
            })?;

        Ok(CmdOutput {
            code: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        })
    }

    /// Run and require success, returning stdout.
    pub async fn run_ok(&self, config_dir: &Path, args: &[&str]) -> Result<String> {
        let out = self.run(config_dir, args).await?;
        if !out.ok() {
            let err = if out.stderr.trim().is_empty() {
                out.stdout.clone()
            } else {
                out.stderr.clone()
            };
            bail!(
                "`riverctl {}` failed (exit {:?}): {}",
                args.join(" "),
                out.code,
                err.trim()
            );
        }
        Ok(out.stdout)
    }

    /// Run and parse the JSON on stdout. riverctl puts diagnostics on stderr
    /// precisely so stdout stays parseable.
    pub async fn run_json<T: for<'de> Deserialize<'de>>(
        &self,
        config_dir: &Path,
        args: &[&str],
    ) -> Result<T> {
        let stdout = self.run_ok(config_dir, args).await?;
        let trimmed = stdout.trim();
        let trimmed = if trimmed.is_empty() { "null" } else { trimmed };
        serde_json::from_str(trimmed).with_context(|| {
            format!(
                "`riverctl {}` did not print usable JSON (first 200 bytes: {:?})",
                args.join(" "),
                &trimmed.chars().take(200).collect::<String>()
            )
        })
    }

    pub async fn version(&self) -> Result<String> {
        // `--version` is a top-level flag and needs no config dir.
        let mut cmd = Command::new(&self.program);
        cmd.arg("--version");
        cmd.stdin(Stdio::null());
        let out = tokio::time::timeout(
            Duration::from_secs(20),
            Box::pin(async move {
                let child = spawn_retrying(&mut cmd).await?;
                child.wait_with_output().await
            }),
        )
        .await
        .map_err(|_| anyhow!("`riverctl --version` timed out"))?
        .with_context(|| {
            format!(
                "running `{}` (is riverctl installed?)",
                self.program.display()
            )
        })?;
        if !out.status.success() {
            bail!("riverctl --version failed");
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    /// Every room this persona's identity store knows about.
    pub async fn room_list(&self, config_dir: &Path) -> Result<Vec<StoredRoom>> {
        self.run_json(config_dir, &["-f", "json", "room", "list"])
            .await
    }

    /// Just the owner keys of every stored room: the room list's identity, in
    /// the order riverctl prints it.
    pub async fn owner_keys(&self, config_dir: &Path) -> Result<Vec<String>> {
        Ok(self
            .room_list(config_dir)
            .await?
            .into_iter()
            .filter_map(|r| r.owner_key)
            .collect())
    }

    /// Join a room as this persona, by whatever the caller happens to hold: an
    /// invitation code, a share link, a short handle, or the owner key.
    ///
    /// Returns the room's owner key, or `None` when the join went through but
    /// the room is not in the store yet (an accepted invitation takes a moment
    /// to arrive over the network).
    ///
    /// The membership check is not a formality: `riverctl room join <key>`
    /// exits 0 while doing nothing but *explaining* that an invitation is
    /// needed, so the exit status proves nothing and the room list is the only
    /// evidence that there is something to bridge. Both the CLI (`room join`)
    /// and the IRC bot (`JOIN`) go through here, so the two cannot drift.
    pub async fn join_room(
        &self,
        config_dir: &Path,
        target: &str,
        nickname: Option<&str>,
    ) -> Result<Option<String>> {
        let target = Self::room_id_from_input(target);
        if Self::looks_like_invitation_code(&target) {
            let before = self.owner_keys(config_dir).await?;
            self.invite_accept(config_dir, &target, nickname).await?;
            // An accepted invitation lands in the store a moment later, so
            // look a few times before calling it a failure.
            for _ in 0..5 {
                if let Some(key) = self
                    .owner_keys(config_dir)
                    .await?
                    .into_iter()
                    .find(|k| !before.contains(k))
                {
                    return Ok(Some(key));
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            return Ok(None);
        }

        let room_id = if Self::looks_like_handle(&target) {
            self.resolve_handle(config_dir, &target).await?
        } else {
            target
        };
        let mut args: Vec<&str> = vec!["room", "join", &room_id];
        if let Some(nick) = nickname {
            args.push("--nickname");
            args.push(nick);
        }
        let out = self.run_ok(config_dir, &args).await?;
        if !self.owner_keys(config_dir).await?.contains(&room_id) {
            bail!(
                "riverctl did not record a membership of room {room_id}, so there would be \
                 nothing to bridge.\n\n\
                 If the room is invitation-only, ask a member for an invitation \
                 (`riverctl invite create <room owner key>` on their side) and join with that \
                 code instead of the bare room key.\n\n\
                 If the room admits members by proof of work, it cannot be bridged: riverctl \
                 keeps no local record of an open membership and so cannot stream or read the \
                 room back afterwards. The owner can close open admission \
                 (`riverctl room config {room_id} --public-admission false`) and invite people \
                 instead.\n\nriverctl said:\n{}",
                out.trim()
            );
        }
        Ok(Some(room_id))
    }

    /// Leave a room on River: this drops this persona's stored membership, so
    /// the room goes from `room list` and can no longer be read or written
    /// from its store.
    pub async fn leave_room(&self, config_dir: &Path, room: &str) -> Result<()> {
        self.run_ok(config_dir, &["-f", "json", "room", "leave", room])
            .await
            .map(|_| ())
    }

    /// The room's member roster. Used to seed the IRC nickname map, and
    /// re-read on every stream (re)start, because riverctl's stream does not
    /// report the roster as it is when the stream begins.
    pub async fn member_list(&self, config_dir: &Path, room: &str) -> Result<Vec<MemberRow>> {
        self.run_json(config_dir, &["-f", "json", "member", "list", room])
            .await
    }

    /// Who this persona's identity signs as in a room. Works offline, so the
    /// gateway can learn the mapping before any message arrives.
    ///
    /// riverctl 0.2.x prints one JSON *object* here, but printed an array in
    /// earlier builds (and `member list` still does), so accept both.
    pub async fn identity_whoami(&self, config_dir: &Path, room: &str) -> Result<IdentityInfo> {
        let stdout = self
            .run_ok(config_dir, &["-f", "json", "identity", "whoami", room])
            .await?;
        let trimmed = stdout.trim();
        if let Ok(rows) = serde_json::from_str::<Vec<IdentityInfo>>(trimmed) {
            return rows
                .into_iter()
                .next()
                .ok_or_else(|| anyhow!("riverctl reported no identity for room {room}"));
        }
        serde_json::from_str::<IdentityInfo>(trimmed).map_err(|e| {
            anyhow!(
                "`riverctl identity whoami {room}` did not print usable JSON ({e}; first 200 \
                 bytes: {:?})",
                &trimmed.chars().take(200).collect::<String>()
            )
        })
    }

    /// Ask the node to open a websocket, the cheapest way to answer "is the
    /// node actually there?". A restart is what breaks long-lived streams
    /// (their connection dies while they keep running), so the watchdog uses
    /// this to notice the node was away and come back.
    ///
    /// Uses its own short timeout: a probe that hangs must not wedge the
    /// watchdog loop.
    pub async fn websocket_probe(&self, config_dir: &Path) -> Result<()> {
        #[derive(Deserialize)]
        struct Probe {
            #[serde(default)]
            status: String,
            #[serde(default)]
            message: Option<String>,
        }
        let mut cmd = self.command(config_dir);
        cmd.args(["-f", "json", "debug", "websocket"]);
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        let out = tokio::time::timeout(PROBE_TIMEOUT, cmd.output())
            .await
            .map_err(|_| anyhow!("riverctl debug websocket timed out"))?
            .with_context(|| "running `riverctl debug websocket`")?;
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        if !out.status.success() {
            bail!(
                "riverctl debug websocket failed: {}",
                if stderr.trim().is_empty() {
                    stdout.trim().to_string()
                } else {
                    stderr.trim().to_string()
                }
            );
        }
        match serde_json::from_str::<Probe>(stdout.trim()) {
            Ok(probe) if probe.status == "success" => Ok(()),
            Ok(probe) => bail!(
                "riverctl debug websocket reported {}: {}",
                if probe.status.is_empty() {
                    "an unknown status"
                } else {
                    &probe.status
                },
                probe.message.unwrap_or_default()
            ),
            Err(_) => {
                // Older riverctl may print prose; a zero exit is good enough.
                Ok(())
            }
        }
    }

    /// Export the persona's identity token, so it can be moved into River's
    /// own UI. The returned string **is** the key: never log it.
    pub async fn identity_export(&self, config_dir: &Path, room: &str) -> Result<String> {
        #[derive(Deserialize)]
        struct Export {
            token: String,
        }
        let parsed: Export = self
            .run_json(config_dir, &["-f", "json", "identity", "export", room])
            .await?;
        Ok(parsed.token)
    }

    /// Import an identity token for a room.
    ///
    /// The token is handed over in a file inside the persona's own 0700
    /// directory rather than as a command-line argument, so it never appears
    /// in the process table and cannot be read by another user on the host.
    pub async fn identity_import(
        &self,
        config_dir: &Path,
        token: &str,
        force: bool,
    ) -> Result<String> {
        let path = config_dir.join("import-token.tmp");
        let mut file = tokio::fs::File::create(&path)
            .await
            .with_context(|| format!("writing {}", path.display()))?;
        file.write_all(token.as_bytes()).await?;
        file.write_all(b"\n").await?;
        file.flush().await?;
        drop(file);

        let mut args: Vec<&str> = vec!["identity", "import", "--file"];
        let path_str = path.to_string_lossy().into_owned();
        args.push(&path_str);
        if force {
            args.push("--force");
        }
        let result = self.run_ok(config_dir, &args).await;
        // The token lived here; remove it whatever happened.
        let _ = tokio::fs::remove_file(&path).await;
        result
    }

    /// Send a message into a room and return its message id, which the gateway
    /// uses to recognise its own echo on the stream.
    pub async fn send_message(
        &self,
        config_dir: &Path,
        room: &str,
        text: &str,
    ) -> Result<Option<String>> {
        #[derive(Deserialize)]
        struct Sent {
            #[serde(default)]
            message_id: Option<String>,
        }
        let parsed: Sent = self
            .run_json(config_dir, &["-f", "json", "message", "send", room, text])
            .await?;
        Ok(parsed.message_id)
    }

    /// Reply to a message with River's own reply, rather than a send with a
    /// quote pasted into the text: the room records what is being answered, and
    /// the readable copy of the reply carries verified author and preview
    /// fields. Returns the new message's id, like [`Self::send_message`].
    pub async fn reply_message(
        &self,
        config_dir: &Path,
        room: &str,
        message_id: &str,
        text: &str,
    ) -> Result<Option<String>> {
        #[derive(Deserialize)]
        struct Sent {
            #[serde(default)]
            message_id: Option<String>,
        }
        let parsed: Sent = self
            .run_json(
                config_dir,
                &["-f", "json", "message", "reply", room, message_id, text],
            )
            .await?;
        Ok(parsed.message_id)
    }

    /// Add a reaction (`emoji` as given) to a message.
    pub async fn react(
        &self,
        config_dir: &Path,
        room: &str,
        message_id: &str,
        emoji: &str,
    ) -> Result<()> {
        self.run_ok(
            config_dir,
            &["-f", "json", "message", "react", room, message_id, emoji],
        )
        .await
        .map(|_| ())
    }

    /// Remove one of the persona's own reactions from a message.
    pub async fn unreact(
        &self,
        config_dir: &Path,
        room: &str,
        message_id: &str,
        emoji: &str,
    ) -> Result<()> {
        self.run_ok(
            config_dir,
            &["-f", "json", "message", "unreact", room, message_id, emoji],
        )
        .await
        .map(|_| ())
    }

    /// Replace the text of a message this persona sent.
    pub async fn edit_message(
        &self,
        config_dir: &Path,
        room: &str,
        message_id: &str,
        text: &str,
    ) -> Result<()> {
        self.run_ok(
            config_dir,
            &["-f", "json", "message", "edit", room, message_id, text],
        )
        .await
        .map(|_| ())
    }

    /// Delete a message this persona sent.
    pub async fn delete_message(
        &self,
        config_dir: &Path,
        room: &str,
        message_id: &str,
    ) -> Result<()> {
        self.run_ok(
            config_dir,
            &["-f", "json", "message", "delete", room, message_id],
        )
        .await
        .map(|_| ())
    }

    /// Set the persona's River nickname in a room.
    pub async fn set_nickname(&self, config_dir: &Path, room: &str, nickname: &str) -> Result<()> {
        self.run_ok(
            config_dir,
            &["-f", "json", "member", "set-nickname", room, nickname],
        )
        .await
        .map(|_| ())
    }

    /// Resolve a short room handle (21–22 characters) to the full owner key.
    pub async fn resolve_handle(&self, config_dir: &Path, handle: &str) -> Result<String> {
        let out = self
            .run_ok(config_dir, &["room", "resolve-handle", handle])
            .await?;
        // Human output includes prose; take the last base58-looking token.
        let key = out
            .split_whitespace()
            .rfind(|w| w.len() >= 40 && w.chars().all(|c| c.is_ascii_alphanumeric()))
            .map(|s| s.to_string())
            .ok_or_else(|| {
                anyhow!(
                    "could not find a room key in riverctl's output: {}",
                    out.trim()
                )
            })?;
        Ok(key)
    }

    /// Is `room` a short handle rather than a full owner key?
    pub fn looks_like_handle(room: &str) -> bool {
        room.len() <= 32 && room.chars().all(|c| c.is_ascii_alphanumeric())
    }

    /// Is this an invitation code rather than a room key? Invitation codes are
    /// long base58 blobs (hundreds of characters); a room key is 43-45.
    pub fn looks_like_invitation_code(input: &str) -> bool {
        input.len() > 64
            && input.chars().all(|c| c.is_ascii_alphanumeric())
            && !input.chars().all(|c| c.is_ascii_digit())
    }

    /// Pull the room id out of whatever the user pasted: a share link (full or
    /// short), a bare owner key, or a bare handle.
    ///
    /// River's links look like
    /// `https://freenet.org/open#<node>/?room=<owner key or handle>`, and they
    /// are what people actually have on the clipboard.
    pub fn room_id_from_input(input: &str) -> String {
        let trimmed = input.trim().trim_matches(['"', '\'', '<', '>']);
        if let Some((_, rest)) = trimmed.split_once("room=") {
            let id: String = rest
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric())
                .collect();
            if !id.is_empty() {
                return id;
            }
        }
        trimmed.to_string()
    }

    /// Create a room and return what riverctl created.
    pub async fn create_room(
        &self,
        config_dir: &Path,
        name: &str,
        nickname: &str,
        private: bool,
    ) -> Result<CreatedRoom> {
        let mut args: Vec<&str> = vec![
            "-f",
            "json",
            "room",
            "create",
            "--name",
            name,
            "--nickname",
            nickname,
        ];
        if private {
            args.push("--private");
        }
        self.run_json(config_dir, &args).await
    }

    /// The canonical share link, handle and short link for a room.
    pub async fn room_short_link(&self, config_dir: &Path, room: &str) -> Result<ShortLink> {
        self.run_json(config_dir, &["-f", "json", "room", "short-link", room])
            .await
    }

    /// Accept an invitation code, which is River's own "join this room" path
    /// for anything that is not a public proof-of-work room.
    pub async fn invite_accept(
        &self,
        config_dir: &Path,
        code: &str,
        nickname: Option<&str>,
    ) -> Result<String> {
        let mut args: Vec<&str> = vec!["-f", "json", "invite", "accept", code];
        if let Some(n) = nickname {
            args.push("--nickname");
            args.push(n);
        }
        self.run_ok(config_dir, &args).await
    }

    /// `riverctl room list` for a persona, keyed by owner key, for name lookup.
    pub async fn room_names(&self, config_dir: &Path) -> Result<Vec<(String, String)>> {
        let rooms = self.room_list(config_dir).await?;
        Ok(rooms
            .into_iter()
            .filter_map(|r| Some((r.owner_key?, r.name.unwrap_or_default())))
            .collect())
    }
}

/// The event kinds the gateway asks for. Listed explicitly rather than using
/// `all`, because riverctl's README warns that `all` grows unknown kinds with
/// every upgrade — this list is what the bridge actually renders.
pub const STREAM_EVENTS: &str = "messages,reactions,deletes,config,bans,members,nicknames";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn looks_like_handle_distinguishes_keys_from_handles() {
        assert!(RiverCtl::looks_like_handle("AbCdEfGh1234567890123"));
        assert!(!RiverCtl::looks_like_handle(
            "8Vt2mQ1FdPq7KjYzWnRbXcLhUeAgSoEiT4vN6yDkZsPfM"
        ));
    }

    #[test]
    fn invitation_codes_are_told_apart_from_room_keys() {
        let code = "k".repeat(300);
        assert!(RiverCtl::looks_like_invitation_code(&code));
        assert!(!RiverCtl::looks_like_invitation_code(
            "CMAG8q9fY1Pzpv5PMQLm536HKbqhTHCzTKimGLpD4UQw"
        ));
        assert!(!RiverCtl::looks_like_invitation_code(
            "HTXwr8kntVujdX3jm3yrau"
        ));
    }

    #[test]
    fn a_share_link_yields_its_room_id() {
        assert_eq!(
            RiverCtl::room_id_from_input(
                "https://freenet.org/open#raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv/?room=CMAG8q9fY1Pzpv5PMQLm536HKbqhTHCzTKimGLpD4UQw"
            ),
            "CMAG8q9fY1Pzpv5PMQLm536HKbqhTHCzTKimGLpD4UQw"
        );
        assert_eq!(
            RiverCtl::room_id_from_input("HTXwr8kntVujdX3jm3yrau"),
            "HTXwr8kntVujdX3jm3yrau"
        );
        // A whole invite code must survive untouched.
        let code = "k".repeat(300);
        assert_eq!(RiverCtl::room_id_from_input(&code), code);
    }

    #[test]
    fn create_and_short_link_json_parse() {
        let created: CreatedRoom = serde_json::from_str(
            r#"{"room_name":"Gateway E2E","owner_key":"CMAG8q9fY1Pzpv5PMQLm536HKbqhTHCzTKimGLpD4UQw",
                "contract_key":"4AQkqjcTpCYsMVckDeZ4vzeY7mKCbD5X6FqeGpQ9m3XN"}"#,
        )
        .unwrap();
        assert_eq!(
            created.owner_key.as_deref(),
            Some("CMAG8q9fY1Pzpv5PMQLm536HKbqhTHCzTKimGLpD4UQw")
        );
        let link: ShortLink = serde_json::from_str(
            r#"{"entry_exists":false,"handle":"HTXwr8kntVujdX3jm3yrau",
                "long_link":"https://freenet.org/open#x/?room=KEY","short_link":"https://freenet.org/open#x/?room=HTXwr8kntVujdX3jm3yrau",
                "status":"success"}"#,
        )
        .unwrap();
        assert_eq!(link.handle.as_deref(), Some("HTXwr8kntVujdX3jm3yrau"));
        assert!(link.long_link.is_some());
    }

    #[test]
    fn stored_room_parses_the_riverctl_shape() {
        let json = r#"[{"name":"Lounge","owner_key":"ABC","contract_key":"K",
            "self_member_id":"abcd1234","signing_key_source":"stored"}]"#;
        let rooms: Vec<StoredRoom> = serde_json::from_str(json).unwrap();
        assert_eq!(rooms[0].name.as_deref(), Some("Lounge"));
        assert_eq!(rooms[0].self_member_id.as_deref(), Some("abcd1234"));
    }

    #[test]
    fn member_rows_tolerate_missing_fields() {
        let json = r#"[{"member_id":"abcd1234","nickname":"Sam","verifying_key":"VK"},
                       {"member_id":"efgh5678"}]"#;
        let members: Vec<MemberRow> = serde_json::from_str(json).unwrap();
        assert_eq!(members.len(), 2);
        assert!(members[1].nickname.is_none());
    }

    #[test]
    fn identity_info_parses_the_whoami_shape() {
        let json = r#"[{"room":"R","member_id":"abcd1234","verifying_key":"VK",
            "nickname":"Sam","is_owner":false,"signing_key_source":"stored"}]"#;
        let rows: Vec<IdentityInfo> = serde_json::from_str(json).unwrap();
        assert_eq!(rows[0].verifying_key.as_deref(), Some("VK"));
        assert_eq!(rows[0].signing_key_source.as_deref(), Some("stored"));
    }

    #[test]
    fn stream_events_lists_every_kind_it_renders() {
        for kind in [
            "messages",
            "reactions",
            "deletes",
            "config",
            "bans",
            "members",
            "nicknames",
        ] {
            assert!(STREAM_EVENTS.split(',').any(|k| k == kind), "{kind}");
        }
        assert!(!STREAM_EVENTS.contains("all"));
    }

    /// The stream command must carry both liveness bounds: the age bound that
    /// ends a stream the node left deaf, and the replay that covers the gap
    /// while the replacement connects.
    #[test]
    fn the_stream_command_carries_the_age_bound_and_replay() {
        let cfg = RiverConfig {
            stream_max_age_secs: 300,
            stream_initial_messages: 5,
            ..Default::default()
        };
        let ctl = RiverCtl::from_config(&cfg);
        let cmd = ctl.stream_command(&spec_for_test(), &cfg);
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        let pair = |flag: &str| {
            args.iter()
                .position(|a| a == flag)
                .and_then(|i| args.get(i + 1))
                .cloned()
        };
        assert_eq!(pair("--timeout").as_deref(), Some("300"));
        assert_eq!(pair("--initial-messages").as_deref(), Some("5"));
    }

    /// With the age bound turned off, `--timeout` must not be passed: that is
    /// what "0 disables it" has to mean to riverctl.
    #[test]
    fn an_age_bound_of_zero_is_not_passed_to_riverctl() {
        let cfg = RiverConfig {
            stream_max_age_secs: 0,
            ..Default::default()
        };
        let ctl = RiverCtl::from_config(&cfg);
        let cmd = ctl.stream_command(&spec_for_test(), &cfg);
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert!(!args.iter().any(|a| a == "--timeout"));
    }

    fn spec_for_test() -> crate::river::StreamSpec {
        crate::river::StreamSpec {
            persona: "sam".into(),
            room: "ROOM".into(),
            config_dir: PathBuf::from("/tmp/does-not-matter"),
            events: STREAM_EVENTS.to_string(),
        }
    }

    fn fake_riverctl(body: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("fake-riverctl");
        std::fs::write(&script, body).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut p = std::fs::metadata(&script).unwrap().permissions();
            p.set_mode(0o755);
            std::fs::set_permissions(&script, p).unwrap();
        }
        (dir, script)
    }

    /// The probe treats the node's own success reply as "up".
    #[tokio::test]
    async fn the_node_probe_accepts_a_successful_websocket() {
        let (_dir, script) = fake_riverctl(
            "#!/bin/sh\necho '{\"status\":\"success\",\"message\":\"WebSocket connection successful\"}'\n",
        );
        let cfg = RiverConfig {
            riverctl: script,
            ..Default::default()
        };
        let ctl = RiverCtl::from_config(&cfg);
        assert!(ctl.websocket_probe(&cfg.data_dir).await.is_ok());
    }

    /// A node that is not there fails the probe: a non-zero exit, or a
    /// success exit with a failure status.
    #[tokio::test]
    async fn the_node_probe_reports_a_node_that_is_not_answering() {
        let (_dir, script) = fake_riverctl("#!/bin/sh\necho 'connection refused' >&2\nexit 1\n");
        let cfg = RiverConfig {
            riverctl: script,
            ..Default::default()
        };
        let ctl = RiverCtl::from_config(&cfg);
        let err = ctl.websocket_probe(&cfg.data_dir).await.unwrap_err();
        assert!(
            err.to_string().contains("connection refused"),
            "the node's own error should reach the log: {err}"
        );

        let (_dir2, script2) =
            fake_riverctl("#!/bin/sh\necho '{\"status\": \"error\", \"message\": \"nope\"}'\n");
        let cfg2 = RiverConfig {
            riverctl: script2,
            ..Default::default()
        };
        let ctl2 = RiverCtl::from_config(&cfg2);
        assert!(ctl2.websocket_probe(&cfg2.data_dir).await.is_err());
    }
}
