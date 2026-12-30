//! A shape canary over the `riverctl` calls this gateway parses.
//!
//! riverctl's JSON is not a versioned contract, and the parsers in
//! [`crate::river::riverctl`] are deliberately tolerant — every field optional,
//! unknown fields ignored — because upstream tells consumers to tolerate
//! additions and key off `type`. That tolerance is only half a defence: a
//! *renamed* or dropped field parses just as happily and simply reads as
//! `None`, so the gateway would go quiet instead of loud when riverctl's output
//! moves under it. Both silent relaying failures this gateway has had were
//! exactly that shape: the CLI said nothing anyone could act on.
//!
//! So the canary does not ask "did it parse?" (the parsers' job) but "are the
//! keys the bridge reads still in the payload?" — over the real commands, the
//! real flags, and a real, short-lived stream, quoting the offending JSON as
//! evidence.
//!
//! It deliberately does **not** pin a riverctl version. An out-of-date riverctl
//! is left behind by River rather than protected: it cannot move a re-keyed
//! room, so it carries no traffic until a current client moves it, and the
//! upgrade is the operator's sooner or later. The point of noticing a shape
//! change is to make that upgrade small and deliberate, not to avoid it.
//!
//! Findings never stop the gateway. It keeps relaying whatever still works, and
//! the operator decides whether the change needs an upgrade, a workaround, or a
//! port to the library API.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use crate::config::RiverConfig;
use crate::river::riverctl::{self, STREAM_EVENTS};
use crate::river::{events, IdentityInfo, RiverCtl, RiverEvent, StreamSpec};

/// Extra time the stream check gets beyond its own age bound, so a riverctl
/// that no longer honours `--timeout` is caught instead of hanging the canary.
const STREAM_GRACE: Duration = Duration::from_secs(15);

/// How much of a payload to quote as evidence.
const EVIDENCE_CHARS: usize = 200;

/// One canary check and what it found. `detail` is written to be read by a
/// person at 3am: it names the field or the exit code, not just "failed".
#[derive(Debug, Clone, PartialEq)]
pub struct Finding {
    pub ok: bool,
    pub name: String,
    pub detail: String,
}

impl Finding {
    fn ok(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            ok: true,
            name: name.into(),
            detail: detail.into(),
        }
    }

    fn bad(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            ok: false,
            name: name.into(),
            detail: detail.into(),
        }
    }
}

/// The canary, bound to one config so the stream it runs uses the gateway's own
/// flags (events list, subscribe vs poll, node URL, config dir).
pub struct Canary {
    ctl: RiverCtl,
    cfg: RiverConfig,
}

impl Canary {
    pub fn from_config(cfg: &RiverConfig) -> Self {
        Self {
            ctl: RiverCtl::from_config(cfg),
            cfg: cfg.clone(),
        }
    }

    /// Every check, against one persona's room.
    pub async fn check_room(&self, persona: &str, config_dir: &Path, room: &str) -> Vec<Finding> {
        if self.cfg.canary_secs == 0 {
            return Vec::new();
        }
        vec![
            self.check_version().await,
            self.check_room_list(config_dir).await,
            self.check_whoami(config_dir, room).await,
            self.check_member_list(config_dir, room).await,
            self.check_stream(persona, config_dir, room).await,
        ]
    }

    /// Which riverctl this is. Worth reporting because the gateway runs
    /// riverctl with `--no-version-check`, so upstream's own daily "you are
    /// out of date" nudge never reaches the server's logs.
    async fn check_version(&self) -> Finding {
        let name = "riverctl --version";
        match self.ctl.version().await {
            Ok(v) => {
                let nag = if self.cfg.no_version_check {
                    " (upstream's own upgrade nudge is silenced here)"
                } else {
                    ""
                };
                Finding::ok(name, format!("{v}{nag}"))
            }
            Err(e) => Finding::bad(name, e.to_string()),
        }
    }

    async fn check_room_list(&self, config_dir: &Path) -> Finding {
        let name = "room list";
        let out = match self
            .ctl
            .run(config_dir, &["-f", "json", "room", "list"])
            .await
        {
            Ok(out) => out,
            Err(e) => return Finding::bad(name, e.to_string()),
        };
        if !out.ok() {
            return Finding::bad(name, format!("exit {:?}: {}", out.code, tail(&out.stderr)));
        }
        let value = match serde_json::from_str::<serde_json::Value>(out.stdout.trim()) {
            Ok(v) => v,
            Err(e) => {
                return Finding::bad(
                    name,
                    format!(
                        "stdout is not JSON ({e}); first {EVIDENCE_CHARS} bytes: {}",
                        head(&out.stdout, EVIDENCE_CHARS)
                    ),
                )
            }
        };
        let Some(rows) = value.as_array() else {
            return Finding::bad(
                name,
                format!("expected an array of rooms, got {}", type_name(&value)),
            );
        };
        if rows.is_empty() {
            return Finding::bad(
                name,
                "this persona's riverctl store holds no rooms, so there is nothing to bridge"
                    .to_string(),
            );
        }
        for (i, row) in rows.iter().enumerate() {
            // `owner_key` and `name` are what room_channels() reads; a rename of
            // either silently drops a room from the bridge.
            if let Err(e) = require_keys(row, &format!("room {i}"), &["name", "owner_key"]) {
                return Finding::bad(name, e);
            }
        }
        Finding::ok(
            name,
            format!("{} room(s), with the fields the bridge reads", rows.len()),
        )
    }

    async fn check_whoami(&self, config_dir: &Path, room: &str) -> Finding {
        let name = "identity whoami";
        let out = match self
            .ctl
            .run(config_dir, &["-f", "json", "identity", "whoami", room])
            .await
        {
            Ok(out) => out,
            Err(e) => return Finding::bad(name, e.to_string()),
        };
        if !out.ok() {
            return Finding::bad(
                name,
                format!(
                    "exit {:?} for this persona in room {}: {}",
                    out.code,
                    short(room),
                    tail(&out.stderr)
                ),
            );
        }
        let trimmed = out.stdout.trim();
        let trimmed = if trimmed.is_empty() { "null" } else { trimmed };
        let value = match serde_json::from_str::<serde_json::Value>(trimmed) {
            Ok(v) => v,
            Err(e) => return Finding::bad(name, format!("stdout is not JSON ({e})")),
        };
        // riverctl 0.2.x prints one object; earlier builds printed an array,
        // and `member list` still does. Accept both, as the gateway does.
        let row = match &value {
            serde_json::Value::Array(rows) => match rows.first() {
                Some(first) => first.clone(),
                None => return Finding::bad(name, "no identity rows for this room".to_string()),
            },
            other => other.clone(),
        };
        if let Err(e) = require_keys(&row, "identity", &["member_id", "verifying_key"]) {
            return Finding::bad(name, e);
        }
        let who: IdentityInfo = match serde_json::from_value(row) {
            Ok(who) => who,
            Err(e) => return Finding::bad(name, format!("identity has an unexpected shape: {e}")),
        };
        Finding::ok(
            name,
            format!(
                "signs as member {} (nickname \"{}\")",
                who.member_id.unwrap_or_else(|| "?".to_string()),
                who.nickname.unwrap_or_else(|| "none".to_string())
            ),
        )
    }

    async fn check_member_list(&self, config_dir: &Path, room: &str) -> Finding {
        let name = "member list";
        let out = match self
            .ctl
            .run(config_dir, &["-f", "json", "member", "list", room])
            .await
        {
            Ok(out) => out,
            Err(e) => return Finding::bad(name, e.to_string()),
        };
        if !out.ok() {
            return Finding::bad(
                name,
                format!(
                    "exit {:?} for room {}: {}",
                    out.code,
                    short(room),
                    tail(&out.stderr)
                ),
            );
        }
        let value = match serde_json::from_str::<serde_json::Value>(out.stdout.trim()) {
            Ok(v) => v,
            Err(e) => {
                return Finding::bad(
                    name,
                    format!(
                        "stdout is not JSON ({e}); first {EVIDENCE_CHARS} bytes: {}",
                        head(&out.stdout, EVIDENCE_CHARS)
                    ),
                )
            }
        };
        let Some(rows) = value.as_array() else {
            return Finding::bad(
                name,
                format!("expected an array of members, got {}", type_name(&value)),
            );
        };
        for (i, row) in rows.iter().enumerate() {
            if let Err(e) = require_keys(row, &format!("member {i}"), &["member_id", "nickname"]) {
                return Finding::bad(name, e);
            }
        }
        Finding::ok(
            name,
            format!("{} member(s), with the fields the roster uses", rows.len()),
        )
    }

    /// The real thing: the gateway's own stream command, with the age bound
    /// turned down so it exits by itself. This is what catches a flag that
    /// moved, an exit code that changed meaning, or an event line that stopped
    /// being JSON.
    async fn check_stream(&self, persona: &str, config_dir: &Path, room: &str) -> Finding {
        let name = "message stream";
        // A stream cannot succeed while the node is away, and its failure would
        // then say nothing about riverctl's shape. Skip it rather than cry wolf.
        if let Err(e) = self.ctl.websocket_probe(config_dir).await {
            return Finding::ok(
                name,
                format!(
                    "not run: the Freenet node is not answering ({e}), so a stream failure here \
                     would not be about riverctl"
                ),
            );
        }
        let mut cfg = self.cfg.clone();
        cfg.stream_max_age_secs = self.cfg.canary_secs;
        cfg.stream_initial_messages = 1;
        let spec = StreamSpec {
            persona: persona.to_string(),
            room: room.to_string(),
            config_dir: config_dir.to_path_buf(),
            events: STREAM_EVENTS.to_string(),
        };
        let mut cmd = self.ctl.stream_command(&spec, &cfg);
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        let child = match riverctl::spawn_retrying(&mut cmd).await {
            Ok(child) => child,
            Err(e) => {
                return Finding::bad(
                    name,
                    format!("could not start it: {e} (is riverctl installed?)"),
                )
            }
        };

        let window = Duration::from_secs(self.cfg.canary_secs) + STREAM_GRACE;
        let out = match tokio::time::timeout(window, child.wait_with_output()).await {
            Ok(Ok(out)) => out,
            Ok(Err(e)) => return Finding::bad(name, format!("waiting for it: {e}")),
            Err(_) => {
                return Finding::bad(
                    name,
                    format!(
                    "still running {}s past its own --timeout {} bound: riverctl is ignoring the \
                         age bound this gateway relies on to end a stream the node deafened",
                    STREAM_GRACE.as_secs(),
                    self.cfg.canary_secs
                ),
                )
            }
        };

        let code = out.status.code();
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();

        // 0 is the age bound firing (the normal recycle); 75 is River re-keying
        // the room. Anything else is the CLI rejecting something we passed.
        if !matches!(code, Some(0) | Some(75)) {
            return Finding::bad(
                name,
                format!(
                    "exited {:?}; stderr: {} — check that the flags this gateway passes still exist",
                    code,
                    tail(&stderr)
                ),
            );
        }

        let mut lines = 0usize;
        for line in stdout.lines() {
            match events::parse_line(line) {
                Ok(Some(RiverEvent::Unknown { kind })) => {
                    return Finding::bad(
                        name,
                        format!(
                            "the stream emitted `{kind}`, which this build does not handle, although \
                             the events list asks only for {STREAM_EVENTS}: the kinds upstream emits \
                             no longer match the list this gateway sends"
                        ),
                    )
                }
                Ok(Some(_)) => lines += 1,
                Ok(None) => {}
                Err(e) => {
                    return Finding::bad(
                        name,
                        format!(
                            "a stream line is not JSON ({e}); line starts: {}",
                            head(line, EVIDENCE_CHARS)
                        ),
                    )
                }
            }
        }

        if lines == 0 {
            Finding::ok(
                name,
                format!(
                    "started, held its connection for {}s and complied with the age bound; no event \
                     arrived in the window, so the event shape went unchecked (a quiet room)",
                    self.cfg.canary_secs
                ),
            )
        } else {
            Finding::ok(
                name,
                format!("{lines} event line(s) parsed, with the flags the gateway really passes"),
            )
        }
    }
}

/// Check that an object carries every key the code reads, and quote the keys it
/// does carry when one is missing.
///
/// Presence, not value: `null` is a legitimate value for several of these (a
/// member who left the room has a null `verifying_key`), whereas a missing key
/// means the field was renamed or removed — which the tolerant parsers in
/// `riverctl.rs` cannot distinguish from "the payload simply had nothing".
fn require_keys(value: &serde_json::Value, where_: &str, keys: &[&str]) -> Result<(), String> {
    let Some(obj) = value.as_object() else {
        return Err(format!(
            "{where_} is {}, not an object: {}",
            type_name(value),
            head(&value.to_string(), EVIDENCE_CHARS)
        ));
    };
    let missing: Vec<&str> = keys
        .iter()
        .copied()
        .filter(|k| !obj.contains_key(*k))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let mut present: Vec<&str> = obj.keys().map(|k| k.as_str()).collect();
    present.sort_unstable();
    Err(format!(
        "{where_} has no `{}`: riverctl's field names moved, so this gateway would read them as \
         absent and go quiet. Keys actually present: {}",
        missing.join("`, no `"),
        present.join(", ")
    ))
}

fn type_name(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "a boolean",
        serde_json::Value::Number(_) => "a number",
        serde_json::Value::String(_) => "a string",
        serde_json::Value::Array(_) => "an array",
        serde_json::Value::Object(_) => "an object",
    }
}

fn head(s: &str, n: usize) -> String {
    s.trim().chars().take(n).collect()
}

/// The last few lines of a CLI's stderr, as one line for a log entry.
fn tail(s: &str) -> String {
    let mut lines: Vec<&str> = s.trim().lines().rev().take(3).collect();
    if lines.is_empty() {
        return "(nothing on stderr)".to_string();
    }
    lines.reverse();
    lines.join(" / ")
}

fn short(room: &str) -> &str {
    if room.len() > 12 {
        &room[..12]
    } else {
        room
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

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

    const GOOD: &str = r#"#!/bin/sh
case "$*" in
  *"--version"*) echo "riverctl 0.2.38" ;;
  *"debug websocket"*) echo '{"status":"success","message":"ok"}' ;;
  *"room list"*) echo '[{"name":"Lounge","owner_key":"KEY","contract_key":"CK","self_member_id":"abc12345","signing_key_source":"stored"}]' ;;
  *"identity whoami"*) echo '{"room":"KEY","member_id":"abc12345","verifying_key":"VK","nickname":"Sam","is_owner":true,"signing_key_source":"stored"}' ;;
  *"member list"*) echo '[{"member_id":"abc12345","nickname":"Sam","verifying_key":"VK"}]' ;;
  *"message stream"*) echo '{"type":"message","message_id":"m1","room":"KEY","author":"abc12345","nickname":"Sam","content":"hi","timestamp":{"at":1}}' ; exit 0 ;;
  *) echo "unexpected: $*" >&2 ; exit 2 ;;
esac
"#;

    fn cfg_for(script: PathBuf) -> RiverConfig {
        RiverConfig {
            riverctl: script,
            canary_secs: 1,
            ..Default::default()
        }
    }

    fn finding<'a>(findings: &'a [Finding], name: &str) -> &'a Finding {
        findings
            .iter()
            .find(|f| f.name == name)
            .unwrap_or_else(|| panic!("no finding named {name}"))
    }

    /// The canary passes on the shapes the gateway parses today.
    #[tokio::test]
    async fn the_canary_passes_on_the_current_shapes() {
        let (_dir, script) = fake_riverctl(GOOD);
        let cfg = cfg_for(script);
        let canary = Canary::from_config(&cfg);
        let findings = canary.check_room("sam", &cfg.data_dir, "KEY").await;
        for f in &findings {
            assert!(f.ok, "{}: {}", f.name, f.detail);
        }
        assert_eq!(findings.len(), 5, "every check ran");
        assert!(finding(&findings, "message stream")
            .detail
            .contains("1 event"));
    }

    /// The check that tolerance cannot make: a renamed field parses fine and
    /// reads as `None`, so only a key-presence check notices.
    #[tokio::test]
    async fn a_renamed_field_is_caught_rather_than_read_as_absent() {
        let body = GOOD.replace("\"verifying_key\":\"VK\"", "\"verifying_key_v2\":\"VK\"");
        let (_dir, script) = fake_riverctl(&body);
        let cfg = cfg_for(script);
        let canary = Canary::from_config(&cfg);
        let findings = canary.check_room("sam", &cfg.data_dir, "KEY").await;
        let who = finding(&findings, "identity whoami");
        assert!(!who.ok, "a renamed verifying_key must fail the canary");
        assert!(
            who.detail.contains("verifying_key") && who.detail.contains("verifying_key_v2"),
            "the finding must name both the missing key and the one that replaced it: {}",
            who.detail
        );
    }

    /// A stream that rejects the flags the gateway passes is a startup failure,
    /// not a quiet one.
    #[tokio::test]
    async fn an_argument_riverctl_no_longer_accepts_is_reported() {
        let body = GOOD.replace(
            r#"*"message stream"*) echo '{"type":"message","message_id":"m1","room":"KEY","author":"abc12345","nickname":"Sam","content":"hi","timestamp":{"at":1}}' ; exit 0 ;;"#,
            r#"*"message stream"*) echo "error: unexpected argument '--events' found" >&2 ; exit 2 ;;"#,
        );
        let (_dir, script) = fake_riverctl(&body);
        let cfg = cfg_for(script);
        let canary = Canary::from_config(&cfg);
        let findings = canary.check_room("sam", &cfg.data_dir, "KEY").await;
        let stream = finding(&findings, "message stream");
        assert!(!stream.ok);
        assert!(
            stream.detail.contains("unexpected argument"),
            "riverctl's own error must reach the finding: {}",
            stream.detail
        );
    }

    /// An event kind outside the list the gateway asks for means the two have
    /// drifted apart.
    #[tokio::test]
    async fn an_event_kind_the_build_does_not_handle_is_reported() {
        let body = GOOD
            .replace(
                r#""nickname":"Sam","content":"hi","timestamp":{"at":1}}"#,
                r#""kind":"wave"}"#,
            )
            .replace(
                r#"{"type":"message","message_id":"m1","room":"KEY","author":"abc12345","#,
                r#"{"type":"gestures","room":"KEY","#,
            );
        let (_dir, script) = fake_riverctl(&body);
        let cfg = cfg_for(script);
        let canary = Canary::from_config(&cfg);
        let findings = canary.check_room("sam", &cfg.data_dir, "KEY").await;
        let stream = finding(&findings, "message stream");
        assert!(!stream.ok);
        assert!(
            stream.detail.contains("gestures"),
            "the unknown kind should be named: {}",
            stream.detail
        );
    }

    /// A stream line that stopped being JSON is a shape change too.
    #[tokio::test]
    async fn a_stream_line_that_is_not_json_is_reported() {
        let body = GOOD.replace(
            r#"echo '{"type":"message","message_id":"m1","room":"KEY","author":"abc12345","nickname":"Sam","content":"hi","timestamp":{"at":1}}' ; exit 0 ;;"#,
            r#"echo "new message from Sam: hi" ; exit 0 ;;"#,
        );
        let (_dir, script) = fake_riverctl(&body);
        let cfg = cfg_for(script);
        let canary = Canary::from_config(&cfg);
        let findings = canary.check_room("sam", &cfg.data_dir, "KEY").await;
        let stream = finding(&findings, "message stream");
        assert!(!stream.ok);
        assert!(stream.detail.contains("not JSON"), "{}", stream.detail);
    }

    /// Turning the canary off must run nothing at all, so a deployment that
    /// cannot afford the extra stream is not slowed down.
    #[tokio::test]
    async fn a_window_of_zero_runs_no_checks() {
        let (_dir, script) = fake_riverctl(GOOD);
        let cfg = RiverConfig {
            riverctl: script,
            canary_secs: 0,
            ..Default::default()
        };
        let canary = Canary::from_config(&cfg);
        assert!(canary
            .check_room("sam", &cfg.data_dir, "KEY")
            .await
            .is_empty());
    }
}
