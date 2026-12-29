//! One IRC connection: socket plumbing and the per-connection protocol state
//! that does not need to know about the registry.

use std::collections::HashSet;
use std::time::Instant;

use anyhow::{anyhow, Result};
use base64::Engine;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::irc::protocol::{self, numeric, Message, MAX_INBOUND_BYTES};

pub type ConnId = u64;

/// How many outbound lines may queue for one client before we treat it as
/// dead weight. A client this far behind cannot be usefully caught up, and a
/// slow client must never be able to stall the whole gateway.
const WRITE_QUEUE: usize = 512;

/// SASL authentication progress.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum SaslState {
    #[default]
    Idle,
    /// We advertised mechanisms, waiting for `AUTHENTICATE <mech>`.
    AwaitingMechanism,
    /// We sent `AUTHENTICATE +`, waiting for the base64 payload.
    AwaitingPayload,
    Done,
}

pub struct Session {
    pub id: ConnId,
    pub peer: String,
    pub nick: Option<String>,
    pub user: Option<String>,
    pub realname: Option<String>,
    /// The gateway session token from `PASS`.
    pub pass: Option<String>,
    pub caps: HashSet<String>,
    pub cap_negotiating: bool,
    pub registered: bool,
    /// Set once the connection is bound to a persona (i.e. authenticated).
    pub persona: Option<String>,
    pub sasl: SaslState,
    /// Channels this client is in, lower-cased.
    pub channels: HashSet<String>,
    pub last_seen: Instant,
    pub awaiting_pong: bool,
    pub closing: bool,
    out: mpsc::Sender<String>,
}

impl Session {
    pub fn new(id: ConnId, peer: String, out: mpsc::Sender<String>) -> Self {
        Self {
            id,
            peer,
            nick: None,
            user: None,
            realname: None,
            pass: None,
            caps: HashSet::new(),
            cap_negotiating: false,
            registered: false,
            persona: None,
            sasl: SaslState::Idle,
            channels: HashSet::new(),
            last_seen: Instant::now(),
            awaiting_pong: false,
            closing: false,
            out,
        }
    }

    pub fn display_nick(&self) -> &str {
        self.nick.as_deref().unwrap_or("*")
    }

    /// `nick!user@host`, as it appears in a prefix. The host names the gateway
    /// rather than the peer's IP: an IRC client should not learn the addresses
    /// of other River users, and every user here is remote anyway.
    pub fn prefix(&self) -> String {
        format!("{}!{}@river.gateway", self.display_nick(), self.user())
    }

    pub fn user(&self) -> String {
        match &self.persona {
            Some(p) => format!("~{p}"),
            None => "~guest".to_string(),
        }
    }

    pub fn has_cap(&self, cap: &str) -> bool {
        self.caps.contains(cap)
    }

    pub fn touch(&mut self) {
        self.last_seen = Instant::now();
        self.awaiting_pong = false;
    }

    /// Queue a message. Returns false if the client's queue is full or gone,
    /// which the caller treats as "disconnect this client".
    pub fn send(&self, msg: Message) -> bool {
        self.send_raw(msg.to_wire())
    }

    pub fn send_raw(&self, line: String) -> bool {
        match self.out.try_send(line) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!(conn = self.id, "client is too far behind; dropping it");
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    /// A numeric reply from the server itself.
    pub fn numeric(&self, server_name: &str, code: &str, params: &[&str]) -> bool {
        let mut all: Vec<String> = vec![self.display_nick().to_string()];
        all.extend(params.iter().map(|s| s.to_string()));
        let msg = Message::with_params(code, all).prefix(server_name);
        self.send(msg)
    }

    /// A NOTICE from the server (`-` is the conventional source for these).
    pub fn notice(&self, server_name: &str, text: &str) -> bool {
        self.send(
            Message::with_params(
                "NOTICE",
                [self.display_nick().to_string(), text.to_string()],
            )
            .prefix(server_name),
        )
    }
}

/// Split a TCP stream and spawn the writer task. Returns the reader and the
/// queue the reader (and the rest of the gateway) writes into.
pub fn spawn_writer(
    mut write: tokio::net::tcp::OwnedWriteHalf,
) -> (mpsc::Sender<String>, JoinHandle<()>) {
    let (tx, mut rx) = mpsc::channel::<String>(WRITE_QUEUE);
    let handle = tokio::spawn(async move {
        while let Some(line) = rx.recv().await {
            if write.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            if write.flush().await.is_err() {
                break;
            }
        }
        let _ = write.shutdown().await;
    });
    (tx, handle)
}

pub struct Connection {
    reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
}

impl Connection {
    pub fn new(stream: TcpStream) -> (Self, tokio::net::tcp::OwnedWriteHalf) {
        let (read, write) = stream.into_split();
        (
            Self {
                reader: BufReader::new(read),
            },
            write,
        )
    }

    /// The next line from the client, with the size limit enforced before the
    /// line is parsed. `None` means the client closed cleanly.
    pub async fn next_line(&mut self, buf: &mut Vec<u8>) -> Result<Option<String>> {
        buf.clear();
        loop {
            let n = self
                .reader
                .read_until(b'\n', buf)
                .await
                .map_err(|e| anyhow!("read error: {e}"))?;
            if n == 0 {
                return Ok(None);
            }
            if buf.len() > MAX_INBOUND_BYTES {
                return Err(anyhow!(
                    "input line of {} bytes exceeds the {MAX_INBOUND_BYTES}-byte limit",
                    buf.len()
                ));
            }
            if !buf.ends_with(b"\n") {
                // Partial line at EOF: treat as closed.
                return Ok(None);
            }
            let line = String::from_utf8_lossy(buf).to_string();
            if line.trim_matches(['\r', '\n', ' ']).is_empty() {
                continue;
            }
            return Ok(Some(line.trim_end_matches(['\r', '\n']).to_string()));
        }
    }
}

/// Decode a SASL PLAIN payload: `authzid \0 authcid \0 password`, base64'd.
/// Returns (authcid, password) — the authcid is ignored by the gateway, which
/// identifies the caller by the token alone.
pub fn decode_sasl_plain(payload: &str) -> Result<(String, String)> {
    if payload == "+" {
        return Err(anyhow!("empty SASL payload"));
    }
    let raw = base64::engine::general_purpose::STANDARD
        .decode(payload.trim())
        .map_err(|e| anyhow!("SASL payload is not valid base64: {e}"))?;
    let text = String::from_utf8_lossy(&raw);
    let parts: Vec<&str> = text.split('\0').collect();
    if parts.len() < 3 {
        return Err(anyhow!(
            "SASL PLAIN payload must be authzid\\0authcid\\0password"
        ));
    }
    Ok((parts[1].to_string(), parts[2].to_string()))
}

/// Encode a SASL PLAIN payload. Used by the test client and by `doctor`.
pub fn encode_sasl_plain(authcid: &str, password: &str) -> String {
    let raw = format!("\0{authcid}\0{password}");
    base64::engine::general_purpose::STANDARD.encode(raw)
}

/// The registration burst: 001–005, then the MOTD.
pub fn welcome_lines(cfg: &crate::config::ServerConfig, nick: &str, user: &str) -> Vec<Message> {
    let server = cfg.name.as_str();
    let mut out = Vec::new();
    out.push(
        Message::with_params(
            numeric::RPL_WELCOME,
            [
                nick.to_string(),
                format!(
                    "Welcome to the River IRC gateway, {nick}. River rooms appear here as channels."
                ),
            ],
        )
        .prefix(server),
    );
    out.push(
        Message::with_params(
            numeric::RPL_YOURHOST,
            [
                nick.to_string(),
                format!("Your host is {server}, running the river-irc-gateway"),
            ],
        )
        .prefix(server),
    );
    out.push(
        Message::with_params(
            numeric::RPL_CREATED,
            [
                nick.to_string(),
                "This server bridges River on Freenet".to_string(),
            ],
        )
        .prefix(server),
    );
    out.push(
        Message::with_params(
            numeric::RPL_MYINFO,
            [
                nick.to_string(),
                server.to_string(),
                env!("CARGO_PKG_VERSION").to_string(),
                "io".to_string(),
                "nt".to_string(),
            ],
        )
        .prefix(server),
    );
    let isupport = format!(
        "CHANTYPES=# CHANNELLEN=32 NICKLEN=30 TOPICLEN=300 KICKLEN=300 AWAYLEN=200 \
         CASEMAPPING=rfc1459 NETWORK={} UTF8ONLY ELIST=CMNTU SAFELIST",
        cfg.network
    );
    out.push(
        Message::with_params(
            numeric::RPL_ISUPPORT,
            [
                nick.to_string(),
                isupport,
                "are supported by this server".to_string(),
            ],
        )
        .prefix(server),
    );
    out.push(
        Message::with_params(
            numeric::RPL_MOTDSTART,
            [nick.to_string(), format!("- {server} Message of the day -")],
        )
        .prefix(server),
    );
    for line in &cfg.motd {
        out.push(
            Message::with_params(numeric::RPL_MOTD, [nick.to_string(), format!("- {line}")])
                .prefix(server),
        );
    }
    out.push(
        Message::with_params(
            numeric::RPL_ENDOFMOTD,
            [nick.to_string(), "End of /MOTD".to_string()],
        )
        .prefix(server),
    );
    let _ = user;
    out
}

pub use protocol::SUPPORTED_CAPS;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sasl_plain_round_trips() {
        let encoded = encode_sasl_plain("sam", "rirc_deadbeef");
        let (user, password) = decode_sasl_plain(&encoded).unwrap();
        assert_eq!(user, "sam");
        assert_eq!(password, "rirc_deadbeef");
    }

    #[test]
    fn sasl_rejects_junk() {
        assert!(decode_sasl_plain("not base64 at all !!!").is_err());
        assert!(decode_sasl_plain("+").is_err());
        // Valid base64, wrong shape (no NUL separators).
        let bad = base64::engine::general_purpose::STANDARD.encode("userpass");
        assert!(decode_sasl_plain(&bad).is_err());
    }

    #[test]
    fn welcome_burst_has_the_expected_numerics() {
        let mut cfg = crate::config::ServerConfig {
            motd: vec!["hello".to_string()],
            ..Default::default()
        };
        let lines: Vec<String> = welcome_lines(&cfg, "sam", "sam")
            .iter()
            .map(|m| m.to_wire())
            .collect();
        assert!(lines[0].contains(" 001 sam "));
        assert!(lines[1].contains(" 002 sam "));
        assert!(lines[2].contains(" 003 sam "));
        assert!(lines[3].contains(" 004 sam "));
        assert!(lines[4].contains(" 005 sam "));
        assert!(lines[4].contains("NETWORK=River"));
        assert!(lines[5].contains(" 375 sam "));
        assert!(lines[6].contains(" 372 sam "));
        assert!(lines[7].contains(" 376 sam "));
    }
}
