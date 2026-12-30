//! The IRC server: listener, client registry, command dispatch, and the
//! River→IRC fan-out.
//!
//! One task owns the registry ([`Registry`]) behind an async mutex. Commands
//! arrive from two directions: client sockets (parsed lines) and the bridge
//! (River events to render). Both funnel through the same state, so a JOIN
//! from a client and a JOIN from River cannot interleave into an inconsistent
//! member list.
//!
//! The bridge publishes its view of River (rooms, members, IRC-safe nicknames)
//! into a shared [`Catalog`] which is read synchronously here. Nothing on this
//! side ever blocks on a River round trip except `PRIVMSG`, whose result the
//! sender needs.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::{Duration, Instant, SystemTime};

use anyhow::Result;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch, Mutex};
use tokio::task::JoinHandle;

use crate::auth::TokenStore;
use crate::bridge::{BridgeRequest, Catalog, RoomChange, SendOutcome};
use crate::config::Config;
use crate::irc::client::{decode_sasl_plain, spawn_writer, ConnId, SaslState, Session};
use crate::irc::protocol::{self, numeric, split_for_irc, Message, SASL_MECHS, SUPPORTED_CAPS};

/// How often the housekeeping pass runs (idle pings, timeouts).
const TICK: Duration = Duration::from_secs(5);

/// The first of `names` that a message carries a tag for, under any of them.
///
/// Clients disagree about the spelling of the same meaning — the IRCv3 `reply`
/// tag is final as `+reply` while the clients in the wild send `+draft/reply` —
/// so input is read under every name and output sent under the ones the client
/// is most likely to understand.
fn first_tag<'a>(msg: &'a Message, names: &[&str]) -> Option<&'a str> {
    names.iter().find_map(|name| msg.get_tag(name))
}

/// A room being added or removed, as the control channel would say it.
///
/// One line per sentence: a NOTICE carries one line, and the bridge's refusals
/// are paragraphs of guidance (what an invitation-only room needs, what a PART
/// could have named) rather than single lines.
fn room_change_lines(change: &RoomChange) -> Vec<String> {
    fn paragraphs(text: &str) -> Vec<String> {
        text.lines()
            .map(|line| line.trim())
            .filter(|line| !line.is_empty())
            .map(|line| line.to_string())
            .collect()
    }

    match change {
        RoomChange::Added {
            channel,
            room,
            room_name,
            already,
            note,
        } => {
            let name = room_name.clone().unwrap_or_else(|| room.clone());
            let mut lines = if *already {
                vec![format!(
                    "Already in River room \"{name}\" ({room}); it is {channel}."
                )]
            } else {
                vec![format!(
                    "Joined River room \"{name}\" ({room}) and saved it in the config, so it \
                     survives a restart."
                )]
            };
            if !*already {
                lines.push(format!("It is {channel} now."));
            }
            if let Some(note) = note {
                lines.extend(paragraphs(note));
            }
            lines
        }
        RoomChange::Removed {
            channel,
            room,
            channel_gone,
            note,
        } => {
            let mut lines = vec![format!(
                "Left River room {room} and removed it from the config."
            )];
            lines.push(if *channel_gone {
                format!("{channel} is gone: no other persona is in that room.")
            } else {
                format!("{channel} stays: another persona is still in that room.")
            });
            if let Some(note) = note {
                lines.extend(paragraphs(note));
            }
            lines
        }
        RoomChange::Refused { reason } => paragraphs(reason),
    }
}

/// What a control-channel `JOIN` names: the room, the River nickname to join
/// under, and a channel name to present it as, in any order — a `#name` is the
/// channel, the first bare word is the room, the second is the nickname.
fn parse_join_args(args: &[&str]) -> (Option<String>, Option<String>, Option<String>) {
    let (mut room, mut nickname, mut channel) = (None, None, None);
    for token in args {
        if token.starts_with('#') && channel.is_none() {
            channel = Some(token.to_string());
        } else if room.is_none() {
            room = Some(token.to_string());
        } else if nickname.is_none() {
            nickname = Some(token.to_string());
        }
    }
    (room, nickname, channel)
}

/// A nickname/host pair for something that happened in River. River members
/// are not IRC clients, so their `nick!user@host` is synthesized.
#[derive(Debug, Clone)]
pub struct NickSpec {
    pub nick: String,
    pub user: String,
    pub host: String,
}

impl NickSpec {
    pub fn new(nick: impl Into<String>, user: impl Into<String>, host: impl Into<String>) -> Self {
        Self {
            nick: nick.into(),
            user: user.into(),
            host: host.into(),
        }
    }

    pub fn prefix(&self) -> String {
        format!("{}!{}@{}", self.nick, self.user, self.host)
    }
}

/// Everything the bridge asks the IRC side to do.
#[derive(Debug, Clone)]
pub enum BridgeCommand {
    /// A message from a River member.
    RiverMessage {
        channel: String,
        from: NickSpec,
        text: String,
        time: Option<String>,
        msgid: Option<String>,
        reply_to: Option<String>,
        /// Connections that already saw this message — every session of the
        /// persona whose client sent it, because all of them got the immediate
        /// echo — and so must not see the River copy as well.
        skip_conns: HashSet<ConnId>,
    },
    /// An out-of-band notice in a channel: a ban, a rename, a room change.
    RiverEvent {
        channel: String,
        from: Option<NickSpec>,
        text: String,
    },
    /// A message was edited in River: `text` replaces `target`'s body.
    ///
    /// Clients that negotiated `message-tags` get the IRCv3 form — a `PRIVMSG`
    /// carrying `+draft/edit=<target>` — and everyone else gets `notice`, the
    /// readable line, because the tag form is invisible without the capability
    /// and a plain second `PRIVMSG` would read as a repeat rather than a
    /// correction.
    RiverEdit {
        channel: String,
        from: NickSpec,
        target: String,
        text: String,
        time: Option<String>,
        notice: Option<String>,
    },
    /// A message was deleted in River.
    ///
    /// Clients that negotiated `draft/message-redaction` get `REDACT`, which is
    /// what the capability is for, and everyone else gets `notice`.
    RiverRedact {
        channel: String,
        from: NickSpec,
        target: String,
        reason: String,
        notice: Option<String>,
    },
    /// One member's reaction to one message: a `TAGMSG` carrying
    /// `+draft/react` (or `+draft/unreact`) and the `+draft/reply` it acts on,
    /// for clients that negotiated `message-tags`.
    RiverReaction {
        channel: String,
        from: NickSpec,
        target: String,
        emoji: String,
        remove: bool,
        /// The readable one-line summary, sent to clients that cannot render
        /// the tag form (and to everyone when `ircv3_fallback_notices` is on).
        notice: Option<String>,
    },
    RiverJoin {
        channel: String,
        who: NickSpec,
    },
    RiverPart {
        channel: String,
        who: NickSpec,
        reason: String,
    },
    RiverNick {
        channel: String,
        who: NickSpec,
        old_nick: String,
    },
    RiverTopic {
        channel: String,
        topic: String,
    },
    /// A notice in the control channel, from the `river` bot.
    ControlNotice {
        text: String,
    },
}

/// How the bridge is reached from here.
pub struct ServerHandle {
    tx: mpsc::Sender<BridgeCommand>,
}

impl ServerHandle {
    pub fn new(tx: mpsc::Sender<BridgeCommand>) -> Self {
        Self { tx }
    }

    /// Push a command at the IRC side. Never blocks: the bridge must not be
    /// stalled by a slow IRC client, and dropping an event is better than
    /// backing up the River stream.
    pub fn try_send(&self, cmd: BridgeCommand) {
        if let Err(e) = self.tx.try_send(cmd) {
            tracing::warn!("dropping IRC update (queue full or closed): {e}");
        }
    }

    pub async fn send(&self, cmd: BridgeCommand) {
        let _ = self.tx.send(cmd).await;
    }
}

struct Channel {
    /// Display form of the name.
    name: String,
    topic: String,
    room: Option<String>,
    members: HashSet<ConnId>,
}

#[derive(Default)]
struct Registry {
    clients: HashMap<ConnId, Session>,
    /// lower(nick) -> connection
    nicks: HashMap<String, ConnId>,
    channels: HashMap<String, Channel>,
    next_id: ConnId,
}

impl Registry {
    fn conn_by_nick(&self, nick: &str) -> Option<ConnId> {
        self.nicks.get(&protocol::irc_lower(nick)).copied()
    }

    fn clients_in(&self, channel_lower: &str) -> Vec<ConnId> {
        match self.channels.get(channel_lower) {
            Some(chan) => chan.members.iter().copied().collect(),
            None => Vec::new(),
        }
    }

    fn nicks_in(&self, channel_lower: &str) -> Vec<String> {
        let mut out: Vec<String> = self
            .clients_in(channel_lower)
            .iter()
            .filter_map(|id| self.clients.get(id).map(|c| c.display_nick().to_string()))
            .collect();
        out.sort();
        out.dedup();
        out
    }
}

pub struct Server {
    cfg: Arc<Config>,
    catalog: Arc<RwLock<Catalog>>,
    bridge: mpsc::Sender<BridgeRequest>,
    tokens: Arc<RwLock<TokenStore>>,
    /// The token store on disk, so a token minted or revoked by the CLI while
    /// this process is up is noticed instead of being refused until a restart.
    tokens_path: PathBuf,
    /// The store file's timestamp when we last read it.
    tokens_stamp: StdMutex<Option<SystemTime>>,
    reg: Mutex<Registry>,
    handle: Arc<ServerHandle>,
}

impl Server {
    pub fn new(
        cfg: Arc<Config>,
        catalog: Arc<RwLock<Catalog>>,
        bridge: mpsc::Sender<BridgeRequest>,
        tokens: Arc<RwLock<TokenStore>>,
        command_tx: mpsc::Sender<BridgeCommand>,
    ) -> Self {
        let tokens_path = cfg.token_store_path();
        Self {
            cfg,
            catalog,
            bridge,
            tokens,
            tokens_path,
            tokens_stamp: StdMutex::new(None),
            reg: Mutex::new(Registry::default()),
            handle: Arc::new(ServerHandle::new(command_tx)),
        }
    }

    fn token_stamp(&self) -> Option<SystemTime> {
        std::fs::metadata(&self.tokens_path)
            .ok()
            .and_then(|m| m.modified().ok())
    }

    fn remember_token_stamp(&self) {
        let stamp = self.token_stamp();
        *self.tokens_stamp.lock().unwrap_or_else(|e| e.into_inner()) = stamp;
    }

    /// Re-read the token store if its file changed since we last looked. One
    /// `stat` per authentication attempt, and an auth attempt happens once per
    /// connection — cheap enough that there is no reason to cache harder.
    fn refresh_tokens(&self) {
        let stamp = self.token_stamp();
        let unchanged = {
            let guard = self.tokens_stamp.lock().unwrap_or_else(|e| e.into_inner());
            *guard == stamp
        };
        if unchanged {
            return;
        }
        match TokenStore::load(&self.tokens_path) {
            Ok(store) => {
                let count = store.tokens.len();
                *self.tokens.write().unwrap_or_else(|e| e.into_inner()) = store;
                // Store the stamp taken *before* the read: if someone wrote the
                // file while we were parsing it, the stamp stays older than the
                // file and the next attempt reads it again.
                *self.tokens_stamp.lock().unwrap_or_else(|e| e.into_inner()) = stamp;
                tracing::debug!("re-read the token store ({count} token(s))");
            }
            Err(e) => tracing::warn!("could not re-read the token store: {e}"),
        }
    }

    /// A handle the bridge uses to push room events into IRC.
    pub fn handle(&self) -> Arc<ServerHandle> {
        self.handle.clone()
    }

    /// Bind and serve until `shutdown` fires.
    pub async fn run(
        self: Arc<Self>,
        mut commands: mpsc::Receiver<BridgeCommand>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let listener = TcpListener::bind(&self.cfg.server.bind)
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "cannot listen on {}: {e} (is another IRC server using that port?)",
                    self.cfg.server.bind
                )
            })?;
        tracing::info!(
            "river-irc-gateway listening on {} (network {}), {} persona(s) configured",
            self.cfg.server.bind,
            self.cfg.server.network,
            self.cfg.personas.len()
        );

        let mut tasks: Vec<JoinHandle<()>> = Vec::new();

        // Command (River -> IRC) loop.
        {
            let server = self.clone();
            let mut own_shutdown = shutdown.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = own_shutdown.changed() => {
                            if *own_shutdown.borrow() { break; }
                        }
                        cmd = commands.recv() => {
                            match cmd {
                                Some(cmd) => server.handle_command(cmd).await,
                                None => break,
                            }
                        }
                    }
                }
            }));
        }

        // Housekeeping loop: pings and idle timeouts.
        {
            let server = self.clone();
            let mut house_shutdown = shutdown.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = house_shutdown.changed() => { if *house_shutdown.borrow() { break; } }
                        _ = tokio::time::sleep(TICK) => server.housekeeping().await,
                    }
                }
            }));
        }

        // Accept loop.
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { break; }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer)) => {
                            let server = self.clone();
                            tasks.push(tokio::spawn(async move {
                                if let Err(e) = server.serve_client(stream, peer).await {
                                    tracing::debug!("client {peer} ended: {e}");
                                }
                            }));
                        }
                        Err(e) => {
                            tracing::warn!("accept failed: {e}");
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                    }
                }
            }
        }

        tracing::info!("shutting down; disconnecting clients");
        self.disconnect_all("Server shutting down").await;
        for t in tasks {
            t.abort();
        }
        Ok(())
    }

    async fn disconnect_all(&self, reason: &str) {
        let ids: Vec<ConnId> = {
            let reg = self.reg.lock().await;
            reg.clients.keys().copied().collect()
        };
        for id in ids {
            self.quit(id, reason).await;
        }
    }

    // ---- connection lifecycle -------------------------------------------

    async fn serve_client(
        self: Arc<Self>,
        stream: tokio::net::TcpStream,
        peer: std::net::SocketAddr,
    ) -> Result<()> {
        stream.set_nodelay(true).ok();
        tracing::debug!(conn = %peer, "connection accepted");
        let id = {
            let mut reg = self.reg.lock().await;
            if reg.clients.len() >= self.cfg.server.max_clients {
                drop(reg);
                return Err(anyhow::anyhow!(
                    "connection limit reached ({})",
                    self.cfg.server.max_clients
                ));
            }
            reg.next_id += 1;
            reg.next_id
        };
        tracing::debug!(conn = id, "connection registered in the map");
        let (mut conn, write) = crate::irc::client::Connection::new(stream);
        let (tx, writer) = spawn_writer(write);
        let session = Session::new(id, peer.to_string(), tx);
        {
            let mut reg = self.reg.lock().await;
            reg.clients.insert(id, session);
        }

        let mut buf: Vec<u8> = Vec::with_capacity(512);
        loop {
            let line = match conn.next_line(&mut buf).await {
                Ok(Some(line)) => line,
                Ok(None) => break,
                Err(e) => {
                    tracing::debug!(conn = id, "read failed: {e}");
                    self.quit(id, "Read error").await;
                    break;
                }
            };
            let msg = match protocol::parse(&line) {
                Ok(msg) => msg,
                Err(e) => {
                    tracing::debug!(conn = id, "unparseable line: {e}");
                    continue;
                }
            };
            if msg.cmd() != "PONG" {
                tracing::debug!(conn = id, cmd = %msg.cmd(), "line dispatched");
            }
            if let Err(e) = self.dispatch(id, msg).await {
                tracing::debug!(conn = id, "dispatch error: {e}");
                self.raw_notice(id, "river", &format!("Error: {e}")).await;
            }
            if self.is_closing(id).await {
                break;
            }
        }

        self.on_disconnect(id).await;
        drop(writer);
        Ok(())
    }

    async fn is_closing(&self, id: ConnId) -> bool {
        let reg = self.reg.lock().await;
        reg.clients.get(&id).map(|c| c.closing).unwrap_or(true)
    }

    /// Send one raw line to a connection.
    ///
    /// A client whose write queue has closed is *not* removed here: doing so
    /// would make this method recursive (`quit` → `broadcast` → `raw_send` →
    /// `quit`), and the read loop already cleans up when the socket closes,
    /// which happens as soon as the writer task stops.
    async fn raw_send(&self, id: ConnId, msg: Message) {
        let reg = self.reg.lock().await;
        match reg.clients.get(&id) {
            Some(client) => {
                if !client.send(msg) {
                    // The queue being closed means the writer task is gone, so
                    // the socket is dead and the read loop will clean up. A full
                    // queue is a client this far behind; both are reported, not
                    // silently swallowed.
                    tracing::warn!(
                        conn = id,
                        "dropping an outbound line: the client's write queue is full or gone"
                    );
                }
            }
            None => {
                tracing::debug!(conn = id, "dropping an outbound line: no such connection");
            }
        }
    }

    async fn raw_notice(&self, id: ConnId, from: &str, text: &str) {
        let server_name = self.cfg.server.name.clone();
        let nick = {
            let reg = self.reg.lock().await;
            match reg.clients.get(&id) {
                Some(c) => c.display_nick().to_string(),
                None => return,
            }
        };
        let _ = server_name;
        self.raw_send(
            id,
            Message::with_params("NOTICE", [nick, text.to_string()]).prefix(from),
        )
        .await;
    }

    async fn numeric_to(&self, id: ConnId, code: &str, params: &[&str]) {
        let (server_name, packets) = {
            let reg = self.reg.lock().await;
            match reg.clients.get(&id) {
                Some(client) => {
                    let mut all: Vec<String> = vec![client.display_nick().to_string()];
                    all.extend(params.iter().map(|s| s.to_string()));
                    (
                        self.cfg.server.name.clone(),
                        Some(Message::with_params(code, all).prefix(self.cfg.server.name.clone())),
                    )
                }
                None => (self.cfg.server.name.clone(), None),
            }
        };
        let _ = server_name;
        if let Some(msg) = packets {
            self.raw_send(id, msg).await;
        }
    }

    /// Disconnect a client: broadcast QUIT, drop it, clean up empty channels.
    async fn quit(&self, id: ConnId, reason: &str) {
        let (session, channels) = {
            let mut reg = self.reg.lock().await;
            let Some(session) = reg.clients.remove(&id) else {
                return;
            };
            if let Some(nick) = &session.nick {
                reg.nicks.remove(&protocol::irc_lower(nick));
            }
            let mut channels = Vec::new();
            for (name, chan) in reg.channels.iter_mut() {
                if chan.members.remove(&id) {
                    channels.push(name.clone());
                }
            }
            reg.channels.retain(|_, c| !c.members.is_empty());
            (session, channels)
        };

        let quit = Message::with_params("QUIT", [reason.to_string()]).prefix(session.prefix());
        for chan in channels {
            self.broadcast(&chan, quit.clone(), Some(id)).await;
        }
        tracing::debug!(
            conn = id,
            nick = session.display_nick(),
            "disconnected: {reason}"
        );
    }

    async fn on_disconnect(&self, id: ConnId) {
        let persona = {
            let reg = self.reg.lock().await;
            reg.clients.get(&id).and_then(|c| c.persona.clone())
        };
        self.quit(id, "Client quit").await;
        if let Some(persona) = persona {
            let (tx, rx) = oneshot::channel();
            if self
                .bridge
                .send(BridgeRequest::DetachPersona {
                    persona,
                    conn: id,
                    reply: tx,
                })
                .await
                .is_ok()
            {
                let _ = rx.await;
            }
        }
    }

    /// Send a message to every member of a channel.
    async fn broadcast(&self, channel_lower: &str, msg: Message, except: Option<ConnId>) {
        let targets = {
            let reg = self.reg.lock().await;
            reg.clients_in(channel_lower)
        };
        for id in targets {
            if Some(id) == except {
                continue;
            }
            self.raw_send(id, msg.clone()).await;
        }
    }

    /// Send `msg` to each connection, skipping the ones in `skip`.
    async fn send_to_many(&self, ids: &[ConnId], skip: &HashSet<ConnId>, msg: &Message) {
        for id in ids {
            if skip.contains(id) {
                continue;
            }
            self.raw_send(*id, msg.clone()).await;
        }
    }

    /// The members of a channel, split into those that negotiated every one of
    /// `caps` and those that did not.
    ///
    /// Every IRCv3 tag and command below is only legal for a client that asked
    /// for it: a `TAGMSG` or a `REDACT` sent to a client that never negotiated
    /// the capability is at best ignored and at worst a protocol error, so the
    /// two groups are rendered differently.
    async fn members_with_caps(
        &self,
        channel_lower: &str,
        caps: &[&str],
    ) -> (Vec<ConnId>, Vec<ConnId>) {
        let reg = self.reg.lock().await;
        let mut with = Vec::new();
        let mut without = Vec::new();
        for id in reg.clients_in(channel_lower) {
            match reg.clients.get(&id) {
                Some(client) if caps.iter().all(|cap| client.has_cap(cap)) => with.push(id),
                _ => without.push(id),
            }
        }
        (with, without)
    }

    /// Who gets the readable fallback line for an event whose tag form went to
    /// `tagged`: always the members that cannot render the tag form, and all of
    /// them when `ircv3_fallback_notices` is on.
    fn notice_targets(&self, tagged: &[ConnId], untagged: &[ConnId]) -> Vec<ConnId> {
        if self.cfg.server.ircv3_fallback_notices {
            tagged
                .iter()
                .chain(untagged.iter())
                .copied()
                .collect::<Vec<ConnId>>()
        } else {
            untagged.to_vec()
        }
    }

    /// A readable `NOTICE` in a channel, for clients that cannot render the
    /// IRCv3 form of an event.
    async fn fallback_notice(&self, channel: &str, notice: Option<&String>, targets: &[ConnId]) {
        let Some(notice) = notice else {
            return;
        };
        if targets.is_empty() {
            return;
        }
        let prefix = self.cfg.server.name.clone();
        for part in split_for_irc(notice, self.cfg.server.line_split_bytes) {
            let msg =
                Message::with_params("NOTICE", [channel.to_string(), part]).prefix(prefix.clone());
            self.send_to_many(targets, &HashSet::new(), &msg).await;
        }
    }

    // ---- River -> IRC ----------------------------------------------------

    async fn handle_command(&self, cmd: BridgeCommand) {
        match cmd {
            BridgeCommand::RiverMessage {
                channel,
                from,
                text,
                time,
                msgid,
                reply_to,
                skip_conns,
            } => {
                let lower = protocol::irc_lower(&channel);
                let skip: HashSet<ConnId> = skip_conns;
                // Tags are only legal for a client that negotiated
                // `message-tags`, so the line is built twice: with the tags the
                // replies and reactions below refer to, and plain for everyone
                // else.
                let (tagged, plain) = self.members_with_caps(&lower, &["message-tags"]).await;
                tracing::debug!(
                    channel = %channel,
                    tagged = ?tagged,
                    plain = ?plain,
                    skip = ?skip,
                    "relaying a River message"
                );
                for part in split_for_irc(&text, self.cfg.server.line_split_bytes) {
                    let base = Message::with_params("PRIVMSG", [channel.clone(), part.clone()])
                        .prefix(from.prefix());
                    let mut with_tags = base.clone();
                    if let Some(t) = &time {
                        with_tags = with_tags.tag("time", t.clone());
                    }
                    if let Some(id) = &msgid {
                        with_tags = with_tags.tag("msgid", id.clone());
                    }
                    if let Some(r) = &reply_to {
                        // Both names for the reply tag: the IRCv3 one is final,
                        // and the clients in the wild were written against the
                        // draft name. A client ignores the one it does not know.
                        with_tags = with_tags
                            .tag(protocol::TAG_DRAFT_REPLY, r.clone())
                            .tag(protocol::TAG_REPLY, r.clone());
                    }
                    self.send_to_many(&tagged, &skip, &with_tags).await;
                    self.send_to_many(&plain, &skip, &base).await;
                }
            }
            BridgeCommand::RiverEvent {
                channel,
                from,
                text,
            } => {
                let lower = protocol::irc_lower(&channel);
                for part in split_for_irc(&text, self.cfg.server.line_split_bytes) {
                    let prefix = from
                        .as_ref()
                        .map(|f| f.prefix())
                        .unwrap_or_else(|| self.cfg.server.name.clone());
                    let msg =
                        Message::with_params("NOTICE", [channel.clone(), part]).prefix(prefix);
                    self.broadcast(&lower, msg, None).await;
                }
            }
            BridgeCommand::RiverEdit {
                channel,
                from,
                target,
                text,
                time,
                notice,
            } => {
                let lower = protocol::irc_lower(&channel);
                let (tagged, plain) = self.members_with_caps(&lower, &["message-tags"]).await;
                for part in split_for_irc(&text, self.cfg.server.line_split_bytes) {
                    let mut msg = Message::with_params("PRIVMSG", [channel.clone(), part])
                        .prefix(from.prefix())
                        .tag(protocol::TAG_DRAFT_EDIT, target.clone());
                    if let Some(t) = &time {
                        msg = msg.tag("time", t.clone());
                    }
                    self.send_to_many(&tagged, &HashSet::new(), &msg).await;
                }
                let targets = self.notice_targets(&tagged, &plain);
                self.fallback_notice(&channel, notice.as_ref(), &targets)
                    .await;
            }
            BridgeCommand::RiverRedact {
                channel,
                from,
                target,
                reason,
                notice,
            } => {
                let lower = protocol::irc_lower(&channel);
                // Redaction is its own capability on top of `message-tags`: the
                // spec says a `REDACT` must not be forwarded to a client that
                // did not negotiate it.
                let (tagged, plain) = self
                    .members_with_caps(&lower, &["message-tags", "draft/message-redaction"])
                    .await;
                let msg = Message::with_params(
                    "REDACT",
                    [channel.clone(), target.clone(), reason.clone()],
                )
                .prefix(from.prefix())
                .tag("time", crate::auth::now_iso8601());
                self.send_to_many(&tagged, &HashSet::new(), &msg).await;
                let targets = self.notice_targets(&tagged, &plain);
                self.fallback_notice(&channel, notice.as_ref(), &targets)
                    .await;
            }
            BridgeCommand::RiverReaction {
                channel,
                from,
                target,
                emoji,
                remove,
                notice,
            } => {
                let lower = protocol::irc_lower(&channel);
                let (tagged, plain) = self.members_with_caps(&lower, &["message-tags"]).await;
                // The spec's own examples carry the reaction and the
                // `+draft/reply` naming the message it acts on, and nothing
                // else: a `TAGMSG` is deliberately bodiless, so a client that
                // does not render it shows nothing at all. That is why the
                // readable line below exists.
                let msg = Message::with_params("TAGMSG", [channel.clone()])
                    .prefix(from.prefix())
                    .tag("time", crate::auth::now_iso8601())
                    .tag(protocol::TAG_DRAFT_REPLY, target.clone())
                    .tag(
                        if remove {
                            protocol::TAG_DRAFT_UNREACT
                        } else {
                            protocol::TAG_DRAFT_REACT
                        },
                        emoji.clone(),
                    );
                self.send_to_many(&tagged, &HashSet::new(), &msg).await;
                let targets = self.notice_targets(&tagged, &plain);
                self.fallback_notice(&channel, notice.as_ref(), &targets)
                    .await;
            }
            BridgeCommand::RiverJoin { channel, who } => {
                let lower = protocol::irc_lower(&channel);
                let msg = Message::with_params("JOIN", [channel.clone()]).prefix(who.prefix());
                self.broadcast(&lower, msg, None).await;
            }
            BridgeCommand::RiverPart {
                channel,
                who,
                reason,
            } => {
                let lower = protocol::irc_lower(&channel);
                let msg =
                    Message::with_params("PART", [channel.clone(), reason]).prefix(who.prefix());
                self.broadcast(&lower, msg, None).await;
            }
            BridgeCommand::RiverNick {
                channel,
                who,
                old_nick,
            } => {
                let lower = protocol::irc_lower(&channel);
                let mut old = who.clone();
                old.nick = old_nick;
                let msg = Message::with_params("NICK", [who.nick.clone()]).prefix(old.prefix());
                self.broadcast(&lower, msg, None).await;
            }
            BridgeCommand::RiverTopic { channel, topic } => {
                let lower = protocol::irc_lower(&channel);
                {
                    let mut reg = self.reg.lock().await;
                    if let Some(chan) = reg.channels.get_mut(&lower) {
                        chan.topic = topic.clone();
                    }
                }
                let msg = Message::with_params("TOPIC", [channel, topic])
                    .prefix(self.cfg.server.name.clone());
                self.broadcast(&lower, msg, None).await;
            }
            BridgeCommand::ControlNotice { text } => {
                let control = self.cfg.server.control_channel.clone();
                let lower = protocol::irc_lower(&control);
                for part in split_for_irc(&text, self.cfg.server.line_split_bytes) {
                    let msg = Message::with_params("NOTICE", [control.clone(), part])
                        .prefix("river!gateway@river.gateway");
                    self.broadcast(&lower, msg, None).await;
                }
            }
        }
    }

    // ---- dispatch --------------------------------------------------------

    async fn dispatch(&self, id: ConnId, msg: Message) -> Result<()> {
        let cmd = msg.cmd();
        // Pre-registration commands.
        match cmd.as_str() {
            "CAP" => return self.handle_cap(id, &msg).await,
            "AUTHENTICATE" => return self.handle_authenticate(id, &msg).await,
            "PASS" => {
                if self.is_registered(id).await {
                    return Ok(());
                }
                self.set_pass(id, msg.param(0).unwrap_or("")).await;
                return Ok(());
            }
            "NICK" => return self.handle_nick(id, &msg).await,
            "USER" => return self.handle_user(id, &msg).await,
            "QUIT" => {
                self.quit(id, msg.param(0).unwrap_or("Client quit")).await;
                return Ok(());
            }
            "PING" => {
                let token = msg.param(0).unwrap_or("").to_string();
                self.touch(id).await;
                self.raw_send(
                    id,
                    Message::with_params("PONG", [self.cfg.server.name.clone(), token]),
                )
                .await;
                return Ok(());
            }
            "PONG" => {
                self.touch(id).await;
                return Ok(());
            }
            _ => {}
        }

        if !self.is_registered(id).await {
            self.numeric_to(id, numeric::ERR_NOTREGISTERED, &["You have not registered"])
                .await;
            return Ok(());
        }

        match cmd.as_str() {
            "JOIN" => self.handle_join(id, &msg).await,
            "PART" => self.handle_part(id, &msg).await,
            "PRIVMSG" => self.handle_privmsg(id, &msg).await,
            "NOTICE" => Ok(()), // clients do not get to send notices here
            "TOPIC" => self.handle_topic(id, &msg).await,
            "NAMES" => self.handle_names(id, &msg).await,
            "LIST" => self.handle_list(id).await,
            "WHO" => self.handle_who(id, &msg).await,
            "WHOIS" => self.handle_whois(id, &msg).await,
            "MODE" => self.handle_mode(id, &msg).await,
            "MOTD" => {
                let burst = crate::irc::client::welcome_lines(
                    &self.cfg.server,
                    &self.nick_of(id).await,
                    "",
                );
                for m in burst.into_iter().filter(|m| {
                    let c = m.cmd();
                    c == numeric::RPL_MOTDSTART
                        || c == numeric::RPL_MOTD
                        || c == numeric::RPL_ENDOFMOTD
                }) {
                    self.raw_send(id, m).await;
                }
                Ok(())
            }
            "AWAY" => {
                if msg.param(0).is_some() {
                    self.numeric_to(
                        id,
                        numeric::RPL_NOWAWAY,
                        &["You have been marked as being away"],
                    )
                    .await;
                } else {
                    self.numeric_to(
                        id,
                        numeric::RPL_UNAWAY,
                        &["You are no longer marked as being away"],
                    )
                    .await;
                }
                Ok(())
            }
            "TAGMSG" => self.handle_tagmsg(id, &msg).await,
            "REDACT" => self.handle_redact(id, &msg).await,
            "VERSION" => {
                self.numeric_to(
                    id,
                    "351",
                    &[
                        env!("CARGO_PKG_VERSION"),
                        &self.cfg.server.name,
                        "river-irc-gateway",
                    ],
                )
                .await;
                Ok(())
            }
            "TIME" => {
                let now = crate::auth::now_iso8601();
                self.numeric_to(id, "391", &[&self.cfg.server.name, &now])
                    .await;
                Ok(())
            }
            "ISON" => {
                let wanted: Vec<String> = msg.params.clone();
                let online: Vec<String> = {
                    let reg = self.reg.lock().await;
                    wanted
                        .iter()
                        .filter(|n| reg.conn_by_nick(n).is_some())
                        .cloned()
                        .collect()
                };
                self.numeric_to(id, "303", &[&online.join(" ")]).await;
                Ok(())
            }
            "USERHOST" => {
                let replies: Vec<String> = {
                    let reg = self.reg.lock().await;
                    msg.params
                        .iter()
                        .filter_map(|n| {
                            reg.conn_by_nick(n).map(|cid| {
                                let c = &reg.clients[&cid];
                                format!(
                                    "{}={}+{}@{}",
                                    c.display_nick(),
                                    "",
                                    c.user(),
                                    "river.gateway"
                                )
                            })
                        })
                        .collect()
                };
                self.numeric_to(id, "302", &[&replies.join(" ")]).await;
                Ok(())
            }
            "WHOWAS" => Ok(()),
            other => {
                self.numeric_to(id, numeric::ERR_UNKNOWNCOMMAND, &[other, "Unknown command"])
                    .await;
                Ok(())
            }
        }
    }

    async fn nick_of(&self, id: ConnId) -> String {
        let reg = self.reg.lock().await;
        reg.clients
            .get(&id)
            .map(|c| c.display_nick().to_string())
            .unwrap_or_else(|| "*".to_string())
    }

    async fn is_registered(&self, id: ConnId) -> bool {
        let reg = self.reg.lock().await;
        reg.clients.get(&id).map(|c| c.registered).unwrap_or(false)
    }

    async fn set_pass(&self, id: ConnId, token: &str) {
        let mut reg = self.reg.lock().await;
        if let Some(c) = reg.clients.get_mut(&id) {
            c.pass = Some(token.to_string());
        }
    }

    async fn touch(&self, id: ConnId) {
        let mut reg = self.reg.lock().await;
        if let Some(c) = reg.clients.get_mut(&id) {
            c.touch();
        }
    }

    async fn handle_cap(&self, id: ConnId, msg: &Message) -> Result<()> {
        let sub = msg.param(0).unwrap_or("").to_ascii_uppercase();
        let nick = self.nick_of(id).await;
        let caps_available = SUPPORTED_CAPS
            .iter()
            .map(|c| {
                if *c == "sasl" {
                    format!("sasl={SASL_MECHS}")
                } else {
                    (*c).to_string()
                }
            })
            .collect::<Vec<_>>()
            .join(" ");
        match sub.as_str() {
            "LS" => {
                {
                    let mut reg = self.reg.lock().await;
                    if let Some(c) = reg.clients.get_mut(&id) {
                        c.cap_negotiating = true;
                    }
                }
                self.raw_send(
                    id,
                    Message::with_params("CAP", [nick.clone(), "LS".to_string(), caps_available])
                        .prefix(self.cfg.server.name.clone()),
                )
                .await;
            }
            "LIST" => {
                let granted: Vec<String> = {
                    let reg = self.reg.lock().await;
                    let mut v: Vec<String> = reg
                        .clients
                        .get(&id)
                        .map(|c| c.caps.iter().cloned().collect())
                        .unwrap_or_default();
                    v.sort();
                    v
                };
                self.raw_send(
                    id,
                    Message::with_params(
                        "CAP",
                        [nick.clone(), "LIST".to_string(), granted.join(" ")],
                    )
                    .prefix(self.cfg.server.name.clone()),
                )
                .await;
            }
            "REQ" => {
                let requested = msg.param(1).unwrap_or("");
                let (acked, rejected): (Vec<&str>, Vec<&str>) =
                    requested.split_whitespace().partition(|c| {
                        let base = c.split('=').next().unwrap_or(c);
                        SUPPORTED_CAPS.contains(&base)
                    });
                {
                    let mut reg = self.reg.lock().await;
                    if let Some(client) = reg.clients.get_mut(&id) {
                        for cap in &acked {
                            client.caps.insert((*cap).to_string());
                        }
                    }
                }
                let response = if rejected.is_empty() { "ACK" } else { "NAK" };
                let payload = if rejected.is_empty() {
                    requested.to_string()
                } else {
                    rejected.join(" ")
                };
                self.raw_send(
                    id,
                    Message::with_params("CAP", [nick.clone(), response.to_string(), payload])
                        .prefix(self.cfg.server.name.clone()),
                )
                .await;
            }
            "END" => {
                {
                    let mut reg = self.reg.lock().await;
                    if let Some(c) = reg.clients.get_mut(&id) {
                        c.cap_negotiating = false;
                    }
                }
                self.maybe_register(id).await?;
            }
            _ => {}
        }
        Ok(())
    }

    async fn handle_authenticate(&self, id: ConnId, msg: &Message) -> Result<()> {
        let payload = msg.param(0).unwrap_or("").to_string();
        let state = {
            let reg = self.reg.lock().await;
            reg.clients
                .get(&id)
                .map(|c| c.sasl.clone())
                .unwrap_or(SaslState::Idle)
        };
        match state {
            SaslState::Idle | SaslState::AwaitingMechanism => {
                if payload.eq_ignore_ascii_case("PLAIN") {
                    {
                        let mut reg = self.reg.lock().await;
                        if let Some(c) = reg.clients.get_mut(&id) {
                            c.sasl = SaslState::AwaitingPayload;
                        }
                    }
                    self.raw_send(id, Message::with_params("AUTHENTICATE", ["+"]))
                        .await;
                } else {
                    self.raw_send(id, Message::with_params("AUTHENTICATE", ["*"]))
                        .await;
                    self.numeric_to(
                        id,
                        numeric::ERR_SASLFAIL,
                        &["SASL authentication failed (only PLAIN is supported)"],
                    )
                    .await;
                    let mut reg = self.reg.lock().await;
                    if let Some(c) = reg.clients.get_mut(&id) {
                        c.sasl = SaslState::Idle;
                    }
                }
            }
            SaslState::AwaitingPayload => {
                if payload == "*" {
                    self.numeric_to(
                        id,
                        numeric::ERR_SASLABORTED,
                        &["SASL authentication aborted"],
                    )
                    .await;
                    let mut reg = self.reg.lock().await;
                    if let Some(c) = reg.clients.get_mut(&id) {
                        c.sasl = SaslState::Idle;
                    }
                    return Ok(());
                }
                match decode_sasl_plain(&payload) {
                    Ok((_user, token)) => {
                        let persona = self.resolve_persona(&token).await;
                        match persona {
                            Some(persona) => {
                                {
                                    let mut reg = self.reg.lock().await;
                                    if let Some(c) = reg.clients.get_mut(&id) {
                                        c.persona = Some(persona.clone());
                                        c.sasl = SaslState::Done;
                                    }
                                }
                                self.numeric_to(
                                    id,
                                    numeric::RPL_LOGGEDIN,
                                    &[
                                        id.to_string().as_str(),
                                        &format!("{persona}!@river.gateway"),
                                        &format!("You are now logged in as {persona}"),
                                    ],
                                )
                                .await;
                                self.numeric_to(
                                    id,
                                    numeric::RPL_SASLSUCCESS,
                                    &["SASL authentication successful"],
                                )
                                .await;
                                self.maybe_register(id).await?;
                            }
                            None => {
                                let mut reg = self.reg.lock().await;
                                if let Some(c) = reg.clients.get_mut(&id) {
                                    c.sasl = SaslState::Idle;
                                }
                                drop(reg);
                                self.numeric_to(
                                    id,
                                    numeric::ERR_SASLFAIL,
                                    &["SASL authentication failed (unknown or revoked token)"],
                                )
                                .await;
                            }
                        }
                    }
                    Err(e) => {
                        self.numeric_to(id, numeric::ERR_SASLFAIL, &[&format!("SASL failed: {e}")])
                            .await;
                    }
                }
            }
            SaslState::Done => {
                self.numeric_to(
                    id,
                    numeric::ERR_SASLALREADY,
                    &["You have already authenticated"],
                )
                .await;
            }
        }
        Ok(())
    }

    /// Check a session token against the store. Returns the persona name.
    async fn resolve_persona(&self, token: &str) -> Option<String> {
        self.refresh_tokens();
        // Lock order: tokens, then (later) registry. Never the other way round.
        let found = {
            let store = self.tokens.read().unwrap_or_else(|e| e.into_inner());
            store.verify(token)
        };
        let entry = found?;
        let persona = entry.persona.clone();
        if let Some(p) = self.cfg.persona(&persona) {
            if !p.enabled {
                tracing::warn!("token for disabled persona `{persona}` presented");
                return None;
            }
        } else {
            tracing::warn!("token names unknown persona `{persona}`");
            return None;
        }
        {
            let mut store = self.tokens.write().unwrap_or_else(|e| e.into_inner());
            store.touch(&entry.id);
            // Persist last-used, so `token list` still shows it after a restart.
            if let Err(e) = store.save(&self.tokens_path) {
                tracing::warn!("could not write the token store: {e}");
            }
        }
        // Our own save just moved the timestamp; note it so the next auth does
        // not re-read the file we already have in memory.
        self.remember_token_stamp();
        Some(persona)
    }

    async fn handle_nick(&self, id: ConnId, msg: &Message) -> Result<()> {
        let Some(requested) = msg.param(0) else {
            self.numeric_to(id, numeric::ERR_NONICKNAMEGIVEN, &["No nickname given"])
                .await;
            return Ok(());
        };
        if !crate::config::valid_irc_nick(requested) {
            self.numeric_to(
                id,
                numeric::ERR_ERRONEUSNICKNAME,
                &[requested, "Erroneous nickname"],
            )
            .await;
            return Ok(());
        }
        let lower = protocol::irc_lower(requested);
        let (old_nick, registered, is_ours) = {
            let reg = self.reg.lock().await;
            let Some(client) = reg.clients.get(&id) else {
                return Ok(());
            };
            let registered = client.registered;
            let old = client.nick.clone();
            let ours = reg.nicks.get(&lower) == Some(&id);
            (old, registered, ours)
        };
        if !is_ours {
            // This persona is read *before* the registry lock below: it takes
            // the same mutex, and awaiting it while holding the guard is a
            // self-deadlock that freezes every connection on the gateway —
            // each new client hangs before its first reply, and shutdown
            // hangs in `disconnect_all`. A persona never changes mid
            // connection, so reading it a moment early is safe.
            let mut my_persona = self.persona_of(id).await;
            if my_persona.is_none() {
                // Pre-registration NICK (the normal client order): the persona
                // is not on the client yet, but a PASS token is. Resolve it so
                // a persona can claim its own River nickname before the
                // welcome burst. Maybe_register resolves the same token again
                // and stores it, so this only reads it a moment early.
                let token = {
                    let reg = self.reg.lock().await;
                    reg.clients.get(&id).and_then(|c| c.pass.clone())
                };
                if let Some(token) = token {
                    my_persona = self.resolve_persona(&token).await;
                }
            }
            let taken = {
                let reg = self.reg.lock().await;
                if let Some(other) = reg.conn_by_nick(requested) {
                    let owner = reg.clients.get(&other).and_then(|c| c.persona.clone());
                    match (owner.as_deref(), my_persona.as_deref()) {
                        (Some(a), Some(b)) if a == b => false, // same persona: allow
                        _ => true,
                    }
                } else {
                    false
                }
            };
            if taken {
                self.numeric_to(
                    id,
                    numeric::ERR_NICKNAMEINUSE,
                    &[requested, "Nickname is already in use"],
                )
                .await;
                return Ok(());
            }
            // A River member's display nickname is also taken — unless every
            // member using it is this connection's own River identity. A
            // persona's IRC connection may claim the nickname its River
            // presence uses: while the connection is up, it fronts that
            // identity (NAMES lists connections before members and skips the
            // duplicate, and WHOIS finds the connection first). When the
            // connection leaves, the River presence simply returns.
            if self
                .nick_taken_by_other_river_member(requested, my_persona.as_deref())
                .await
            {
                self.numeric_to(
                    id,
                    numeric::ERR_NICKNAMEINUSE,
                    &[
                        requested,
                        "That nickname belongs to a River member in a room you are in",
                    ],
                )
                .await;
                return Ok(());
            }
        }

        {
            let mut reg = self.reg.lock().await;
            let current = match reg.clients.get(&id) {
                Some(client) => client.nick.clone(),
                None => return Ok(()),
            };
            if let Some(old) = &current {
                let old_lower = protocol::irc_lower(old);
                if reg.nicks.get(&old_lower) == Some(&id) {
                    reg.nicks.remove(&old_lower);
                }
            }
            if let Some(client) = reg.clients.get_mut(&id) {
                client.nick = Some(requested.to_string());
            }
            reg.nicks.insert(lower.clone(), id);
        }
        if registered {
            if let Some(old) = old_nick {
                if protocol::irc_lower(&old) != lower {
                    // Broadcast only to channels the client shares.
                    let channels = self.channels_of(id).await;
                    let prefix_of_old = {
                        let reg = self.reg.lock().await;
                        reg.clients
                            .get(&id)
                            .map(|c| format!("{}!{}@river.gateway", old, c.user()))
                            .unwrap_or_default()
                    };
                    let notice =
                        Message::with_params("NICK", [requested.to_string()]).prefix(prefix_of_old);
                    for chan in channels {
                        self.broadcast(&chan, notice.clone(), Some(id)).await;
                    }
                }
            }
        } else {
            self.maybe_register(id).await?;
        }
        Ok(())
    }

    async fn handle_user(&self, id: ConnId, msg: &Message) -> Result<()> {
        if self.is_registered(id).await {
            self.numeric_to(
                id,
                numeric::ERR_ALREADYREGISTERED,
                &["You may not reregister"],
            )
            .await;
            return Ok(());
        }
        let user = msg.param(0).unwrap_or("").to_string();
        let realname = msg.param(3).unwrap_or("").to_string();
        if user.is_empty() {
            self.numeric_to(
                id,
                numeric::ERR_NEEDMOREPARAMS,
                &["USER", "Not enough parameters"],
            )
            .await;
            return Ok(());
        }
        {
            let mut reg = self.reg.lock().await;
            if let Some(c) = reg.clients.get_mut(&id) {
                c.user = Some(user);
                c.realname = Some(realname);
            }
        }
        self.maybe_register(id).await
    }

    /// Register the connection once NICK, USER and CAP negotiation are done,
    /// and the caller is authenticated if the config demands it.
    async fn maybe_register(&self, id: ConnId) -> Result<()> {
        let (ready, negotiating, has_nick, has_user, persona) = {
            let reg = self.reg.lock().await;
            match reg.clients.get(&id) {
                Some(c) => (
                    !c.registered,
                    c.cap_negotiating,
                    c.nick.is_some(),
                    c.user.is_some(),
                    c.persona.clone(),
                ),
                None => return Ok(()),
            }
        };
        if !ready || negotiating || !has_nick || !has_user {
            tracing::debug!(
                conn = id,
                ready,
                negotiating,
                has_nick,
                has_user,
                "registration not ready yet"
            );
            return Ok(());
        }

        // Authentication: PASS or SASL.
        let mut persona = persona;
        if persona.is_none() {
            let token = {
                let reg = self.reg.lock().await;
                reg.clients.get(&id).and_then(|c| c.pass.clone())
            };
            if let Some(token) = token {
                tracing::debug!(conn = id, "resolving PASS token");
                match self.resolve_persona(&token).await {
                    Some(p) => {
                        let mut reg = self.reg.lock().await;
                        if let Some(c) = reg.clients.get_mut(&id) {
                            c.persona = Some(p.clone());
                        }
                        persona = Some(p);
                    }
                    None => {
                        self.numeric_to(
                            id,
                            numeric::ERR_PASSWDMISMATCH,
                            &["Password incorrect (unknown or revoked token)"],
                        )
                        .await;
                        self.quit(id, "Bad token").await;
                        return Ok(());
                    }
                }
            }
        }

        tracing::debug!(conn = id, persona = ?persona, "auth resolved");
        if persona.is_none() && self.cfg.server.require_auth {
            self.numeric_to(
                id,
                numeric::ERR_PASSWDMISMATCH,
                &[
                    "This gateway requires authentication: put your session token in PASS \
                     (or use SASL PLAIN). See INSTALL.md.",
                ],
            )
            .await;
            self.quit(id, "Authentication required").await;
            return Ok(());
        }

        let (nick, pass_used) = {
            let reg = self.reg.lock().await;
            (
                reg.clients
                    .get(&id)
                    .map(|c| c.display_nick().to_string())
                    .unwrap_or_default(),
                reg.clients.get(&id).and_then(|c| c.pass.clone()).is_some(),
            )
        };
        let _ = pass_used;

        // One session per persona, if the operator asked for that.
        if let Some(p) = &persona {
            if let Some(persona_cfg) = self.cfg.persona(p) {
                if persona_cfg.single_session {
                    let others: Vec<ConnId> = {
                        let reg = self.reg.lock().await;
                        reg.clients
                            .iter()
                            .filter(|(cid, c)| {
                                **cid != id && c.persona.as_deref() == Some(p.as_str())
                            })
                            .map(|(cid, _)| *cid)
                            .collect()
                    };
                    for other in others {
                        self.raw_notice(
                            other,
                            "river",
                            "Another client signed in as this persona; disconnecting this session.",
                        )
                        .await;
                        self.quit(other, "Replaced by a new session").await;
                    }
                }
            }
        }

        {
            let mut reg = self.reg.lock().await;
            if let Some(c) = reg.clients.get_mut(&id) {
                c.registered = true;
            }
        }

        let burst = crate::irc::client::welcome_lines(&self.cfg.server, &nick, &nick);
        for msg in burst {
            self.raw_send(id, msg).await;
        }
        tracing::info!(conn = id, nick = %nick, persona = ?persona, "client registered");

        // Attach to the bridge, then join the control channel and the
        // persona's rooms.
        let auto_join = persona
            .as_ref()
            .and_then(|p| self.cfg.persona(p))
            .map(|p| p.auto_join)
            .unwrap_or(false);

        if let Some(p) = &persona {
            tracing::debug!(conn = id, "sending AttachPersona");
            let (tx, rx) = oneshot::channel();
            if self
                .bridge
                .send(BridgeRequest::AttachPersona {
                    persona: p.clone(),
                    conn: id,
                    reply: tx,
                })
                .await
                .is_ok()
            {
                tracing::debug!(conn = id, "AttachPersona answered");
                if let Ok(Ok(channels)) = rx.await {
                    if auto_join {
                        for chan in channels {
                            self.join_channel_locally(id, &chan).await;
                        }
                    }
                }
            }
        }

        let control = self.cfg.server.control_channel.clone();
        self.join_channel_locally(id, &control).await;
        if persona.is_none() {
            self.raw_notice(
                id,
                "river",
                "You are connected anonymously and can read, but not send. Put your session \
                 token in PASS (or use SASL PLAIN) to speak as yourself.",
            )
            .await;
        }
        Ok(())
    }

    async fn persona_of(&self, id: ConnId) -> Option<String> {
        let reg = self.reg.lock().await;
        reg.clients.get(&id).and_then(|c| c.persona.clone())
    }

    /// A River member's display nickname blocks that nick for any connection
    /// that is not the persona the member belongs to. The persona's own
    /// connections may claim it; see `Catalog::nick_taken_by_other_member`.
    async fn nick_taken_by_other_river_member(&self, nick: &str, persona: Option<&str>) -> bool {
        let lower = protocol::irc_lower(nick);
        let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
        catalog.nick_taken_by_other_member(&lower, persona)
    }

    async fn channels_of(&self, id: ConnId) -> Vec<String> {
        let reg = self.reg.lock().await;
        reg.clients
            .get(&id)
            .map(|c| c.channels.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Put a client in a channel and send it the JOIN/TOPIC/NAMES burst.
    async fn join_channel_locally(&self, id: ConnId, channel: &str) {
        let lower = protocol::irc_lower(channel);
        let (already, display, topic) = {
            let mut reg = self.reg.lock().await;
            let already = match reg.clients.get_mut(&id) {
                Some(client) => !client.channels.insert(lower.clone()),
                None => return,
            };
            let display = reg
                .channels
                .get(&lower)
                .map(|c| c.name.clone())
                .unwrap_or_else(|| channel.to_string());
            let topic = reg
                .channels
                .get(&lower)
                .map(|c| c.topic.clone())
                .unwrap_or_default();
            let entry = reg
                .channels
                .entry(lower.clone())
                .or_insert_with(|| Channel {
                    name: display.clone(),
                    topic: topic.clone(),
                    room: None,
                    members: HashSet::new(),
                });
            entry.members.insert(id);
            (already, display, topic)
        };
        let prefix = self.self_prefix(id).await;
        if already {
            return;
        }
        if let Some(room) = self.room_for_channel(&lower) {
            let mut reg = self.reg.lock().await;
            if let Some(chan) = reg.channels.get_mut(&lower) {
                chan.room = Some(room);
            }
        }
        let join = Message::with_params("JOIN", [display.clone()]).prefix(prefix);
        self.broadcast(&lower, join, Some(id)).await;
        self.raw_send(
            id,
            Message::with_params("JOIN", [display.clone()]).prefix(self.self_prefix(id).await),
        )
        .await;
        if topic.is_empty() {
            self.numeric_to(id, numeric::RPL_NOTOPIC, &[&display, "No topic is set"])
                .await;
        } else {
            self.numeric_to(id, numeric::RPL_TOPIC, &[&display, &topic])
                .await;
            self.numeric_to(id, numeric::RPL_TOPICWHOTIME, &[&display, "river", "0"])
                .await;
        }
        self.send_names(id, &display).await;
    }

    async fn self_prefix(&self, id: ConnId) -> String {
        let reg = self.reg.lock().await;
        reg.clients.get(&id).map(|c| c.prefix()).unwrap_or_default()
    }

    fn room_for_channel(&self, lower: &str) -> Option<String> {
        let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
        catalog
            .channels
            .iter()
            .find(|c| protocol::irc_lower(&c.channel) == lower)
            .map(|c| c.room.clone())
    }

    async fn send_names(&self, id: ConnId, channel_display: &str) {
        let lower = protocol::irc_lower(channel_display);
        let nicks = self.merged_nicks(&lower).await;
        // 353 can only carry so much; split if a room is enormous.
        for chunk in nicks.chunks(40) {
            self.numeric_to(
                id,
                numeric::RPL_NAMREPLY,
                &["=", channel_display, &chunk.join(" ")],
            )
            .await;
        }
        if nicks.is_empty() {
            self.numeric_to(id, numeric::RPL_NAMREPLY, &["=", channel_display, ""])
                .await;
        }
        self.numeric_to(
            id,
            numeric::RPL_ENDOFNAMES,
            &[channel_display, "End of /NAMES list"],
        )
        .await;
    }

    /// The nickname list for a channel: connected clients first (they win a
    /// clash), then the River members the bridge knows about.
    async fn merged_nicks(&self, channel_lower: &str) -> Vec<String> {
        let mut seen: HashSet<String> = HashSet::new();
        let mut out: Vec<String> = Vec::new();
        {
            let reg = self.reg.lock().await;
            let mut local = reg.nicks_in(channel_lower);
            local.sort();
            for nick in local {
                if seen.insert(protocol::irc_lower(&nick)) {
                    out.push(nick);
                }
            }
        }
        {
            let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = catalog
                .channels
                .iter()
                .find(|c| protocol::irc_lower(&c.channel) == channel_lower)
            {
                for member in &entry.members {
                    if seen.insert(protocol::irc_lower(&member.nick)) {
                        out.push(member.nick.clone());
                    }
                }
            }
        }
        out
    }

    // ---- channel commands ------------------------------------------------

    async fn visible(&self, id: ConnId, channel: &str) -> bool {
        let lower = protocol::irc_lower(channel);
        let persona = self.persona_of(id).await;
        let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
        catalog.visible_to(&lower, persona.as_deref())
    }

    async fn handle_join(&self, id: ConnId, msg: &Message) -> Result<()> {
        let targets = msg.param(0).unwrap_or("").to_string();
        if targets.is_empty() {
            self.numeric_to(
                id,
                numeric::ERR_NEEDMOREPARAMS,
                &["JOIN", "Not enough parameters"],
            )
            .await;
            return Ok(());
        }
        for target in targets.split(',') {
            if !self.visible(id, target).await {
                self.numeric_to(id, numeric::ERR_NOSUCHCHANNEL, &[target, "No such channel"])
                    .await;
                continue;
            }
            let display = self.channel_display(target);
            self.join_channel_locally(id, &display).await;
        }
        Ok(())
    }

    fn channel_display(&self, channel: &str) -> String {
        let lower = protocol::irc_lower(channel);
        let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
        catalog
            .channels
            .iter()
            .find(|c| protocol::irc_lower(&c.channel) == lower)
            .map(|c| c.channel.clone())
            .unwrap_or_else(|| channel.to_string())
    }

    async fn handle_part(&self, id: ConnId, msg: &Message) -> Result<()> {
        let targets = msg.param(0).unwrap_or("").to_string();
        let reason = msg.param(1).unwrap_or("Leaving").to_string();
        for target in targets.split(',') {
            let lower = protocol::irc_lower(target);
            if !self.in_channel(id, &lower).await {
                let display = self.channel_display(target);
                self.numeric_to(
                    id,
                    numeric::ERR_NOTONCHANNEL,
                    &[&display, "You're not on that channel"],
                )
                .await;
                continue;
            }
            self.part_conns(&[id], &lower, &reason).await;
        }
        Ok(())
    }

    /// Take these connections out of a channel: each gets a PART, everyone left
    /// in the channel is told, and the channel is forgotten once its last
    /// member has gone.
    ///
    /// Connections that are not in the channel are skipped rather than
    /// complained about: whether they were supposed to be there is the caller's
    /// business (`handle_part` answers that with `ERR_NOTONCHANNEL`, the room
    /// commands remove whole channels).
    async fn part_conns(&self, ids: &[ConnId], lower: &str, reason: &str) {
        let mut leaving: Vec<(ConnId, String)> = Vec::new();
        {
            let mut reg = self.reg.lock().await;
            let display = reg
                .channels
                .get(lower)
                .map(|c| c.name.clone())
                .unwrap_or_else(|| lower.to_string());
            for id in ids {
                let was_in = match reg.clients.get_mut(id) {
                    Some(client) => client.channels.remove(lower),
                    None => false,
                };
                if !was_in {
                    continue;
                }
                if let Some(chan) = reg.channels.get_mut(lower) {
                    chan.members.remove(id);
                }
                leaving.push((*id, display.clone()));
            }
            let empty = reg
                .channels
                .get(lower)
                .map(|c| c.members.is_empty())
                .unwrap_or(false);
            if empty {
                reg.channels.remove(lower);
            }
        }
        for (id, display) in leaving {
            let prefix = self.self_prefix(id).await;
            let part =
                Message::with_params("PART", [display.clone(), reason.to_string()]).prefix(prefix);
            self.broadcast(lower, part, Some(id)).await;
            self.raw_send(
                id,
                Message::with_params("PART", [display, reason.to_string()])
                    .prefix(self.cfg.server.name.clone()),
            )
            .await;
        }
    }

    async fn handle_topic(&self, id: ConnId, msg: &Message) -> Result<()> {
        let Some(target) = msg.param(0) else {
            self.numeric_to(
                id,
                numeric::ERR_NEEDMOREPARAMS,
                &["TOPIC", "Not enough parameters"],
            )
            .await;
            return Ok(());
        };
        let lower = protocol::irc_lower(target);
        let display = self.channel_display(target);
        if msg.param(1).is_some() {
            // Changing the topic here would not change it in River, and a
            // topic that silently reverts is worse than a refusal.
            self.numeric_to(
                id,
                numeric::ERR_CHANOPRIVSNEEDED,
                &[&display, "The topic is set by the River room, not over IRC"],
            )
            .await;
            return Ok(());
        }
        let (exists, topic) = {
            let reg = self.reg.lock().await;
            match reg.channels.get(&lower) {
                Some(chan) => (chan.members.contains(&id), chan.topic.clone()),
                None => (false, String::new()),
            }
        };
        if !exists {
            self.numeric_to(
                id,
                numeric::ERR_NOTONCHANNEL,
                &[&display, "You're not on that channel"],
            )
            .await;
            return Ok(());
        }
        if topic.is_empty() {
            self.numeric_to(id, numeric::RPL_NOTOPIC, &[&display, "No topic is set"])
                .await;
        } else {
            self.numeric_to(id, numeric::RPL_TOPIC, &[&display, &topic])
                .await;
        }
        Ok(())
    }

    async fn handle_names(&self, id: ConnId, msg: &Message) -> Result<()> {
        let targets = msg.param(0).unwrap_or("").to_string();
        if targets.is_empty() {
            let channels = self.channels_of(id).await;
            for chan in channels {
                let display = self.channel_display(&chan);
                self.send_names(id, &display).await;
            }
            return Ok(());
        }
        for target in targets.split(',') {
            let display = self.channel_display(target);
            self.send_names(id, &display).await;
        }
        Ok(())
    }

    async fn handle_list(&self, id: ConnId) -> Result<()> {
        self.numeric_to(id, numeric::RPL_LISTSTART, &["Channel", "Users  Name"])
            .await;
        let persona = self.persona_of(id).await;
        let rows: Vec<(String, usize, String)> = {
            let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
            catalog
                .channels
                .iter()
                .filter(|c| c.visible_to_persona(persona.as_deref()))
                .map(|c| (c.channel.clone(), c.members.len(), c.topic.clone()))
                .collect()
        };
        for (channel, count, topic) in rows {
            let count = count.to_string();
            self.numeric_to(id, numeric::RPL_LIST, &[&channel, &count, &topic])
                .await;
        }
        self.numeric_to(id, numeric::RPL_LISTEND, &["End of /LIST"])
            .await;
        Ok(())
    }

    async fn handle_who(&self, id: ConnId, msg: &Message) -> Result<()> {
        let mask = msg.param(0).unwrap_or("").to_string();
        let lower = protocol::irc_lower(&mask);
        let in_channel = self
            .reg
            .lock()
            .await
            .channels
            .get(&lower)
            .map(|c| c.members.contains(&id))
            .unwrap_or(false);
        if in_channel {
            let nicks = self.merged_nicks(&lower).await;
            for nick in nicks {
                self.numeric_to(
                    id,
                    numeric::RPL_WHOREPLY,
                    &[
                        &mask,
                        "~river",
                        "river.gateway",
                        &self.cfg.server.name,
                        &nick,
                        "H",
                        "0 River member",
                    ],
                )
                .await;
            }
        } else {
            let (nick, user) = {
                let reg = self.reg.lock().await;
                match reg.conn_by_nick(&mask) {
                    Some(cid) => {
                        let c = &reg.clients[&cid];
                        (c.display_nick().to_string(), c.user())
                    }
                    None => (String::new(), String::new()),
                }
            };
            if !nick.is_empty() {
                self.numeric_to(
                    id,
                    numeric::RPL_WHOREPLY,
                    &[
                        &mask,
                        &user,
                        "river.gateway",
                        &self.cfg.server.name,
                        &nick,
                        "H",
                        "0 IRC client",
                    ],
                )
                .await;
            }
        }
        self.numeric_to(id, "315", &[&mask, "End of /WHO list"])
            .await;
        Ok(())
    }

    async fn handle_whois(&self, id: ConnId, msg: &Message) -> Result<()> {
        let target = msg.param(0).unwrap_or("").to_string();
        if target.is_empty() {
            self.numeric_to(id, numeric::ERR_NONICKNAMEGIVEN, &["No nickname given"])
                .await;
            return Ok(());
        }
        // A connected client?
        let client_info = {
            let reg = self.reg.lock().await;
            reg.conn_by_nick(&target).map(|cid| {
                let c = &reg.clients[&cid];
                (
                    c.display_nick().to_string(),
                    c.user(),
                    c.realname.clone(),
                    c.persona.clone(),
                )
            })
        };
        if let Some((nick, user, realname, persona)) = client_info {
            self.numeric_to(
                id,
                numeric::RPL_WHOISUSER,
                &[
                    &nick,
                    &user,
                    "river.gateway",
                    "*",
                    &realname.unwrap_or_default(),
                ],
            )
            .await;
            let who = match persona {
                Some(p) => format!("{p} (a River identity on this gateway)"),
                None => "an anonymous IRC client".to_string(),
            };
            self.numeric_to(
                id,
                numeric::RPL_WHOISSERVER,
                &[&nick, &self.cfg.server.name, &who],
            )
            .await;
            self.numeric_to(id, numeric::RPL_ENDOFWHOIS, &[&nick, "End of /WHOIS list"])
                .await;
            return Ok(());
        }
        // A River member?
        let member = {
            let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
            catalog.member_by_nick_anywhere(&target).cloned()
        };
        match member {
            Some(member) => {
                let user = format!("~{}", member.member_id);
                let real = format!(
                    "River member \"{}\" in {}",
                    member.nickname,
                    member
                        .room_name
                        .clone()
                        .unwrap_or_else(|| member.room.clone())
                );
                self.numeric_to(
                    id,
                    numeric::RPL_WHOISUSER,
                    &[&target, &user, "river.gateway", "*", &real],
                )
                .await;
                self.numeric_to(
                    id,
                    numeric::RPL_WHOISSERVER,
                    &[&target, "River", "reached through this gateway"],
                )
                .await;
                self.numeric_to(
                    id,
                    numeric::RPL_ENDOFWHOIS,
                    &[&target, "End of /WHOIS list"],
                )
                .await;
            }
            None => {
                self.numeric_to(
                    id,
                    numeric::ERR_NOSUCHNICK,
                    &[&target, "No such nick/channel"],
                )
                .await;
                self.numeric_to(
                    id,
                    numeric::RPL_ENDOFWHOIS,
                    &[&target, "End of /WHOIS list"],
                )
                .await;
            }
        }
        Ok(())
    }

    async fn handle_mode(&self, id: ConnId, msg: &Message) -> Result<()> {
        let Some(target) = msg.param(0) else {
            self.numeric_to(
                id,
                numeric::ERR_NEEDMOREPARAMS,
                &["MODE", "Not enough parameters"],
            )
            .await;
            return Ok(());
        };
        if target.starts_with('#') {
            let display = self.channel_display(target);
            self.numeric_to(id, numeric::RPL_CHANNELMODEIS, &[&display, "+nt"])
                .await;
        } else {
            self.numeric_to(id, numeric::RPL_UMODEIS, &["+i"]).await;
        }
        Ok(())
    }

    /// Is this connection in that channel?
    async fn in_channel(&self, id: ConnId, channel_lower: &str) -> bool {
        let reg = self.reg.lock().await;
        reg.clients
            .get(&id)
            .map(|c| c.channels.contains(channel_lower))
            .unwrap_or(false)
    }

    /// Report a failed command with the IRCv3 standard reply (`FAIL`) to a
    /// client that negotiated `standard-replies`, and with a notice from the
    /// `river` bot to one that did not.
    async fn command_failed(
        &self,
        id: ConnId,
        command: &str,
        code: &str,
        context: &[&str],
        description: &str,
    ) {
        if self.has_cap(id, "standard-replies").await {
            let mut params: Vec<String> = vec![command.to_string(), code.to_string()];
            params.extend(context.iter().map(|s| s.to_string()));
            params.push(description.to_string());
            let msg = Message::with_params("FAIL", params).prefix(self.cfg.server.name.clone());
            self.raw_send(id, msg).await;
        } else {
            self.raw_notice(id, "river", &format!("{command}: {description}"))
                .await;
        }
    }

    async fn handle_privmsg(&self, id: ConnId, msg: &Message) -> Result<()> {
        let Some(target) = msg.param(0) else {
            self.numeric_to(
                id,
                numeric::ERR_NORECIPIENT,
                &["No recipient given (PRIVMSG)"],
            )
            .await;
            return Ok(());
        };
        let text = msg.trailing_from(1);
        // An IRCv3 edit is a `PRIVMSG` carrying `+draft/edit=<msgid>`: the body
        // is the replacement text for that message.
        if let Some(edited) = first_tag(msg, protocol::EDIT_TAGS) {
            if target.starts_with('#') {
                if text.trim().is_empty() {
                    self.command_failed(
                        id,
                        "EDIT",
                        "INVALID_EDIT",
                        &[target],
                        "An edit needs the replacement text",
                    )
                    .await;
                } else {
                    self.edit_message(id, target, edited, &text).await?;
                }
                return Ok(());
            }
        }
        if text.trim().is_empty() {
            self.numeric_to(id, numeric::ERR_NOTEXTTOSEND, &["No text to send"])
                .await;
            return Ok(());
        }
        // Text typed in the control channel is a command for the `river` bot,
        // just like /msg river. Otherwise it would fall through to the channel
        // send path, which does not know the control channel and would answer
        // "No such channel" — very confusing for a channel the client is in.
        if target.starts_with('#')
            && protocol::irc_lower(target) == protocol::irc_lower(&self.cfg.server.control_channel)
        {
            self.control_command(id, &text).await
        } else if target.starts_with('#') {
            // `+draft/reply` (and the final `+reply`) name the message this one
            // answers, so River records a real reply rather than a paste.
            let reply_to = first_tag(msg, protocol::REPLY_TAGS).map(|s| s.to_string());
            self.send_to_channel(id, target, &text, reply_to).await
        } else if protocol::irc_lower(target) == "river" {
            self.control_command(id, &text).await
        } else {
            self.numeric_to(
                id,
                numeric::ERR_NOSUCHNICK,
                &[target, "Direct messages are not bridged to River yet"],
            )
            .await;
            Ok(())
        }
    }

    async fn send_to_channel(
        &self,
        id: ConnId,
        target: &str,
        text: &str,
        reply_to: Option<String>,
    ) -> Result<()> {
        let lower = protocol::irc_lower(target);
        if !self.in_channel(id, &lower).await {
            self.numeric_to(
                id,
                numeric::ERR_CANNOTSENDTOCHAN,
                &[target, "You are not on that channel"],
            )
            .await;
            return Ok(());
        }
        let persona = self.persona_of(id).await;
        let display = self.channel_display(target);
        let nick = self.nick_of(id).await;

        // Local echo to other IRC clients is immediate; River is the slower
        // path and the bridge de-duplicates the returning copy. The reply tag
        // goes along with it for clients that can use it, so a reply reads as a
        // reply the moment it is sent rather than only once River echoes it.
        let prefix = self.self_prefix(id).await;
        let mut skip = HashSet::new();
        skip.insert(id);
        let (tagged, plain) = self.members_with_caps(&lower, &["message-tags"]).await;
        let base = Message::with_params("PRIVMSG", [display.clone(), text.to_string()])
            .prefix(prefix.clone());
        let mut with_tags = base.clone().tag("time", crate::auth::now_iso8601());
        if let Some(r) = &reply_to {
            with_tags = with_tags
                .tag(protocol::TAG_DRAFT_REPLY, r.clone())
                .tag(protocol::TAG_REPLY, r.clone());
        }
        self.send_to_many(&tagged, &skip, &with_tags).await;
        self.send_to_many(&plain, &skip, &base).await;

        let (tx, rx) = oneshot::channel();
        let sent = self
            .bridge
            .send(BridgeRequest::Send {
                persona,
                conn: id,
                channel: display.clone(),
                nick,
                text: text.to_string(),
                reply_to: reply_to.clone(),
                reply: tx,
            })
            .await;
        if sent.is_err() {
            self.raw_notice(
                id,
                "river",
                "The River bridge is not running; message not sent.",
            )
            .await;
            return Ok(());
        }
        match rx.await {
            Ok(SendOutcome::Sent { message_id }) => {
                // echo-message gets the sender their own line, tagged with the
                // River message id; without it the client shows it locally,
                // which is what plain IRC clients expect.
                if self.has_cap(id, "echo-message").await {
                    let mut echo =
                        Message::with_params("PRIVMSG", [display, text.to_string()]).prefix(prefix);
                    if self.has_cap(id, "message-tags").await {
                        echo = echo.tag("time", crate::auth::now_iso8601());
                        if let Some(mid) = &message_id {
                            echo = echo.tag("msgid", mid.clone());
                        }
                        if let Some(r) = &reply_to {
                            echo = echo
                                .tag(protocol::TAG_DRAFT_REPLY, r.clone())
                                .tag(protocol::TAG_REPLY, r.clone());
                        }
                    }
                    self.raw_send(id, echo).await;
                }
            }
            Ok(SendOutcome::Refused { reason }) => {
                self.raw_notice(id, "river", &reason).await;
            }
            Err(_) => {
                self.raw_notice(
                    id,
                    "river",
                    "The River bridge did not answer; message not sent.",
                )
                .await;
            }
        }
        Ok(())
    }

    /// Tell every other client in a channel about one write that River accepted.
    /// Used for the edits, deletions and reactions the bridge performs on
    /// behalf of a client: the client's own view is its own business, and the
    /// River echo covers everyone else.
    async fn write_refused(&self, id: ConnId, what: &str, reason: &str) {
        self.raw_notice(id, "river", &format!("River refused the {what}: {reason}"))
            .await;
    }

    /// `PRIVMSG` with `+draft/edit`: replace the text of a message.
    async fn edit_message(&self, id: ConnId, target: &str, msgid: &str, text: &str) -> Result<()> {
        let lower = protocol::irc_lower(target);
        if !self.in_channel(id, &lower).await {
            self.numeric_to(
                id,
                numeric::ERR_CANNOTSENDTOCHAN,
                &[target, "You are not on that channel"],
            )
            .await;
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        let sent = self
            .bridge
            .send(BridgeRequest::Edit {
                persona: self.persona_of(id).await,
                channel: self.channel_display(target),
                target: msgid.to_string(),
                text: text.to_string(),
                reply: tx,
            })
            .await;
        if sent.is_err() {
            self.raw_notice(
                id,
                "river",
                "The River bridge is not running; edit not sent.",
            )
            .await;
            return Ok(());
        }
        match rx.await {
            Ok(SendOutcome::Sent { .. }) => {}
            Ok(SendOutcome::Refused { reason }) => {
                // River only lets its author edit a message, and says why.
                self.command_failed(id, "EDIT", "EDIT_FORBIDDEN", &[target, msgid], &reason)
                    .await;
            }
            Err(_) => {
                self.write_refused(id, "edit", "no answer from the bridge")
                    .await
            }
        }
        Ok(())
    }

    /// `REDACT <target> <msgid> [reason]`: delete a message.
    ///
    /// River's delete carries no reason of its own, so a reason a client sends
    /// is accepted and dropped rather than refused.
    async fn redact_message(&self, id: ConnId, target: &str, msgid: &str) -> Result<()> {
        let lower = protocol::irc_lower(target);
        if !self.in_channel(id, &lower).await {
            self.numeric_to(
                id,
                numeric::ERR_CANNOTSENDTOCHAN,
                &[target, "You are not on that channel"],
            )
            .await;
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        let sent = self
            .bridge
            .send(BridgeRequest::Delete {
                persona: self.persona_of(id).await,
                channel: self.channel_display(target),
                target: msgid.to_string(),
                reply: tx,
            })
            .await;
        if sent.is_err() {
            self.raw_notice(
                id,
                "river",
                "The River bridge is not running; nothing deleted.",
            )
            .await;
            return Ok(());
        }
        match rx.await {
            Ok(SendOutcome::Sent { .. }) => {}
            Ok(SendOutcome::Refused { reason }) => {
                self.command_failed(id, "DELETE", "DELETE_FORBIDDEN", &[target, msgid], &reason)
                    .await;
            }
            Err(_) => {
                self.write_refused(id, "deletion", "no answer from the bridge")
                    .await
            }
        }
        Ok(())
    }

    /// `TAGMSG` carrying `+draft/react` or `+draft/unreact` and the
    /// `+draft/reply` naming the message: how IRCv3 carries a reaction.
    async fn handle_tagmsg(&self, id: ConnId, msg: &Message) -> Result<()> {
        let Some(target) = msg.param(0) else {
            return Ok(());
        };
        if !target.starts_with('#') {
            return Ok(());
        }
        let Some(target_msgid) = first_tag(msg, protocol::REPLY_TAGS) else {
            // A tag message with nothing to attach to carries no meaning here.
            return Ok(());
        };
        let (emoji, remove) = match (
            first_tag(msg, protocol::REACT_TAGS),
            first_tag(msg, protocol::UNREACT_TAGS),
        ) {
            // The spec forbids both on one message; a removal is the safer
            // reading, since it cannot add something the user never sent.
            (_, Some(emoji)) => (emoji, true),
            (Some(emoji), None) => (emoji, false),
            (None, None) => return Ok(()),
        };
        if emoji.trim().is_empty() {
            return Ok(());
        }
        let lower = protocol::irc_lower(target);
        if !self.in_channel(id, &lower).await {
            self.numeric_to(
                id,
                numeric::ERR_CANNOTSENDTOCHAN,
                &[target, "You are not on that channel"],
            )
            .await;
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        let sent = self
            .bridge
            .send(BridgeRequest::React {
                persona: self.persona_of(id).await,
                channel: self.channel_display(target),
                target: target_msgid.to_string(),
                emoji: emoji.to_string(),
                remove,
                reply: tx,
            })
            .await;
        if sent.is_err() {
            self.raw_notice(
                id,
                "river",
                "The River bridge is not running; reaction not sent.",
            )
            .await;
            return Ok(());
        }
        match rx.await {
            Ok(SendOutcome::Sent { .. }) => {}
            Ok(SendOutcome::Refused { reason }) => {
                self.write_refused(id, "reaction", &reason).await;
            }
            Err(_) => {
                self.write_refused(id, "reaction", "no answer from the bridge")
                    .await
            }
        }
        Ok(())
    }

    async fn has_cap(&self, id: ConnId, cap: &str) -> bool {
        let reg = self.reg.lock().await;
        reg.clients
            .get(&id)
            .map(|c| c.has_cap(cap))
            .unwrap_or(false)
    }

    /// `REDACT <target> <msgid> [reason]`: delete a message.
    ///
    /// River's delete carries no reason of its own, so a reason a client sends
    /// is accepted and dropped rather than refused.
    async fn handle_redact(&self, id: ConnId, msg: &Message) -> Result<()> {
        let Some(target) = msg.param(0) else {
            self.numeric_to(
                id,
                numeric::ERR_NORECIPIENT,
                &["No recipient given (REDACT)"],
            )
            .await;
            return Ok(());
        };
        let Some(msgid) = msg.param(1) else {
            self.command_failed(
                id,
                "DELETE",
                "INVALID_DELETE",
                &[target],
                "REDACT needs the message id to delete",
            )
            .await;
            return Ok(());
        };
        if !target.starts_with('#') {
            return Ok(());
        }
        self.redact_message(id, target, msgid).await
    }

    /// The `river` bot's commands, in the control channel or by private
    /// message.
    async fn control_command(&self, id: ConnId, text: &str) -> Result<()> {
        let mut parts = text.split_whitespace();
        let cmd = parts.next().unwrap_or("").to_ascii_uppercase();
        let args: Vec<&str> = parts.collect();
        let arg = args.first().copied().unwrap_or("").to_string();
        match cmd.as_str() {
            "" => {}
            "HELP" => {
                let lines = [
                    "river-irc-gateway: River rooms are IRC channels here.",
                    "HELP      this text",
                    "ROOMS     list the rooms you can see, and your identity in each",
                    "WHOAMI    which River identity this connection speaks as",
                    "JOIN      add a room to this persona: an invitation code, a share link,",
                    "          a room handle or a room key. Optionally a River nickname,",
                    "          then a #channel name: JOIN <room> [nickname] [#channel]",
                    "PART      leave a room: PART <#channel|room key|handle|room name>",
                    "          (also LEAVE, REMOVE; ADD is another spelling of JOIN)",
                    "STATUS    health of the River streams and the node",
                    "LIST      the usual IRC channel list",
                ];
                for line in lines {
                    self.raw_notice(id, "river", line).await;
                }
            }
            "JOIN" | "ADD" => self.control_join(id, &args).await,
            "PART" | "LEAVE" | "REMOVE" => self.control_part(id, &arg).await,
            "ROOMS" => {
                let persona = self.persona_of(id).await;
                let rows: Vec<String> = {
                    let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
                    catalog
                        .channels
                        .iter()
                        .filter(|c| c.visible_to_persona(persona.as_deref()))
                        .map(|c| {
                            let name = c
                                .room_name
                                .clone()
                                .unwrap_or_else(|| c.room.chars().take(12).collect());
                            format!(
                                "{} ({} members, room \"{}\")",
                                c.channel,
                                c.members.len(),
                                name
                            )
                        })
                        .collect()
                };
                if rows.is_empty() {
                    self.raw_notice(id, "river", "No rooms are configured for you yet.")
                        .await;
                }
                for row in rows {
                    self.raw_notice(id, "river", &row).await;
                }
            }
            "WHOAMI" => {
                let persona = self.persona_of(id).await;
                match persona {
                    Some(p) => {
                        self.raw_notice(
                            id,
                            "river",
                            &format!("You are speaking as persona `{p}`."),
                        )
                        .await;
                        let ids: Vec<String> = {
                            let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
                            catalog
                                .channels
                                .iter()
                                .filter(|c| c.visible_to_persona(Some(p.as_str())))
                                .filter_map(|c| {
                                    let me = c
                                        .members
                                        .iter()
                                        .find(|m| m.persona.as_deref() == Some(p.as_str()))?;
                                    Some(format!(
                                        "{}: member id {}, nickname \"{}\"",
                                        c.channel, me.member_id, me.nickname
                                    ))
                                })
                                .collect()
                        };
                        if ids.is_empty() {
                            self.raw_notice(
                                id,
                                "river",
                                "This persona is not a member of any configured room yet.",
                            )
                            .await;
                        }
                        for line in ids {
                            self.raw_notice(id, "river", &line).await;
                        }
                    }
                    None => {
                        self.raw_notice(id, "river", "You are connected anonymously (read-only).")
                            .await;
                    }
                }
            }
            "STATUS" => {
                let status = {
                    let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
                    catalog.status.clone()
                };
                for line in status {
                    self.raw_notice(id, "river", &line).await;
                }
            }
            other => {
                self.raw_notice(
                    id,
                    "river",
                    &format!("Unknown command `{other}`. Try HELP."),
                )
                .await;
            }
        }
        Ok(())
    }

    /// Send operator-facing text from the `river` bot, one notice per line.
    ///
    /// The bot's text is not always short: a refusal quotes riverctl's own
    /// error, and a room reference can be a 396-character invitation code. A
    /// NOTICE that overruns the 512-byte line limit is dropped or truncated by
    /// clients, so it is chunked here the same way a long River message is.
    async fn control_notice(&self, id: ConnId, text: &str) {
        for chunk in split_for_irc(text, self.cfg.server.line_split_bytes) {
            self.raw_notice(id, "river", &chunk).await;
        }
    }

    /// The same, for text already split into one line per sentence.
    async fn control_notice_lines(&self, id: ConnId, lines: Vec<String>) {
        for line in lines {
            self.control_notice(id, &line).await;
        }
    }

    /// `JOIN <room> [nickname] [#channel]` in the control channel: add a room
    /// to the persona this connection speaks as.
    ///
    /// Everything River needs is in the room reference — an invitation code, a
    /// share link, a room handle, or the key — because that is what a person
    /// has on their clipboard. The nickname only matters the first time: it is
    /// what accepting an invitation or joining a room records, so it defaults
    /// to this persona's IRC nick. The connection lands in the channel the
    /// moment the room is being relayed.
    async fn control_join(&self, id: ConnId, args: &[&str]) {
        let (target, nickname, channel) = parse_join_args(args);
        let Some(target) = target else {
            self.control_notice(
                id,
                "JOIN <room> [nickname] [#channel]: give an invitation code, a share link, a \
                 room handle or a room key.",
            )
            .await;
            return;
        };
        let persona = self.persona_of(id).await;
        if persona.is_none() {
            self.control_notice(
                id,
                "This connection is anonymous (read-only). Authenticate with a session token to \
                 change rooms.",
            )
            .await;
            return;
        }
        let nickname = nickname.or_else(|| {
            persona
                .as_deref()
                .and_then(|p| self.cfg.persona(p))
                .map(|p| p.nick.clone())
        });

        let (tx, rx) = oneshot::channel();
        // A bridge that is not running drops the reply channel too, so both
        // ways of failing come out of the one check below.
        let _ = self
            .bridge
            .send(BridgeRequest::AddRoom {
                persona,
                target,
                nickname,
                channel,
                reply: tx,
            })
            .await;
        let Ok(change) = rx.await else {
            self.control_notice(
                id,
                "The bridge did not answer the room change; check STATUS.",
            )
            .await;
            return;
        };

        let joined = match &change {
            RoomChange::Added { channel, .. } => Some(channel.clone()),
            _ => None,
        };
        self.control_notice_lines(id, room_change_lines(&change))
            .await;
        if let Some(channel) = joined {
            self.join_channel_locally(id, &channel).await;
        }
    }

    /// `PART <room>` in the control channel: take a room away from the persona
    /// this connection speaks as.
    ///
    /// This is a River membership, not an IRC channel membership: the room is
    /// left on River, its stream stops, and the config forgets it. Clients that
    /// were in the channel are taken out of it, because it is not a room any
    /// more.
    async fn control_part(&self, id: ConnId, target: &str) {
        if target.is_empty() {
            self.control_notice(
                id,
                "PART <#channel|room key|handle|room name>: name the room to leave.",
            )
            .await;
            return;
        }
        if protocol::irc_lower(target) == protocol::irc_lower(&self.cfg.server.control_channel) {
            self.control_notice(
                id,
                &format!(
                    "{} is the control channel, not a River room. ROOMS lists the rooms you are \
                     in.",
                    self.cfg.server.control_channel
                ),
            )
            .await;
            return;
        }
        let persona = self.persona_of(id).await;
        let Some(persona) = persona else {
            self.control_notice(
                id,
                "This connection is anonymous (read-only). Authenticate with a session token to \
                 change rooms.",
            )
            .await;
            return;
        };

        let (tx, rx) = oneshot::channel();
        let _ = self
            .bridge
            .send(BridgeRequest::RemoveRoom {
                persona: Some(persona.clone()),
                target: target.to_string(),
                reply: tx,
            })
            .await;
        let Ok(change) = rx.await else {
            self.control_notice(
                id,
                "The bridge did not answer the room change; check STATUS.",
            )
            .await;
            return;
        };

        let gone = match &change {
            RoomChange::Removed {
                channel,
                channel_gone,
                ..
            } => Some((channel.clone(), *channel_gone)),
            _ => None,
        };
        self.control_notice_lines(id, room_change_lines(&change))
            .await;
        if let Some((channel, channel_gone)) = gone {
            let lower = protocol::irc_lower(&channel);
            let ids: Vec<ConnId> = {
                let reg = self.reg.lock().await;
                let all = reg.clients_in(&lower);
                if channel_gone {
                    // The channel is no longer a room at all, so nobody can
                    // stay in it.
                    all
                } else {
                    // Another persona is still in that room: the channel is
                    // fine, this persona's connections are not in it any more.
                    all.into_iter()
                        .filter(|conn| {
                            reg.clients
                                .get(conn)
                                .map(|c| c.persona.as_deref() == Some(persona.as_str()))
                                .unwrap_or(false)
                        })
                        .collect()
                }
            };
            self.part_conns(&ids, &lower, "That room was left on River")
                .await;
        }
    }

    // ---- housekeeping ----------------------------------------------------

    async fn housekeeping(&self) {
        let now = Instant::now();
        let ping_interval = Duration::from_secs(self.cfg.server.ping_interval_secs);
        let timeout = Duration::from_secs(
            self.cfg.server.ping_interval_secs + self.cfg.server.ping_timeout_secs,
        );
        let mut ping: Vec<ConnId> = Vec::new();
        let mut dead: Vec<ConnId> = Vec::new();
        {
            let mut reg = self.reg.lock().await;
            for (id, client) in reg.clients.iter_mut() {
                let idle = now.duration_since(client.last_seen);
                if idle > timeout {
                    dead.push(*id);
                } else if idle > ping_interval && !client.awaiting_pong {
                    client.awaiting_pong = true;
                    ping.push(*id);
                }
            }
        }
        for id in ping {
            let server = self.cfg.server.name.clone();
            self.raw_send(id, Message::with_params("PING", [server]))
                .await;
        }
        for id in dead {
            self.quit(id, "Ping timeout").await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_args_are_taken_in_any_order() {
        let (room, nick, channel) = parse_join_args(&["#river-lounge", "HTXwr8kntVujdX3jm3yrau"]);
        assert_eq!(room.as_deref(), Some("HTXwr8kntVujdX3jm3yrau"));
        assert!(nick.is_none());
        assert_eq!(channel.as_deref(), Some("#river-lounge"));

        let (room, nick, channel) =
            parse_join_args(&["HTXwr8kntVujdX3jm3yrau", "samue", "#river-lounge"]);
        assert_eq!(room.as_deref(), Some("HTXwr8kntVujdX3jm3yrau"));
        assert_eq!(nick.as_deref(), Some("samue"));
        assert_eq!(channel.as_deref(), Some("#river-lounge"));

        // An invitation code is one long word with no `#` in it.
        let code = "k".repeat(300);
        let (room, nick, channel) = parse_join_args(&[&code]);
        assert_eq!(room.as_deref(), Some(code.as_str()));
        assert!(nick.is_none() && channel.is_none());

        let (room, _, _) = parse_join_args(&[]);
        assert!(room.is_none(), "nothing to join");
    }

    #[test]
    fn room_change_lines_say_what_happened() {
        let added = room_change_lines(&RoomChange::Added {
            channel: "#river-lounge-c5a5".into(),
            room: "KEY".into(),
            room_name: Some("Lounge".into()),
            already: false,
            note: None,
        });
        assert!(added[0].contains("Joined River room \"Lounge\" (KEY)"));
        assert!(added.iter().any(|line| line.contains("#river-lounge-c5a5")));

        // Already being in the room is not an error, and not a "joined" either.
        let already = room_change_lines(&RoomChange::Added {
            channel: "#river-lounge-c5a5".into(),
            room: "KEY".into(),
            room_name: None,
            already: true,
            note: None,
        });
        assert!(already[0].starts_with("Already in River room"));
        assert_eq!(already.len(), 1);

        // A refusal is a paragraph of guidance, and a NOTICE is one line.
        let refused = room_change_lines(&RoomChange::Refused {
            reason: "First line.\n\nSecond line.  \n".into(),
        });
        assert_eq!(
            refused,
            vec!["First line.".to_string(), "Second line.".to_string()]
        );

        // Something that went wrong *after* the change is reported, not
        // swallowed: the room is live, the config just did not take it.
        let removed = room_change_lines(&RoomChange::Removed {
            channel: "#river-lounge-c5a5".into(),
            room: "KEY".into(),
            channel_gone: false,
            note: Some("The config file was not updated.".into()),
        });
        assert!(removed.iter().any(|line| line.contains("stays")));
        assert!(removed
            .iter()
            .any(|line| line == "The config file was not updated."));
    }
}
