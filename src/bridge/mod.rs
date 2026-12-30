//! The bridge proper: the shared view of every room, and the routing between
//! River and IRC in both directions.
//!
//! [`Catalog`] is the single source of truth about River that the IRC server
//! reads. It is a plain `RwLock` (not async) because every read is a quick
//! in-memory lookup and the IRC server must never have to await River to
//! answer `NAMES`. The bridge is the only writer, and it never awaits while
//! holding the write lock.
//!
//! Two facts shape the routing:
//!
//! * **River identifies people by a per-room signing key; IRC identifies them
//!   by a nickname.** So the catalog holds both, and every incoming event is
//!   matched on the *full verifying key* — the 8-character member id is only
//!   ever displayed, because it is 40 bits and can be collided deliberately.
//! * **River occasionally re-keys a room**, which makes `riverctl` exit 75.
//!   The stream supervisor restarts it; nothing here needs to care beyond
//!   reporting it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::Result;
use tokio::sync::{mpsc, oneshot, watch, Mutex};
use tokio::task::JoinHandle;

use crate::config::{Config, PersonaMode, RoomConfig};
use crate::irc::protocol::irc_lower;
use crate::irc::server::{BridgeCommand, NickSpec, ServerHandle};
use crate::river::{events, RiverCtl, RiverEvent, StreamMsg, StreamSpec, StreamSupervisor};

// ---------------------------------------------------------------------------
// The shared model
// ---------------------------------------------------------------------------

/// One member of a room, as IRC sees them.
#[derive(Debug, Clone)]
pub struct MemberView {
    /// Full base58 verifying key. The only trustworthy identifier.
    pub verifying_key: String,
    /// 8-character display label. Never a trust decision.
    pub member_id: String,
    /// The member's River nickname, raw (attacker-controlled text).
    pub nickname: String,
    /// The IRC-safe, channel-unique nickname.
    pub nick: String,
    /// Set when this member is one of the gateway's configured personas.
    pub persona: Option<String>,
    /// The room this member is in (the room owner's key).
    pub room: String,
    pub room_name: Option<String>,
    pub provisional: bool,
}

#[derive(Debug, Clone)]
pub struct ChannelEntry {
    pub channel: String,
    pub room: String,
    pub room_name: Option<String>,
    pub topic: String,
    /// Persona names that may see this channel. Empty means "no persona may".
    pub visible_to: Vec<String>,
    /// Visible to anonymous (unauthenticated, read-only) connections.
    pub anonymous: bool,
    pub members: Vec<MemberView>,
}

impl ChannelEntry {
    pub fn visible_to_persona(&self, persona: Option<&str>) -> bool {
        match persona {
            Some(p) => self.visible_to.iter().any(|v| v == p),
            None => self.anonymous,
        }
    }
}

/// Everything the IRC side knows about River.
#[derive(Debug, Clone, Default)]
pub struct Catalog {
    pub channels: Vec<ChannelEntry>,
    /// Human-readable lines the `river` bot reports for `STATUS`.
    pub status: Vec<String>,
}

impl Catalog {
    pub fn channel(&self, channel_lower: &str) -> Option<&ChannelEntry> {
        self.channels
            .iter()
            .find(|c| irc_lower(&c.channel) == channel_lower)
    }

    pub fn channel_by_room(&self, room: &str) -> Option<&ChannelEntry> {
        self.channels.iter().find(|c| c.room == room)
    }

    pub fn visible_to(&self, channel_lower: &str, persona: Option<&str>) -> bool {
        self.channel(channel_lower)
            .map(|c| c.visible_to_persona(persona))
            .unwrap_or(false)
    }

    pub fn member_by_nick_anywhere(&self, nick: &str) -> Option<&MemberView> {
        let lower = irc_lower(nick);
        self.channels
            .iter()
            .flat_map(|c| c.members.iter())
            .find(|m| irc_lower(&m.nick) == lower)
    }

    pub fn member_by_key(&self, channel_lower: &str, verifying_key: &str) -> Option<&MemberView> {
        self.channel(channel_lower)?
            .members
            .iter()
            .find(|m| m.verifying_key == verifying_key)
    }

    pub fn member_by_id(&self, channel_lower: &str, member_id: &str) -> Option<&MemberView> {
        self.channel(channel_lower)?
            .members
            .iter()
            .find(|m| m.member_id == member_id)
    }
}

// ---------------------------------------------------------------------------
// Requests from the IRC side
// ---------------------------------------------------------------------------

/// What the IRC server asks the bridge to do.
#[derive(Debug)]
pub enum BridgeRequest {
    /// A client bound to a persona at registration: start that persona's
    /// streams if needed and report the channels it may auto-join.
    AttachPersona {
        persona: String,
        conn: u64,
        reply: oneshot::Sender<Result<Vec<String>, String>>,
    },
    /// The last connection for a persona went away.
    DetachPersona {
        persona: String,
        conn: u64,
        reply: oneshot::Sender<()>,
    },
    /// Send one IRC message into a room.
    Send {
        persona: Option<String>,
        conn: u64,
        channel: String,
        nick: String,
        text: String,
        /// The River message id this answers, from the `+draft/reply` (or
        /// `+reply`) tag on the client's `PRIVMSG`.
        reply_to: Option<String>,
        reply: oneshot::Sender<SendOutcome>,
    },
    /// Add (`remove: false`) or remove one of the persona's own reactions.
    React {
        persona: Option<String>,
        channel: String,
        target: String,
        emoji: String,
        remove: bool,
        reply: oneshot::Sender<SendOutcome>,
    },
    /// Replace the text of a message this persona sent.
    Edit {
        persona: Option<String>,
        channel: String,
        target: String,
        text: String,
        reply: oneshot::Sender<SendOutcome>,
    },
    /// Delete a message this persona sent.
    Delete {
        persona: Option<String>,
        channel: String,
        target: String,
        reply: oneshot::Sender<SendOutcome>,
    },
}

#[derive(Debug, Clone)]
pub enum SendOutcome {
    Sent { message_id: Option<String> },
    Refused { reason: String },
}

// ---------------------------------------------------------------------------
// Dedupe
// ---------------------------------------------------------------------------

/// Two jobs in one place:
///
/// * `seen` — a room's message ids already rendered. Two personas in the same
///   room tail it twice, and an edit/reaction event can arrive for a message
///   seen on either stream; without this, every message would appear twice.
/// * `own` — for a message the gateway itself just sent, which connection was
///   the sender, so the returning copy is not shown to that client twice.
#[derive(Default)]
struct Dedupe {
    seen: HashMap<String, (HashSet<String>, VecDeque<String>)>,
    own: HashMap<(String, String), HashSet<u64>>,
    capacity: usize,
}

impl Dedupe {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(16),
            ..Default::default()
        }
    }

    /// True if this message id has already been rendered for this room.
    fn already_seen(&mut self, room: &str, id: &str) -> bool {
        let entry = self.seen.entry(room.to_string()).or_default();
        let repeated = entry.0.contains(id);
        if !repeated {
            entry.0.insert(id.to_string());
            entry.1.push_back(id.to_string());
            while entry.1.len() > self.capacity {
                if let Some(old) = entry.1.pop_front() {
                    entry.0.remove(&old);
                }
            }
        }
        repeated
    }

    fn note_own(&mut self, room: &str, id: &str, conn: u64) {
        self.own
            .entry((room.to_string(), id.to_string()))
            .or_default()
            .insert(conn);
    }

    fn take_own(&mut self, room: &str, id: &str) -> Option<HashSet<u64>> {
        self.own.remove(&(room.to_string(), id.to_string()))
    }
}

// ---------------------------------------------------------------------------
// The bridge
// ---------------------------------------------------------------------------

/// One persona's rooms, as taken while refreshing the catalog: the persona's
/// name, where its riverctl state lives, and (room key, may we send) per room.
type PersonaSnapshot = (String, PathBuf, Vec<(String, bool)>);

struct PersonaRuntime {
    name: String,
    nick: String,
    mode: PersonaMode,
    /// room -> (config dir, room config)
    rooms: Vec<(RoomConfig, PathBuf)>,
    sessions: HashSet<u64>,
    /// Serializes riverctl sends for this persona.
    send_lock: Arc<Mutex<()>>,
    /// Flipped to stop this persona's stream supervisors.
    shutdown: Option<watch::Sender<bool>>,
}

impl PersonaRuntime {
    fn config_dir(&self, config: &Config) -> PathBuf {
        config.persona_dir(&self.name)
    }
}

/// A persona's own identity in one room, read once at startup from riverctl's
/// local storage. Routing never shells out for this: it is a pure lookup.
#[derive(Debug, Clone, Default)]
pub struct PersonaIdentity {
    pub verifying_key: Option<String>,
    pub member_id: Option<String>,
    pub nickname: Option<String>,
}

/// How many messages' reaction sets are remembered. River's reaction event
/// carries the message's *whole* reaction set, not the change, so the change
/// has to be worked out by comparing with the last state we saw. Bounded,
/// because a busy room would otherwise grow it forever.
const REACTION_MEMORY: usize = 2000;

/// The last reaction set seen for each message, per room.
#[derive(Default)]
struct ReactionState {
    states: HashMap<(String, String), BTreeMap<String, BTreeSet<String>>>,
    order: VecDeque<(String, String)>,
    capacity: usize,
}

impl ReactionState {
    fn new(capacity: usize) -> Self {
        Self {
            states: HashMap::new(),
            order: VecDeque::new(),
            capacity,
        }
    }

    /// Record `current` for a message and return the set it replaces (`None`
    /// the first time we see that message).
    fn observe(
        &mut self,
        room: &str,
        message_id: &str,
        current: BTreeMap<String, BTreeSet<String>>,
    ) -> Option<BTreeMap<String, BTreeSet<String>>> {
        let key = (room.to_string(), message_id.to_string());
        let previous = self.states.insert(key.clone(), current);
        if previous.is_none() {
            self.order.push_back(key);
            while self.order.len() > self.capacity {
                if let Some(old) = self.order.pop_front() {
                    self.states.remove(&old);
                }
            }
        }
        previous
    }
}

/// Read a reaction event's `reactors` into emoji -> reacting member ids. `None`
/// when the event carries no per-member detail, which is the case a bridge
/// cannot attribute to anyone and must report as a plain line instead.
fn reaction_reactors(fields: &events::MessageFields) -> Option<BTreeMap<String, BTreeSet<String>>> {
    let value = fields.reactors.as_ref()?;
    let map = value.as_object()?;
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (emoji, members) in map {
        let ids: BTreeSet<String> = match members {
            serde_json::Value::Array(rows) => rows
                .iter()
                .filter_map(|row| row.as_str().map(|s| s.to_string()))
                .collect(),
            // A single id rather than a list: tolerate it, some builds have.
            serde_json::Value::String(one) => BTreeSet::from([one.clone()]),
            _ => continue,
        };
        out.insert(emoji.clone(), ids);
    }
    Some(out)
}

/// What changed between two views of one message's reactions: which member
/// added which reaction, and which took one away.
///
/// Deterministic order (emoji, then member id, removals before additions) so a
/// test can assert on it and two runs of the same event agree.
pub fn reaction_deltas(
    previous: &BTreeMap<String, BTreeSet<String>>,
    current: &BTreeMap<String, BTreeSet<String>>,
) -> Vec<(String, String, bool)> {
    let mut removals: Vec<(String, String, bool)> = Vec::new();
    let mut additions: Vec<(String, String, bool)> = Vec::new();
    let emojis: BTreeSet<&String> = previous.keys().chain(current.keys()).collect();
    for emoji in emojis {
        let empty = BTreeSet::new();
        let before = previous.get(emoji).unwrap_or(&empty);
        let after = current.get(emoji).unwrap_or(&empty);
        for member in before.difference(after) {
            removals.push((emoji.clone(), member.clone(), true));
        }
        for member in after.difference(before) {
            additions.push((emoji.clone(), member.clone(), false));
        }
    }
    removals.append(&mut additions);
    removals
}

/// River announces every join by posting a message into the room, so a join
/// would otherwise appear on IRC twice: as the `JOIN` the gateway synthesises
/// from the room's membership, and as this message. Only this exact text is
/// treated as River's own announcement — anything else a member typed is a
/// member who typed it.
fn is_river_join_notice(content: &str) -> bool {
    content.trim().eq_ignore_ascii_case("joined the room")
}

/// A write into a room, resolved: see [`Bridge::mutation_context`].
struct MutationCtx {
    room: String,
    config_dir: PathBuf,
    persona: String,
    mode: PersonaMode,
}

pub struct Bridge {
    cfg: Arc<Config>,
    ctl: RiverCtl,
    catalog: Arc<RwLock<Catalog>>,
    irc: Arc<ServerHandle>,
    dedupe: Mutex<Dedupe>,
    personas: Mutex<HashMap<String, PersonaRuntime>>,
    /// persona -> room -> that persona's identity in the room.
    identities: RwLock<HashMap<String, HashMap<String, PersonaIdentity>>>,
    /// room owner key -> channel name, for events that only carry the room.
    room_channels: RwLock<HashMap<String, String>>,
    stream_tx: mpsc::Sender<StreamMsg>,
    /// Warnings to report on the control channel.
    status: Mutex<Vec<String>>,
    /// `riverctl --version`, read once: it cannot change while we run.
    version: RwLock<String>,
    /// The last reaction set seen for each message (see [`ReactionState`]).
    reactions: Mutex<ReactionState>,
}

/// What the bridge needs to hand back when it is constructed.
pub struct BridgeParts {
    pub bridge: Arc<Bridge>,
    pub streams: mpsc::Receiver<StreamMsg>,
}

impl Bridge {
    /// Wire a bridge up. Returns the pieces the caller has to drive: the bridge
    /// itself, plus the channels and stream handles it needs to be run.
    pub fn build(
        cfg: Arc<Config>,
        catalog: Arc<RwLock<Catalog>>,
        irc: Arc<ServerHandle>,
    ) -> BridgeParts {
        let ctl = RiverCtl::from_config(&cfg.river);
        let cfg_dedupe_capacity = cfg.server.recent_message_ids;
        let (stream_tx, stream_rx) = mpsc::channel(256);
        let bridge = Arc::new(Self {
            cfg,
            ctl,
            catalog,
            irc,
            dedupe: Mutex::new(Dedupe::new(cfg_dedupe_capacity)),
            personas: Mutex::new(HashMap::new()),
            identities: RwLock::new(HashMap::new()),
            room_channels: RwLock::new(HashMap::new()),
            stream_tx,
            status: Mutex::new(Vec::new()),
            version: RwLock::new("unknown".to_string()),
            reactions: Mutex::new(ReactionState::new(REACTION_MEMORY)),
        });
        BridgeParts {
            bridge,
            streams: stream_rx,
        }
    }

    /// Load the configuration into memory: resolve room handles, learn each
    /// persona's own identity per room, and read the rosters.
    pub async fn initialise(self: Arc<Self>) -> Result<()> {
        {
            let mut cats = self.catalog.write().unwrap_or_else(|e| e.into_inner());
            *cats = Catalog::default();
        }
        let mut personas = HashMap::new();
        let mut identities: HashMap<String, HashMap<String, PersonaIdentity>> = HashMap::new();
        for persona in self.cfg.enabled_personas() {
            let config_dir = self.cfg.persona_dir(&persona.name);
            crate::auth::secure_dir(&config_dir)?;
            let mut rooms = Vec::new();
            let mut per_room: HashMap<String, PersonaIdentity> = HashMap::new();
            for room in &persona.rooms {
                let resolved = self.resolve_room(&config_dir, &room.room).await?;
                // Offline read of the persona's own identity, so routing can
                // answer "is this member me?" without touching the network.
                match self.ctl.identity_whoami(&config_dir, &resolved).await {
                    Ok(who) => {
                        per_room.insert(
                            resolved.clone(),
                            PersonaIdentity {
                                verifying_key: who.verifying_key,
                                member_id: who.member_id,
                                nickname: who.nickname,
                            },
                        );
                    }
                    Err(e) => {
                        tracing::warn!(
                            persona = %persona.name,
                            room = %resolved,
                            "no River identity for this persona yet ({e}); run \
                             `river-irc-gateway identity import` to add one"
                        );
                    }
                }
                rooms.push((
                    RoomConfig {
                        room: resolved,
                        channel: room.channel.clone(),
                        send: room.send,
                    },
                    config_dir.clone(),
                ));
            }
            identities.insert(persona.name.clone(), per_room);
            personas.insert(
                persona.name.clone(),
                PersonaRuntime {
                    name: persona.name.clone(),
                    nick: persona.nick.clone(),
                    mode: persona.mode,
                    rooms,
                    sessions: HashSet::new(),
                    send_lock: Arc::new(Mutex::new(())),
                    shutdown: None,
                },
            );
        }
        {
            let mut guard = self.personas.lock().await;
            *guard = personas;
        }
        {
            let mut guard = self.identities.write().unwrap_or_else(|e| e.into_inner());
            *guard = identities;
        }
        {
            let version = self
                .ctl
                .version()
                .await
                .unwrap_or_else(|e| format!("unavailable ({e})"));
            let mut guard = self.version.write().unwrap_or_else(|e| e.into_inner());
            *guard = version;
        }
        self.refresh_catalog().await;
        Ok(())
    }

    /// Turn a room handle into the full owner key when needed.
    async fn resolve_room(&self, config_dir: &std::path::Path, room: &str) -> Result<String> {
        if room.len() >= 40 {
            return Ok(room.to_string());
        }
        match self.ctl.resolve_handle(config_dir, room).await {
            Ok(key) => {
                tracing::info!("resolved room handle {room} to {key}");
                Ok(key)
            }
            Err(e) => {
                // Keep the handle: better to fail loudly per-room later than
                // to refuse to start at all.
                tracing::warn!("could not resolve room handle {room}: {e}");
                Ok(room.to_string())
            }
        }
    }

    /// Start every persona's streams. The gateway is a bouncer: it tails the
    /// rooms whether or not anyone is connected over IRC, so a client that
    /// joins later sees a populated room rather than an empty shell.
    pub async fn start_streams(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();
        let names: Vec<String> = self.personas.lock().await.keys().cloned().collect();
        for name in names {
            if let Some(persona) = self.personas.lock().await.get_mut(&name) {
                let (tx, rx) = watch::channel(false);
                persona.shutdown = Some(tx);
                let rooms: Vec<(String, PathBuf)> = persona
                    .rooms
                    .iter()
                    .map(|(r, dir)| (r.room.clone(), dir.clone()))
                    .collect();
                for (room, dir) in rooms {
                    let spec = StreamSpec {
                        persona: name.clone(),
                        room,
                        config_dir: dir,
                        events: crate::river::riverctl::STREAM_EVENTS.to_string(),
                    };
                    let supervisor = StreamSupervisor::new(
                        self.ctl.clone(),
                        self.cfg.river.clone(),
                        self.stream_tx.clone(),
                    );
                    handles.push(supervisor.spawn(spec, rx.clone()));
                }
            }
        }
        handles
    }

    /// Stop every stream supervisor and start fresh ones.
    ///
    /// Needed when the *node* restarted: streams that ran through it are dead
    /// even though their processes are alive and reporting nothing, so nothing
    /// below this layer would ever notice.
    pub async fn restart_streams(self: &Arc<Self>) {
        {
            let personas = self.personas.lock().await;
            for persona in personas.values() {
                if let Some(tx) = &persona.shutdown {
                    let _ = tx.send(true);
                }
            }
        }
        // Let the supervisors kill their children. Restarting while an old
        // stream is still running would relay every event twice (the dedupe
        // ring catches messages, but not joins, edits or reactions).
        tokio::time::sleep(Duration::from_secs(2)).await;
        let handles = self.start_streams().await;
        // The old handles are finished by now; this only keeps the new ones
        // from being cancelled when the function returns.
        drop(handles);
    }

    /// Watch the Freenet node and repair the streams when it comes back.
    ///
    /// A live node is also probed, so the operator learns the node went away
    /// from the journal rather than from a quiet channel. While the node is
    /// down the streams are left alone: they fail fast, the supervisor reports
    /// it, and there is nothing to fix until the node answers again.
    pub async fn run_node_watchdog(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let secs = self.cfg.river.node_probe_interval_secs;
        if secs == 0 {
            tracing::info!("the node watchdog is disabled (node_probe_interval_secs = 0)");
            return;
        }
        let interval = Duration::from_secs(secs.max(5));
        let probe_dir = self.cfg.river.data_dir.clone();
        let mut node_down = false;
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { return; }
                }
                _ = tokio::time::sleep(interval) => {}
            }
            match self.ctl.websocket_probe(&probe_dir).await {
                Ok(()) => {
                    if node_down {
                        tracing::info!(
                            "the Freenet node is answering again; restarting every River stream \
                             (a stream that lived through a node restart never delivers anything \
                             again, whatever its process looks like)"
                        );
                        self.restart_streams().await;
                        node_down = false;
                    }
                }
                Err(e) => {
                    if !node_down {
                        tracing::warn!(
                            "the Freenet node is not answering its client API ({e}); River \
                             streams will deliver nothing until it returns"
                        );
                        node_down = true;
                    }
                }
            }
        }
    }

    /// Re-read every room's roster and name, and rebuild the catalog.
    pub async fn refresh_catalog(self: &Arc<Self>) {
        let snapshot: Vec<PersonaSnapshot> = {
            let personas = self.personas.lock().await;
            personas
                .values()
                .map(|p| {
                    (
                        p.name.clone(),
                        p.config_dir(&self.cfg),
                        p.rooms
                            .iter()
                            .map(|(r, _)| (r.room.clone(), r.send))
                            .collect(),
                    )
                })
                .collect()
        };

        let mut channels: Vec<ChannelEntry> = Vec::new();
        let mut room_channels = HashMap::new();
        let mut status: Vec<String> = Vec::new();

        for (persona_name, config_dir, rooms) in snapshot {
            // Room display names for this persona's store.
            let names: HashMap<String, String> = self
                .ctl
                .room_names(&config_dir)
                .await
                .unwrap_or_default()
                .into_iter()
                .collect();

            for (room, _send) in rooms {
                let room_name = names.get(&room).cloned().filter(|n| !n.is_empty());
                let channel = self.channel_name(&persona_name, &room, room_name.as_deref());
                room_channels.insert(room.clone(), channel.clone());

                let members = match self.ctl.member_list(&config_dir, &room).await {
                    Ok(rows) => rows,
                    Err(e) => {
                        status.push(format!("Room {room}: could not read the member list ({e})"));
                        Vec::new()
                    }
                };

                // Which personas are in this room (and under which nick)?
                let owners = self.personas_in_room(&room).await;

                let member_views =
                    self.build_members(&room, room_name.as_deref(), &members, &owners);

                match channels.iter_mut().find(|c| c.channel == channel) {
                    Some(existing) => {
                        if !existing.visible_to.contains(&persona_name) {
                            existing.visible_to.push(persona_name.clone());
                        }
                        if existing.members.is_empty() {
                            existing.members = member_views;
                        }
                    }
                    None => channels.push(ChannelEntry {
                        channel: channel.clone(),
                        room: room.clone(),
                        room_name: room_name.clone(),
                        topic: topic_for(room_name.as_deref(), &room),
                        visible_to: vec![persona_name.clone()],
                        anonymous: !self.cfg.server.require_auth,
                        members: member_views,
                    }),
                }
            }
        }

        channels.sort_by(|a, b| a.channel.cmp(&b.channel));
        for chan in &mut channels {
            chan.visible_to.sort();
        }

        {
            let mut guard = self
                .room_channels
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *guard = room_channels;
        }
        {
            let mut guard = self.catalog.write().unwrap_or_else(|e| e.into_inner());
            *guard = Catalog {
                channels,
                status: Vec::new(),
            };
        }
        *self.status.lock().await = status;
        self.refresh_status().await;
    }

    async fn personas_in_room(self: &Arc<Self>, room: &str) -> HashMap<String, String> {
        let personas = self.personas.lock().await;
        personas
            .values()
            .filter(|p| p.rooms.iter().any(|(r, _)| r.room == room))
            .map(|p| (p.name.clone(), p.nick.clone()))
            .collect()
    }

    fn channel_name(&self, persona: &str, room: &str, room_name: Option<&str>) -> String {
        // An explicit `channel` in the config wins.
        let personas = self.cfg.personas.iter().find(|p| p.name == persona);
        if let Some(p) = personas {
            if let Some(r) = p.rooms.iter().find(|r| r.room == room) {
                if let Some(chan) = &r.channel {
                    return chan.clone();
                }
            }
        }
        crate::config::derive_channel(room, room_name)
    }

    /// Build the IRC-safe, collision-free nickname list for a room.
    ///
    /// Order matters: members are sorted by verifying key so names do not
    /// shuffle between refreshes, and a persona's configured nickname always
    /// wins over a River nickname for the same member.
    fn build_members(
        &self,
        room: &str,
        room_name: Option<&str>,
        rows: &[crate::river::MemberRow],
        personas_in_room: &HashMap<String, String>,
    ) -> Vec<MemberView> {
        let identities = self.identities.read().unwrap_or_else(|e| e.into_inner());
        // persona -> its key in this room.
        let persona_keys: Vec<(&str, &str)> = personas_in_room
            .keys()
            .filter_map(|name| {
                let key = identities
                    .get(name)
                    .and_then(|rooms| rooms.get(room))
                    .and_then(|i| i.verifying_key.as_deref())?;
                Some((name.as_str(), key))
            })
            .collect();

        let mut sorted: Vec<&crate::river::MemberRow> = rows.iter().collect();
        sorted.sort_by(|a, b| {
            let a_key = a.verifying_key.clone().unwrap_or_default();
            let b_key = b.verifying_key.clone().unwrap_or_default();
            a_key.cmp(&b_key)
        });

        let mut used: HashMap<String, String> = HashMap::new();
        let mut out: Vec<MemberView> = Vec::new();
        for (i, row) in sorted.iter().enumerate() {
            let verifying_key = row.verifying_key.clone().unwrap_or_else(|| {
                format!(
                    "unknown-{}",
                    row.member_id.clone().unwrap_or_else(|| i.to_string())
                )
            });
            let member_id = row.member_id.clone().unwrap_or_default();
            let nickname = row.nickname.clone().unwrap_or_default();
            let persona = persona_keys
                .iter()
                .find(|(_, key)| **key == verifying_key)
                .map(|(name, _)| (*name).to_string());

            let preferred = match &persona {
                Some(name) => personas_in_room
                    .get(name)
                    .cloned()
                    .unwrap_or_else(|| name.clone()),
                None => {
                    if nickname.trim().is_empty() {
                        if member_id.is_empty() {
                            format!("user-{}", verifying_key.chars().take(6).collect::<String>())
                        } else {
                            member_id.clone()
                        }
                    } else {
                        nickname.clone()
                    }
                }
            };

            let base = crate::config::sanitize_nick(&preferred, &verifying_key);
            let mut nick = base.clone();
            let mut attempt = 0;
            while let Some(owner) = used.get(&irc_lower(&nick)) {
                if owner == &verifying_key {
                    break;
                }
                attempt += 1;
                let suffix = if attempt == 1 {
                    format!("-{}", member_id.chars().take(4).collect::<String>())
                } else {
                    format!("-{attempt}")
                };
                nick = format!("{base}{suffix}");
            }
            used.insert(irc_lower(&nick), verifying_key.clone());

            out.push(MemberView {
                verifying_key,
                member_id,
                nickname,
                nick,
                persona,
                room: room.to_string(),
                room_name: room_name.map(|s| s.to_string()),
                provisional: row.provisional.unwrap_or(false),
            });
        }
        out
    }

    async fn refresh_status(self: &Arc<Self>) {
        let version = self
            .version
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut lines = vec![
            format!("riverctl: {version}"),
            format!(
                "node: {}",
                self.cfg
                    .river
                    .node_url
                    .clone()
                    .unwrap_or_else(|| "riverctl default (ws://127.0.0.1:7509)".to_string())
            ),
        ];
        let personas = self.personas.lock().await;
        for persona in personas.values() {
            let rooms: Vec<String> = persona.rooms.iter().map(|(r, _)| r.room.clone()).collect();
            lines.push(format!(
                "persona `{}` ({} mode, nick {}): {} room(s)",
                persona.name,
                match persona.mode {
                    PersonaMode::Puppet => "puppet",
                    PersonaMode::Relay => "relay",
                },
                persona.nick,
                rooms.len()
            ));
        }
        drop(personas);
        let problems = self.status.lock().await.clone();
        lines.extend(problems);
        if let Ok(mut catalog) = self.catalog.write() {
            catalog.status = lines;
        }
    }

    // ---- requests ------------------------------------------------------

    pub async fn run_requests(self: Arc<Self>, mut rx: mpsc::Receiver<BridgeRequest>) {
        while let Some(req) = rx.recv().await {
            match req {
                BridgeRequest::AttachPersona {
                    persona,
                    conn,
                    reply,
                } => {
                    let result = self.attach(&persona, conn).await;
                    let _ = reply.send(result);
                }
                BridgeRequest::DetachPersona {
                    persona,
                    conn,
                    reply,
                } => {
                    self.detach(&persona, conn).await;
                    let _ = reply.send(());
                }
                BridgeRequest::Send {
                    persona,
                    conn,
                    channel,
                    nick,
                    text,
                    reply_to,
                    reply,
                } => {
                    let outcome = self
                        .send_like(&persona, conn, &channel, &nick, &text, reply_to.as_deref())
                        .await;
                    let _ = reply.send(outcome);
                }
                BridgeRequest::React {
                    persona,
                    channel,
                    target,
                    emoji,
                    remove,
                    reply,
                } => {
                    let outcome = self
                        .react(&persona, &channel, &target, &emoji, remove)
                        .await;
                    let _ = reply.send(outcome);
                }
                BridgeRequest::Edit {
                    persona,
                    channel,
                    target,
                    text,
                    reply,
                } => {
                    let outcome = self.edit(&persona, &channel, &target, &text).await;
                    let _ = reply.send(outcome);
                }
                BridgeRequest::Delete {
                    persona,
                    channel,
                    target,
                    reply,
                } => {
                    let outcome = self.delete(&persona, &channel, &target).await;
                    let _ = reply.send(outcome);
                }
            }
        }
    }

    async fn attach(&self, persona: &str, conn: u64) -> Result<Vec<String>, String> {
        let channels = {
            let mut personas = self.personas.lock().await;
            let runtime = personas
                .get_mut(persona)
                .ok_or_else(|| format!("no such persona `{persona}`"))?;
            runtime.sessions.insert(conn);
            runtime
                .rooms
                .iter()
                .map(|(r, _)| r.room.clone())
                .collect::<Vec<String>>()
        };
        let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
        Ok(channels
            .iter()
            .filter_map(|room| catalog.channel_by_room(room).map(|c| c.channel.clone()))
            .collect())
    }

    async fn detach(&self, persona: &str, conn: u64) {
        let mut personas = self.personas.lock().await;
        if let Some(runtime) = personas.get_mut(persona) {
            runtime.sessions.remove(&conn);
        }
    }

    /// Everything a write into a room needs: which room the channel is, whose
    /// River identity to write as, and the per-persona lock that serialises
    /// riverctl's load/modify/save cycle on a shared config dir.
    ///
    /// `Err` is the refusal to hand straight back to the client, so the checks
    /// live in one place instead of once per command.
    async fn mutation_context(
        &self,
        persona: &Option<String>,
        channel: &str,
    ) -> Result<(MutationCtx, tokio::sync::OwnedMutexGuard<()>), SendOutcome> {
        let lower = irc_lower(channel);
        let (room, allow_send, display) = {
            let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
            match catalog.channel(&lower) {
                Some(entry) => (entry.room.clone(), true, entry.channel.clone()),
                None => {
                    return Err(SendOutcome::Refused {
                        reason: format!("No such channel: {channel}"),
                    })
                }
            }
        };
        let Some(persona) = persona.clone() else {
            return Err(SendOutcome::Refused {
                reason: "This connection is read-only. Authenticate with a session token to send."
                    .to_string(),
            });
        };

        let (config_dir, send_enabled, mode) = {
            let personas = self.personas.lock().await;
            match personas.get(&persona) {
                Some(runtime) => {
                    let room_cfg = runtime.rooms.iter().find(|(r, _)| r.room == room);
                    let dir = runtime.config_dir(&self.cfg);
                    match room_cfg {
                        Some((cfg, _)) => (dir, cfg.send, runtime.mode),
                        None => (dir, false, runtime.mode),
                    }
                }
                None => {
                    return Err(SendOutcome::Refused {
                        reason: format!("Persona `{persona}` is not configured"),
                    })
                }
            }
        };
        if !allow_send || !send_enabled {
            return Err(SendOutcome::Refused {
                reason: format!("{display} is read-only in this configuration"),
            });
        }

        let lock = {
            let personas = self.personas.lock().await;
            personas.get(&persona).map(|p| p.send_lock.clone())
        };
        let guard = match lock {
            Some(l) => l.lock_owned().await,
            None => {
                return Err(SendOutcome::Refused {
                    reason: "Persona vanished".to_string(),
                })
            }
        };

        Ok((
            MutationCtx {
                room,
                config_dir,
                persona,
                mode,
            },
            guard,
        ))
    }

    /// Send a message, optionally as a River reply to `reply_to`.
    async fn send_like(
        &self,
        persona: &Option<String>,
        conn: u64,
        channel: &str,
        nick: &str,
        text: &str,
        reply_to: Option<&str>,
    ) -> SendOutcome {
        let (ctx, _guard) = match self.mutation_context(persona, channel).await {
            Ok(pair) => pair,
            Err(outcome) => return outcome,
        };

        // In relay mode the persona speaks for several IRC nicks, so the nick
        // goes into the text; the room's other members need to know who spoke.
        let body = match ctx.mode {
            PersonaMode::Puppet => text.to_string(),
            PersonaMode::Relay => format!("<{nick}> {text}"),
        };

        let result = match reply_to {
            Some(target) => {
                self.ctl
                    .reply_message(&ctx.config_dir, &ctx.room, target, &body)
                    .await
            }
            None => {
                self.ctl
                    .send_message(&ctx.config_dir, &ctx.room, &body)
                    .await
            }
        };

        match result {
            Ok(message_id) => {
                if let Some(id) = &message_id {
                    // The echo that this send triggers goes to *every* session
                    // of the persona, not just the one that typed it, so note
                    // them all: otherwise a second client prints the message
                    // twice, once from the echo and once from River.
                    let sessions: Vec<u64> = {
                        let personas = self.personas.lock().await;
                        personas
                            .get(&ctx.persona)
                            .map(|p| p.sessions.iter().copied().collect())
                            .unwrap_or_default()
                    };
                    let mut dedupe = self.dedupe.lock().await;
                    dedupe.note_own(&ctx.room, id, conn);
                    for session in sessions {
                        dedupe.note_own(&ctx.room, id, session);
                    }
                } else {
                    tracing::debug!("riverctl send returned no message id; the echo may repeat");
                }
                SendOutcome::Sent { message_id }
            }
            Err(e) => SendOutcome::Refused {
                reason: format!("River refused the message: {e}"),
            },
        }
    }

    /// Add or remove one of this persona's own reactions to a message.
    async fn react(
        &self,
        persona: &Option<String>,
        channel: &str,
        target: &str,
        emoji: &str,
        remove: bool,
    ) -> SendOutcome {
        let (ctx, _guard) = match self.mutation_context(persona, channel).await {
            Ok(pair) => pair,
            Err(outcome) => return outcome,
        };
        let result = if remove {
            self.ctl
                .unreact(&ctx.config_dir, &ctx.room, target, emoji)
                .await
        } else {
            self.ctl
                .react(&ctx.config_dir, &ctx.room, target, emoji)
                .await
        };
        match result {
            Ok(()) => SendOutcome::Sent { message_id: None },
            Err(e) => SendOutcome::Refused {
                reason: format!("River refused the reaction: {e}"),
            },
        }
    }

    /// Replace the text of a message this persona sent. River refuses edits to
    /// anyone else's, and says so; that refusal is what the client is told.
    async fn edit(
        &self,
        persona: &Option<String>,
        channel: &str,
        target: &str,
        text: &str,
    ) -> SendOutcome {
        let (ctx, _guard) = match self.mutation_context(persona, channel).await {
            Ok(pair) => pair,
            Err(outcome) => return outcome,
        };
        match self
            .ctl
            .edit_message(&ctx.config_dir, &ctx.room, target, text)
            .await
        {
            Ok(()) => SendOutcome::Sent { message_id: None },
            Err(e) => SendOutcome::Refused {
                reason: format!("River refused the edit: {e}"),
            },
        }
    }

    /// Delete a message this persona sent.
    async fn delete(&self, persona: &Option<String>, channel: &str, target: &str) -> SendOutcome {
        let (ctx, _guard) = match self.mutation_context(persona, channel).await {
            Ok(pair) => pair,
            Err(outcome) => return outcome,
        };
        match self
            .ctl
            .delete_message(&ctx.config_dir, &ctx.room, target)
            .await
        {
            Ok(()) => SendOutcome::Sent { message_id: None },
            Err(e) => SendOutcome::Refused {
                reason: format!("River refused the deletion: {e}"),
            },
        }
    }

    // ---- stream events -------------------------------------------------

    pub async fn run_streams(self: Arc<Self>, mut rx: mpsc::Receiver<StreamMsg>) {
        while let Some(msg) = rx.recv().await {
            match msg {
                StreamMsg::Event {
                    persona,
                    room,
                    event,
                } => {
                    // Handle each event in its own awaited task: ordering is
                    // preserved (we wait for it), but a panic in one event
                    // cannot take the whole stream pipeline down. Before this,
                    // a single panic ended run_streams, its receiver dropped,
                    // and every supervisor then exited silently — the gateway
                    // stopped relaying with nothing in the log.
                    let this = self.clone();
                    let p = persona.clone();
                    let r = room.clone();
                    let worker =
                        tokio::spawn(async move { this.handle_event(&p, &r, *event).await });
                    match worker.await {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => {
                            tracing::warn!(persona, room, "handling a River event failed: {e}")
                        }
                        Err(panic) => {
                            tracing::error!(
                                persona,
                                room,
                                "handling a River event panicked: {panic}; continuing"
                            );
                            // A panic may have poisoned a lock we were
                            // holding; try to recover the view of River.
                            self.refresh_catalog().await;
                        }
                    }
                }
                StreamMsg::Started { persona, room } => {
                    tracing::info!(persona, room, "River stream started");
                }
                StreamMsg::BadLine {
                    persona,
                    room,
                    line,
                    error,
                } => {
                    tracing::warn!(persona, room, "unusable stream line ({error}): {line}");
                }
                StreamMsg::Exited {
                    persona,
                    room,
                    code,
                    uptime,
                    rapid_failures,
                    stderr_tail,
                    storm,
                    recycled,
                } => {
                    let expected = code == Some(75);
                    if recycled {
                        tracing::info!(
                            persona,
                            room,
                            uptime_secs = uptime.as_secs(),
                            "recycling the River stream at its age bound (a fresh connection \
                             is how a stream deafened by a node restart comes back)"
                        );
                    } else if expected {
                        tracing::info!(
                            persona,
                            room,
                            "riverctl exited 75 (River re-keyed the room); restarting"
                        );
                    } else {
                        tracing::warn!(
                            persona,
                            room,
                            code = ?code,
                            uptime_secs = uptime.as_secs(),
                            "River stream ended; restarting"
                        );
                    }
                    if storm {
                        let mut text = format!(
                            "River stream for room {} (persona {}) keeps failing after {rapid_failures} tries.",
                            short_room(&room),
                            persona
                        );
                        if let Some(last) = stderr_tail.last() {
                            text.push_str(&format!(" Last error: {}", last.trim()));
                        }
                        text.push_str(
                            " Check that the Freenet node is reachable and that riverctl is up to date.",
                        );
                        self.irc.try_send(BridgeCommand::ControlNotice { text });
                    }
                    // A stream restarting means we may have missed events:
                    // re-read the roster so the channel is not stale.
                    self.refresh_catalog().await;
                }
            }
        }
    }

    async fn handle_event(
        self: &Arc<Self>,
        persona: &str,
        room: &str,
        event: RiverEvent,
    ) -> Result<()> {
        let channel = {
            let map = self.room_channels.read().unwrap_or_else(|e| e.into_inner());
            map.get(room).cloned()
        };
        // Fall back to a derived name if the room is not in the catalog yet.
        let channel = channel.unwrap_or_else(|| crate::config::derive_channel(room, None));

        match event {
            RiverEvent::Message(fields) => {
                let id = fields.message_id.clone().unwrap_or_default();
                if !id.is_empty() {
                    let mut dedupe = self.dedupe.lock().await;
                    if dedupe.already_seen(room, &id) {
                        tracing::debug!(
                            room,
                            id,
                            "dropping a duplicate message from a second stream"
                        );
                        return Ok(());
                    }
                }
                let author_key = fields.author_verifying_key.clone();
                // River posts a message into the room whenever someone joins,
                // and the gateway already turns the membership change into a
                // JOIN: relaying the message as well says it twice.
                if self.cfg.river.suppress_join_messages
                    && is_river_join_notice(fields.content.as_deref().unwrap_or(""))
                {
                    tracing::debug!(
                        room,
                        id,
                        "dropping River's own join announcement (the membership event is the JOIN)"
                    );
                    return Ok(());
                }
                // A message can arrive carrying its reactions (the replay after
                // a stream restart does). Record that as this message's
                // baseline, so the next reaction event is diffed against what
                // the client was already shown instead of re-announcing
                // reactions it has seen.
                if !id.is_empty() {
                    if let Some(current) = reaction_reactors(&fields) {
                        self.reactions.lock().await.observe(room, &id, current);
                    }
                }
                let spec = self.spec_for(
                    &channel,
                    author_key.as_deref(),
                    fields.author.as_deref(),
                    fields.nickname.as_deref(),
                );
                // Every session that already got the local echo is skipped: with
                // two clients on the same persona (say a laptop and a phone),
                // the sender's client is not the only one that has the message.
                let skip: HashSet<u64> = {
                    let mut dedupe = self.dedupe.lock().await;
                    if id.is_empty() {
                        HashSet::new()
                    } else {
                        dedupe.take_own(room, &id).unwrap_or_default()
                    }
                };
                self.irc
                    .send(BridgeCommand::RiverMessage {
                        channel,
                        from: spec,
                        text: fields.content.clone().unwrap_or_default(),
                        time: fields
                            .timestamp
                            .as_ref()
                            .and_then(events::timestamp_display),
                        msgid: if id.is_empty() { None } else { Some(id) },
                        reply_to: fields.reply_to.as_ref().and_then(|r| r.message_id.clone()),
                        skip_conns: skip,
                    })
                    .await;
                let _ = persona;
            }
            RiverEvent::Edit(fields) => {
                let id = fields.message_id.clone().unwrap_or_default();
                let spec = self.spec_for(
                    &channel,
                    fields.author_verifying_key.as_deref(),
                    fields.author.as_deref(),
                    fields.nickname.as_deref(),
                );
                let content = fields.content.clone().unwrap_or_default();
                let notice = format!("{} edited message {}: {content}", spec.nick, short_id(&id));
                if id.is_empty() {
                    // Nothing to attach the replacement to, so the readable
                    // line is all a client can get.
                    self.irc
                        .send(BridgeCommand::RiverEvent {
                            channel,
                            from: None,
                            text: notice,
                        })
                        .await;
                } else {
                    self.irc
                        .send(BridgeCommand::RiverEdit {
                            channel,
                            from: spec,
                            target: id,
                            text: content,
                            time: fields
                                .timestamp
                                .as_ref()
                                .and_then(events::timestamp_display),
                            notice: Some(notice),
                        })
                        .await;
                }
            }
            RiverEvent::Delete(fields) => {
                let id = fields.message_id.clone().unwrap_or_default();
                let spec = self.spec_for(
                    &channel,
                    fields.author_verifying_key.as_deref(),
                    fields.author.as_deref(),
                    fields.nickname.as_deref(),
                );
                let notice = format!("{} deleted message {}", spec.nick, short_id(&id));
                if id.is_empty() {
                    self.irc
                        .send(BridgeCommand::RiverEvent {
                            channel,
                            from: None,
                            text: notice,
                        })
                        .await;
                } else {
                    self.irc
                        .send(BridgeCommand::RiverRedact {
                            channel,
                            from: spec,
                            target: id,
                            reason: "deleted in River".to_string(),
                            notice: Some(notice),
                        })
                        .await;
                }
            }
            RiverEvent::Reaction(fields) => {
                let id = fields.message_id.clone().unwrap_or_default();
                // On a reaction event, `author` names whoever wrote the message
                // being reacted to, not whoever reacted: riverctl is explicit
                // about this, so the reacting member comes from `reactors`.
                let who = self.nick_for(
                    &channel,
                    fields.author_verifying_key.as_deref(),
                    fields.author.as_deref(),
                    fields.nickname.as_deref(),
                );
                let rendered = fields
                    .reactions
                    .as_ref()
                    .and_then(events::render_reactions)
                    .unwrap_or_else(|| "no reactions".to_string());
                let notice = format!(
                    "Reactions on {who}'s message ({}): {rendered}",
                    short_id(&id)
                );

                // River sends the message's whole reaction set, so the change is
                // what it differs from by. No baseline (the first reaction seen
                // for a message) counts as "nothing was there", so a reaction to
                // a message this gateway never watched is still reported.
                let deltas = match (reaction_reactors(&fields), id.is_empty()) {
                    (Some(current), false) => {
                        let empty = BTreeMap::new();
                        let previous =
                            self.reactions
                                .lock()
                                .await
                                .observe(room, &id, current.clone());
                        let previous = previous.as_ref().unwrap_or(&empty);
                        reaction_deltas(previous, &current)
                    }
                    _ => Vec::new(),
                };

                if deltas.is_empty() {
                    // Nothing attributable (no per-member detail, or nothing
                    // changed), so the readable summary is all there is.
                    self.irc
                        .send(BridgeCommand::RiverEvent {
                            channel,
                            from: None,
                            text: notice,
                        })
                        .await;
                } else {
                    let mut first = true;
                    for (emoji, member, remove) in deltas {
                        let spec = self.spec_for(&channel, None, Some(&member), None);
                        self.irc
                            .send(BridgeCommand::RiverReaction {
                                channel: channel.clone(),
                                from: spec,
                                target: id.clone(),
                                emoji,
                                remove,
                                // One summary line per event, so a client that
                                // cannot render the tag still sees the change
                                // once rather than once per reactor.
                                notice: first.then(|| notice.clone()),
                            })
                            .await;
                        first = false;
                    }
                }
            }
            RiverEvent::MemberAdded(fields) => {
                let key = fields.member_verifying_key.clone().unwrap_or_default();
                let persona_owner = self.persona_for_key(room, &key);
                let spec = match &persona_owner {
                    Some(name) => self.spec_for_persona(name),
                    None => {
                        let nick = crate::config::sanitize_nick(
                            fields.nickname.as_deref().unwrap_or(""),
                            &key,
                        );
                        NickSpec::new(nick, member_user(fields.member.as_deref()), "river.gateway")
                    }
                };
                if persona_owner.is_none() {
                    self.irc
                        .send(BridgeCommand::RiverJoin {
                            channel: channel.clone(),
                            who: spec,
                        })
                        .await;
                }
                // The roster is the source of truth for names; refresh it.
                self.refresh_catalog().await;
            }
            RiverEvent::MemberRemoved(fields) => {
                let key = fields.member_verifying_key.clone().unwrap_or_default();
                let persona_owner = self.persona_for_key(room, &key);
                if persona_owner.is_none() {
                    let nick = crate::config::sanitize_nick(
                        fields.nickname.as_deref().unwrap_or(""),
                        &key,
                    );
                    let reason = match fields.reason.as_deref() {
                        Some("banned") => "banned in River",
                        _ => "left the room",
                    };
                    self.irc
                        .send(BridgeCommand::RiverPart {
                            channel: channel.clone(),
                            who: NickSpec::new(
                                nick,
                                member_user(fields.member.as_deref()),
                                "river.gateway",
                            ),
                            reason: reason.to_string(),
                        })
                        .await;
                }
                self.refresh_catalog().await;
            }
            RiverEvent::NicknameChanged(fields) => {
                let key = fields.member_verifying_key.clone().unwrap_or_default();
                if self.persona_for_key(room, &key).is_none() {
                    let old = crate::config::sanitize_nick(
                        fields.previous_nickname.as_deref().unwrap_or(""),
                        &key,
                    );
                    let new = crate::config::sanitize_nick(
                        fields.nickname.as_deref().unwrap_or(""),
                        &key,
                    );
                    self.irc
                        .send(BridgeCommand::RiverNick {
                            channel: channel.clone(),
                            who: NickSpec::new(
                                new,
                                member_user(fields.member.as_deref()),
                                "river.gateway",
                            ),
                            old_nick: old,
                        })
                        .await;
                }
                self.refresh_catalog().await;
            }
            RiverEvent::BanAdded(fields) => {
                let target = self.nick_for(
                    &channel,
                    fields.banned_member_verifying_key.as_deref(),
                    fields.banned_member.as_deref(),
                    None,
                );
                let by = self.nick_for(
                    &channel,
                    fields.banned_by_verifying_key.as_deref(),
                    fields.banned_by.as_deref(),
                    None,
                );
                let note = if fields.effective {
                    format!("{by} banned {target} from the room")
                } else {
                    format!("{by} banned {target} (no effect: the ban does not remove them)")
                };
                self.irc
                    .send(BridgeCommand::RiverEvent {
                        channel,
                        from: None,
                        text: note,
                    })
                    .await;
            }
            RiverEvent::BanRemoved(fields) => {
                let target = self.nick_for(
                    &channel,
                    fields.banned_member_verifying_key.as_deref(),
                    fields.banned_member.as_deref(),
                    None,
                );
                self.irc
                    .send(BridgeCommand::RiverEvent {
                        channel,
                        from: None,
                        text: format!("The ban on {target} is no longer in the room's ban list"),
                    })
                    .await;
            }
            RiverEvent::ConfigChanged(_) => {
                // The room's name may have changed, which changes the topic.
                self.refresh_catalog().await;
                let topic = {
                    let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
                    catalog
                        .channel(&irc_lower(&channel))
                        .map(|c| c.topic.clone())
                        .unwrap_or_default()
                };
                if !topic.is_empty() {
                    self.irc
                        .send(BridgeCommand::RiverTopic { channel, topic })
                        .await;
                }
            }
            RiverEvent::Unknown { kind } => {
                tracing::debug!(kind, "ignoring an event kind this build does not know");
            }
        }
        Ok(())
    }

    /// The `nick!user@host` for a River member, falling back to something
    /// stable and honest when the member is not in the roster (someone who
    /// left the room, or a member the roster read has not caught up with).
    fn spec_for(
        &self,
        channel: &str,
        verifying_key: Option<&str>,
        member_id: Option<&str>,
        nickname: Option<&str>,
    ) -> NickSpec {
        let lower = irc_lower(channel);
        if let Some(key) = verifying_key {
            let catalog = self.catalog.read().unwrap_or_else(|e| e.into_inner());
            if let Some(member) = catalog.member_by_key(&lower, key) {
                return member_spec(member);
            }
        }
        let seed = verifying_key.unwrap_or(member_id.unwrap_or(""));
        let nick = crate::config::sanitize_nick(nickname.unwrap_or(""), seed);
        NickSpec::new(nick, member_user(member_id), "river.gateway")
    }

    fn nick_for(
        &self,
        channel: &str,
        verifying_key: Option<&str>,
        member_id: Option<&str>,
        nickname: Option<&str>,
    ) -> String {
        self.spec_for(channel, verifying_key, member_id, nickname)
            .nick
    }

    fn spec_for_persona(&self, persona: &str) -> NickSpec {
        let nick = self
            .cfg
            .persona(persona)
            .map(|p| p.nick.clone())
            .unwrap_or_else(|| persona.to_string());
        NickSpec::new(nick, format!("~{persona}"), "river.gateway")
    }

    /// Which persona (if any) owns a given River key in a room. A pure lookup:
    /// no riverctl call, because this runs on every membership event.
    fn persona_for_key(&self, room: &str, key: &str) -> Option<String> {
        if key.is_empty() {
            return None;
        }
        let identities = self.identities.read().unwrap_or_else(|e| e.into_inner());
        identities.iter().find_map(|(persona, rooms)| {
            let matches = rooms
                .get(room)
                .and_then(|i| i.verifying_key.as_deref())
                .map(|k| k == key)
                .unwrap_or(false);
            matches.then(|| persona.clone())
        })
    }
}

fn member_spec(member: &MemberView) -> NickSpec {
    NickSpec::new(
        member.nick.clone(),
        member_user(Some(&member.member_id)),
        "river.gateway",
    )
}

fn member_user(member_id: Option<&str>) -> String {
    match member_id {
        Some(id) if !id.is_empty() => format!("~{}", &id.chars().take(8).collect::<String>()),
        _ => "~member".to_string(),
    }
}

fn topic_for(room_name: Option<&str>, room: &str) -> String {
    match room_name {
        Some(name) if !name.is_empty() => format!(
            "River room \"{name}\" on Freenet (owner key {}...)",
            &room.chars().take(10).collect::<String>()
        ),
        _ => format!(
            "River room on Freenet (owner key {}...)",
            &room.chars().take(10).collect::<String>()
        ),
    }
}

fn short_id(id: &str) -> String {
    if id.is_empty() {
        "?".to_string()
    } else {
        format!("#{}", id.chars().take(8).collect::<String>())
    }
}

fn short_room(room: &str) -> String {
    format!("{}...", &room.chars().take(12).collect::<String>())
}

/// Connect the pieces and keep the catalog fresh.
pub fn spawn_refresh_loop(
    bridge: Arc<Bridge>,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let interval = Duration::from_secs(bridge.cfg.river.roster_refresh_secs.max(30));
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { break; }
                }
                _ = tokio::time::sleep(interval) => {
                    bridge.refresh_catalog().await;
                }
            }
        }
    })
}

/// Wait for the shutdown signal, used by `serve`.
pub async fn wait_for_shutdown(mut rx: watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedupe_reports_repeats_and_forgets_the_oldest() {
        let mut dedupe = Dedupe::new(16);
        assert!(!dedupe.already_seen("R", "1"));
        assert!(dedupe.already_seen("R", "1"));
        assert!(!dedupe.already_seen("R2", "1"), "ids are per room");
        for i in 0..64 {
            dedupe.already_seen("R", &format!("m{i}"));
        }
        // The ring holds the newest 16, so the newest is remembered and the
        // oldest has been evicted.
        assert!(dedupe.already_seen("R", "m63"));
        assert!(!dedupe.already_seen("R", "m0"));
    }

    #[test]
    fn dedupe_remembers_our_own_echoes() {
        let mut dedupe = Dedupe::new(16);
        dedupe.note_own("R", "42", 7);
        dedupe.note_own("R", "42", 9);
        let conns = dedupe.take_own("R", "42").unwrap();
        assert!(conns.contains(&7) && conns.contains(&9));
        assert!(dedupe.take_own("R", "42").is_none(), "taken once");
    }

    #[test]
    fn topic_names_the_room() {
        let topic = topic_for(Some("Lounge"), "ABCDEFGHIJKLMNOP");
        assert!(topic.contains("Lounge"));
        assert!(topic.contains("ABCDEFGHIJ"));
    }

    #[test]
    fn topic_works_without_a_name() {
        assert!(topic_for(None, "ABCDEFGHIJKLMNOP").contains("River room on Freenet"));
    }

    #[test]
    fn short_id_is_readable() {
        assert_eq!(short_id("1234567890"), "#12345678");
        assert_eq!(short_id(""), "?");
    }

    #[test]
    fn member_user_truncates_to_the_eight_character_id() {
        assert_eq!(member_user(Some("abcd1234efgh")), "~abcd1234");
        assert_eq!(member_user(None), "~member");
    }

    #[test]
    fn catalog_visibility_follows_the_persona() {
        let catalog = Catalog {
            channels: vec![ChannelEntry {
                channel: "#river-a-1234".into(),
                room: "ROOM".into(),
                room_name: Some("A".into()),
                topic: String::new(),
                visible_to: vec!["sam".into()],
                anonymous: false,
                members: vec![],
            }],
            status: vec![],
        };
        assert!(catalog.visible_to("#river-a-1234", Some("sam")));
        assert!(!catalog.visible_to("#river-a-1234", Some("mom")));
        assert!(!catalog.visible_to("#river-a-1234", None));
        assert!(!catalog.visible_to("#nope", Some("sam")));
    }

    #[test]
    fn river_join_announcements_are_not_replayed_as_messages() {
        assert!(is_river_join_notice("joined the room"));
        assert!(is_river_join_notice("  Joined The Room  "));
        // A member talking about joining is a member talking.
        assert!(!is_river_join_notice("I joined the room"));
        assert!(!is_river_join_notice("joined the room, and here is why"));
        assert!(!is_river_join_notice(""));
        assert!(!is_river_join_notice("hello"));
    }

    fn with_reactors(rows: serde_json::Value) -> events::MessageFields {
        events::MessageFields {
            reactors: Some(rows),
            ..Default::default()
        }
    }

    #[test]
    fn reaction_reactors_reads_member_ids_per_emoji() {
        let fields = with_reactors(serde_json::json!({"👍": ["id1", "id2"]}));
        let map = reaction_reactors(&fields).expect("per-member detail");
        assert_eq!(
            map.get("👍").cloned().unwrap(),
            BTreeSet::from(["id1".to_string(), "id2".to_string()])
        );

        // A single id where a list is expected: tolerated, not dropped.
        let fields = with_reactors(serde_json::json!({"👍": "id1"}));
        assert_eq!(
            reaction_reactors(&fields)
                .unwrap()
                .get("👍")
                .cloned()
                .unwrap(),
            BTreeSet::from(["id1".to_string()])
        );

        // Nothing per-member, and no field at all: both mean "cannot attribute".
        let fields = with_reactors(serde_json::json!({"👍": 3}));
        assert!(reaction_reactors(&fields).unwrap().is_empty());
        assert!(reaction_reactors(&events::MessageFields::default()).is_none());
    }

    #[test]
    fn reaction_deltas_put_removals_before_additions() {
        let set =
            |ids: &[&str]| -> BTreeSet<String> { ids.iter().map(|s| s.to_string()).collect() };
        let previous = BTreeMap::from([("👍".to_string(), set(&["a", "b"]))]);
        let current = BTreeMap::from([("👍".to_string(), set(&["b", "c"]))]);
        assert_eq!(
            reaction_deltas(&previous, &current),
            vec![
                ("👍".to_string(), "a".to_string(), true),
                ("👍".to_string(), "c".to_string(), false),
            ]
        );
    }

    #[test]
    fn first_sight_of_a_message_has_no_deltas_to_report() {
        let empty = BTreeMap::new();
        let current = BTreeMap::from([("🎉".to_string(), BTreeSet::from(["a".to_string()]))]);
        // A message the gateway never saw a reaction for: the caller treats the
        // missing baseline as "nothing was there", so the one reaction shows up.
        assert_eq!(
            reaction_deltas(&empty, &current),
            vec![("🎉".to_string(), "a".to_string(), false)]
        );
    }

    #[test]
    fn reaction_state_remembers_per_message_and_forgets_the_oldest() {
        let mut state = ReactionState::new(2);
        let one = BTreeMap::from([("👍".to_string(), BTreeSet::from(["a".to_string()]))]);
        let two = BTreeMap::from([(
            "👍".to_string(),
            BTreeSet::from(["a".to_string(), "b".to_string()]),
        )]);
        assert!(
            state.observe("ROOM", "m1", one.clone()).is_none(),
            "the first sight of a message has no baseline"
        );
        assert_eq!(
            state.observe("ROOM", "m1", two).unwrap(),
            one,
            "the second sighting gets the first as its baseline"
        );
        assert!(state.observe("ROOM", "m2", one.clone()).is_none());
        assert!(
            state.observe("ROOM", "m3", one.clone()).is_none(),
            "a third message pushes the oldest out of the ring"
        );
        assert!(
            state.observe("ROOM", "m1", one).is_none(),
            "the evicted message has lost its baseline"
        );
    }
}
