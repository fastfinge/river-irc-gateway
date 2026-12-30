//! Everything that is not `serve`: setting a deployment up, minting session
//! tokens, moving River identities, and checking that it all hangs together.
//!
//! Output here is plain text with no boxes or colour, and every command prints
//! what it changed and what to do next. These commands are the only supported
//! way to touch a live deployment's state, so they are deliberately chatty.

use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};

use crate::auth::{secure_dir, TokenStore, TOKEN_PREFIX};
use crate::config::{Config, PersonaConfig, PersonaMode, RoomConfig};
use crate::river::RiverCtl;

// ---------------------------------------------------------------------------
// Config file editing
// ---------------------------------------------------------------------------

const MANAGED_HEADER: &str =
    "# Managed by `river-irc-gateway`. Comments and layout are preserved by\n\
                              # edits from this tool; hand edits are fine and never overwritten.\n";

/// Append a `[[persona]]` block, preserving everything already in the file.
pub fn append_persona_block(path: &Path, block: &str) -> Result<()> {
    let mut text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    if !text.ends_with('\n') {
        text.push('\n');
    }
    text.push('\n');
    text.push_str(block.trim_end());
    text.push('\n');
    std::fs::write(path, text).with_context(|| format!("writing {}", path.display()))?;
    Ok(())
}

/// Remove the `[[persona]]` block whose `name` matches. Returns whether one
/// was found. Other sections and comments are left byte-for-byte alone.
pub fn remove_persona_block(text: &str, name: &str) -> (String, bool) {
    let mut out = String::new();
    let mut removed = false;
    for chunk in split_sections(text) {
        let is_persona = chunk
            .lines()
            .next()
            .map(|l| l.trim() == "[[persona]]")
            .unwrap_or(false);
        if is_persona && chunk.lines().any(|l| persona_name_matches(l, name)) {
            removed = true;
            continue;
        }
        out.push_str(&chunk);
    }
    // Tidy the seam left behind: never more than one blank line in a row.
    let mut tidied = String::with_capacity(out.len());
    let mut blanks = 0;
    for line in out.lines() {
        if line.trim().is_empty() {
            blanks += 1;
            if blanks > 1 {
                continue;
            }
        } else {
            blanks = 0;
        }
        tidied.push_str(line);
        tidied.push('\n');
    }
    (tidied, removed)
}

/// Split a TOML file into a leading preamble plus one chunk per table header.
fn split_sections(text: &str) -> Vec<String> {
    let mut chunks: Vec<String> = Vec::new();
    let mut current = String::new();
    for line in text.lines() {
        let trimmed = line.trim_start();
        let is_header = trimmed.starts_with('[');
        if is_header && !current.trim().is_empty() {
            chunks.push(std::mem::take(&mut current));
        }
        current.push_str(line);
        current.push('\n');
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

fn persona_name_matches(line: &str, name: &str) -> bool {
    let line = line.trim();
    let Some(rest) = line.strip_prefix("name") else {
        return false;
    };
    let Some(rest) = rest.trim_start().strip_prefix('=') else {
        return false;
    };
    let value = rest.trim().trim_matches('"').trim_matches('\'');
    value == name
}

/// Render one persona as a TOML block.
pub fn persona_block(
    name: &str,
    nick: &str,
    mode: PersonaMode,
    rooms: &[(String, Option<String>, bool)],
    auto_join: bool,
    single_session: bool,
) -> String {
    let mut out = String::new();
    out.push_str("[[persona]]\n");
    out.push_str(&format!("name = \"{name}\"\n"));
    out.push_str(&format!("nick = \"{nick}\"\n"));
    out.push_str(&format!(
        "mode = \"{}\"\n",
        match mode {
            PersonaMode::Puppet => "puppet",
            PersonaMode::Relay => "relay",
        }
    ));
    if !auto_join {
        out.push_str("auto_join = false\n");
    }
    if single_session {
        out.push_str("single_session = true\n");
    }
    for (room, channel, send) in rooms {
        out.push_str("room = [{ room = \"");
        out.push_str(room);
        out.push('"');
        if let Some(chan) = channel {
            out.push_str(&format!(", channel = \"{chan}\""));
        }
        if !send {
            out.push_str(", send = false");
        }
        out.push_str(" }]\n");
    }
    out
}

// ---------------------------------------------------------------------------
// Config lifecycle
// ---------------------------------------------------------------------------

pub fn config_init(path: &Path, force: bool) -> Result<()> {
    if path.exists() && !force {
        bail!(
            "{} already exists; pass --force to overwrite it",
            path.display()
        );
    }
    Config::write_example(path)?;
    println!("Wrote {}", path.display());
    println!("Next: edit it to add a [[persona]] and its rooms, then run:");
    println!("  river-irc-gateway doctor --config {}", path.display());
    Ok(())
}

// ---------------------------------------------------------------------------
// Tokens
// ---------------------------------------------------------------------------

pub fn token_add(cfg: &Config, persona: &str, label: &str) -> Result<()> {
    let persona_cfg = cfg
        .persona(persona)
        .ok_or_else(|| anyhow!("no persona named `{persona}` in the config"))?;
    let path = cfg.token_store_path();
    let mut store = TokenStore::load(&path)?;
    let token = store.mint(&persona_cfg.name, label)?;
    store.save(&path)?;
    println!("Session token for persona `{persona}` (label: {label}):");
    println!();
    println!("  {token}");
    println!();
    println!("This is the only time it is shown: only its hash is stored.");
    println!("Use it as your IRC server password:");
    println!("  /server <host> 6667 <password>");
    println!("or with SASL PLAIN (any username, this token as the password).");
    println!("Revoke it later with `river-irc-gateway token revoke`.");
    Ok(())
}

pub fn token_list(cfg: &Config, persona: Option<&str>) -> Result<()> {
    let store = TokenStore::load(&cfg.token_store_path())?;
    let mut rows = 0;
    for entry in &store.tokens {
        if let Some(p) = persona {
            if entry.persona != p {
                continue;
            }
        }
        if entry.revoked {
            continue;
        }
        rows += 1;
        println!(
            "{}  persona {}  label {}  created {}  last used {}",
            entry.id,
            entry.persona,
            entry.label,
            entry.created,
            entry.last_used.as_deref().unwrap_or("never")
        );
    }
    if rows == 0 {
        println!("No active tokens.");
    }
    Ok(())
}

pub fn token_revoke(cfg: &Config, id: &str) -> Result<()> {
    let path = cfg.token_store_path();
    let mut store = TokenStore::load(&path)?;
    if store.revoke(id) {
        store.save(&path)?;
        println!("Revoked token {id}.");
    } else {
        println!("No active token with id {id}.");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Personas and rooms (config edits)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub fn persona_add(
    cfg_path: &Path,
    cfg: &Config,
    name: &str,
    nick: &str,
    mode: PersonaMode,
    rooms: &[(String, Option<String>, bool)],
) -> Result<()> {
    if cfg.persona(name).is_some() {
        bail!("a persona named `{name}` is already configured");
    }
    if !crate::config::valid_irc_nick(nick) {
        bail!("`{nick}` is not a valid IRC nickname");
    }
    let block = persona_block(name, nick, mode, rooms, true, false);
    append_persona_block(cfg_path, &block)?;
    println!("Added persona `{name}` to {}.", cfg_path.display());
    println!(
        "Its River identity lives in {}.",
        cfg.persona_dir(name).display()
    );
    if rooms.is_empty() {
        println!("Next, give it a room (this creates the River identity too):");
        println!(
            "  river-irc-gateway room create --persona {name} --name \"My room\" --nickname {nick}"
        );
        println!("  river-irc-gateway room join --persona {name} --room <invite link or key>");
    } else {
        println!("Give it a River identity with:");
        println!("  river-irc-gateway identity import --persona {name} --room <room key>");
    }
    println!("Then mint an IRC token:");
    println!("  river-irc-gateway token add --persona {name}");
    Ok(())
}

pub fn persona_remove(cfg_path: &Path, name: &str) -> Result<()> {
    let text = std::fs::read_to_string(cfg_path)
        .with_context(|| format!("reading {}", cfg_path.display()))?;
    let (updated, removed) = remove_persona_block(&text, name);
    if !removed {
        bail!("no persona named `{name}` in {}", cfg_path.display());
    }
    std::fs::write(cfg_path, updated)?;
    println!("Removed persona `{name}` from {}.", cfg_path.display());
    println!("Its stored River identity is still on disk; delete it if you want it gone.");
    Ok(())
}

pub fn persona_list(cfg: &Config) {
    if cfg.personas.is_empty() {
        println!("No personas configured.");
        return;
    }
    for p in &cfg.personas {
        println!(
            "{}  nick {}  mode {}  {}",
            p.name,
            p.nick,
            match p.mode {
                PersonaMode::Puppet => "puppet",
                PersonaMode::Relay => "relay",
            },
            if p.enabled { "enabled" } else { "disabled" }
        );
        if p.rooms.is_empty() {
            println!("    (no rooms)");
        }
        for room in &p.rooms {
            println!(
                "    {}  channel {}  {}",
                room.room,
                room.channel
                    .clone()
                    .unwrap_or_else(|| "(derived)".to_string()),
                if room.send { "read/write" } else { "read-only" }
            );
        }
    }
}

pub fn room_add(
    cfg_path: &Path,
    cfg: &Config,
    persona: &str,
    room: &str,
    channel: Option<String>,
    send: bool,
) -> Result<()> {
    let mut cfg = cfg.clone();
    let index = cfg
        .personas
        .iter()
        .position(|p| p.name == persona)
        .ok_or_else(|| anyhow!("no persona named `{persona}`"))?;
    if cfg.personas[index].rooms.iter().any(|r| r.room == room) {
        bail!("persona `{persona}` already lists room {room}");
    }
    cfg.personas[index].rooms.push(RoomConfig {
        room: room.to_string(),
        channel: channel.clone(),
        send,
    });
    // Rewrite the whole config: room lists are inside persona blocks, and a
    // textual edit would have to re-render them anyway.
    write_config(cfg_path, &cfg)?;
    println!("Added room {room} to persona `{persona}`.");
    Ok(())
}

/// Rewrite the config file from the parsed model, keeping the managed header.
pub fn write_config(path: &Path, cfg: &Config) -> Result<()> {
    let body = toml::to_string_pretty(cfg).context("serialising the config")?;
    std::fs::write(path, format!("{MANAGED_HEADER}\n{body}"))
        .with_context(|| format!("writing {}", path.display()))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// River identities
// ---------------------------------------------------------------------------

pub async fn identity_import(
    cfg: &Config,
    ctl: &RiverCtl,
    persona: &str,
    room: &str,
    file: Option<&Path>,
    force: bool,
) -> Result<()> {
    let persona_cfg = cfg
        .persona(persona)
        .ok_or_else(|| anyhow!("no persona named `{persona}` in the config"))?;
    let config_dir = cfg.persona_dir(persona);
    secure_dir(&config_dir)?;

    let token = match file {
        Some(path) => crate::auth::read_identity_token(path)?,
        None => {
            println!(
                "Paste the River identity token (from River: the room, then \"Back up identity\"),"
            );
            println!("then press Ctrl-D:");
            let mut text = String::new();
            std::io::Read::read_to_string(&mut std::io::stdin(), &mut text)
                .context("reading the token from standard input")?;
            crate::auth::extract_identity_token(&text).ok_or_else(|| {
                anyhow!(
                    "that did not contain a River identity token (expected a block starting \
                     `-----BEGIN RIVER IDENTITY-----`)"
                )
            })?
        }
    };

    let out = ctl.identity_import(&config_dir, &token, force).await?;
    println!("{}", out.trim());
    // Confirm by reading it back.
    let who = ctl.identity_whoami(&config_dir, room).await?;
    println!(
        "Imported. Persona `{persona}` now signs as member {} (nickname \"{}\") in room {}.",
        who.member_id.unwrap_or_else(|| "?".to_string()),
        who.nickname.unwrap_or_else(|| "none".to_string()),
        room
    );
    if !persona_cfg.rooms.iter().any(|r| r.room == room) {
        println!(
            "Note: room {} is not listed for persona `{persona}` in the config yet. Add it with:\n\
             \x20 river-irc-gateway room add --persona {persona} --room {room}",
            room
        );
    }
    Ok(())
}

pub async fn identity_export(
    cfg: &Config,
    ctl: &RiverCtl,
    persona: &str,
    room: &str,
) -> Result<()> {
    let config_dir = cfg.persona_dir(persona);
    let token = ctl.identity_export(&config_dir, room).await?;
    eprintln!(
        "WARNING: this token contains the private signing key for this room. Whoever has it can \
         write in the room as this member. Treat it like a password."
    );
    println!("{token}");
    Ok(())
}

pub async fn identity_whoami(cfg: &Config, ctl: &RiverCtl, persona: &str) -> Result<()> {
    let config_dir = cfg.persona_dir(persona);
    let rooms: Vec<String> = cfg
        .persona(persona)
        .map(|p| p.rooms.iter().map(|r| r.room.clone()).collect())
        .unwrap_or_default();
    if rooms.is_empty() {
        println!("Persona `{persona}` has no rooms configured.");
        return Ok(());
    }
    for room in rooms {
        match ctl.identity_whoami(&config_dir, &room).await {
            Ok(who) => println!(
                "{}: member {} nickname \"{}\" key {} ({})",
                room,
                who.member_id.unwrap_or_else(|| "?".to_string()),
                who.nickname.unwrap_or_else(|| "none".to_string()),
                who.verifying_key.unwrap_or_else(|| "?".to_string()),
                who.signing_key_source.unwrap_or_else(|| "?".to_string())
            ),
            Err(e) => println!("{room}: no identity yet ({e})"),
        }
    }
    Ok(())
}

/// The owner keys a persona's riverctl store already knows about.
async fn owner_keys(ctl: &RiverCtl, config_dir: &Path) -> Vec<String> {
    ctl.room_list(config_dir)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter_map(|r| r.owner_key)
        .collect()
}

/// `room list`: what riverctl holds for this persona, next to what the config
/// lists. The two can disagree — a room can be in riverctl's store but not in
/// the config (so the gateway does not show it) or the other way round.
pub async fn room_list_persona(cfg: &Config, ctl: &RiverCtl, persona: &str) -> Result<()> {
    let config_dir = cfg.persona_dir(persona);
    let stored = ctl.room_list(&config_dir).await?;
    let configured: Vec<String> = cfg
        .persona(persona)
        .map(|p| p.rooms.iter().map(|r| r.room.clone()).collect())
        .unwrap_or_default();

    if stored.is_empty() {
        println!(
            "riverctl has no rooms for persona `{persona}` ({}).",
            config_dir.display()
        );
    }
    for room in &stored {
        let key = room.owner_key.clone().unwrap_or_default();
        let name = room.name.clone().unwrap_or_default();
        let identity = match ctl.identity_whoami(&config_dir, &key).await {
            Ok(who) => format!(
                "signs as {} (nickname \"{}\")",
                who.member_id.unwrap_or_else(|| "?".to_string()),
                who.nickname.unwrap_or_else(|| "none".to_string())
            ),
            Err(_) => "no identity stored for it".to_string(),
        };
        let listed = if configured.contains(&key) {
            "in config".to_string()
        } else {
            "NOT in config; add it with `river-irc-gateway room add`".to_string()
        };
        let hint = if name.is_empty() {
            None
        } else {
            Some(name.as_str())
        };
        let channel = cfg.channel_for(
            &RoomConfig {
                room: key.clone(),
                channel: None,
                send: true,
            },
            hint,
        );
        println!("{key}  channel {channel}  {identity}  [{listed}]");
        if !name.is_empty() {
            println!("    name: {name}");
        }
    }
    for key in &configured {
        if !stored
            .iter()
            .any(|r| r.owner_key.as_deref() == Some(key.as_str()))
        {
            println!(
                "{key}  in config, but riverctl has no room data for it: join it again with \
                 `river-irc-gateway room join`"
            );
        }
    }
    Ok(())
}

/// Create a room as this persona and print the link to share. The room's key is
/// read back from `room list` rather than scraped out of `room create`'s prose,
/// so a riverctl that changes its wording does not break this.
#[allow(clippy::too_many_arguments)]
pub async fn room_create(
    cfg_path: &Path,
    cfg: &Config,
    ctl: &RiverCtl,
    persona: &str,
    name: &str,
    nickname: &str,
    private: bool,
    channel: Option<String>,
) -> Result<()> {
    let config_dir = cfg.persona_dir(persona);
    secure_dir(&config_dir)?;
    let before = owner_keys(ctl, &config_dir).await;

    // Newer riverctl answers with JSON on stdout; older ones print prose. Try
    // JSON first and fall back to prose plus a room-list diff.
    let mut created: Option<String> = None;
    match ctl.create_room(&config_dir, name, nickname, private).await {
        Ok(c) => {
            if let Some(room_name) = &c.room_name {
                println!("Created room \"{room_name}\".");
            }
            created = c.owner_key;
        }
        Err(json_err) => {
            let mut args: Vec<&str> =
                vec!["room", "create", "--name", name, "--nickname", nickname];
            if private {
                args.push("--private");
            }
            match ctl.run_ok(&config_dir, &args).await {
                Ok(out) => println!("{}", out.trim()),
                // Report the JSON attempt's error: it is the more specific one.
                Err(_) => return Err(json_err),
            }
        }
    }

    let created = match created {
        Some(key) => key,
        None => {
            let after = ctl.room_list(&config_dir).await?;
            after
                .iter()
                .filter_map(|r| r.owner_key.clone())
                .find(|k| !before.contains(k))
                .ok_or_else(|| {
                    anyhow!(
                        "riverctl created the room but it is not in the local room list; check \
                         `riverctl room list --config-dir {}`",
                        config_dir.display()
                    )
                })?
        }
    };

    let mut updated = cfg.clone();
    if let Some(index) = updated.personas.iter().position(|p| p.name == persona) {
        if !updated.personas[index]
            .rooms
            .iter()
            .any(|r| r.room == created)
        {
            updated.personas[index].rooms.push(RoomConfig {
                room: created.clone(),
                channel,
                send: true,
            });
            write_config(cfg_path, &updated)?;
            println!(
                "Added the new room to persona `{persona}` in {}.",
                cfg_path.display()
            );
        }
    }
    println!();
    println!("Room key: {created}");
    match ctl.room_short_link(&config_dir, &created).await {
        Ok(link) => {
            if let Some(long) = link.long_link {
                println!("Share link: {long}");
            }
            if let Some(handle) = link.handle {
                println!("Handle: {handle}");
                if !link.entry_exists {
                    println!(
                        "  The short link needs the resolver entry published. riverctl will do \
                         that with `riverctl room short-link {created} --publish`."
                    );
                }
            }
        }
        Err(e) => println!("Could not ask riverctl for the share link: {e}"),
    }
    println!("Restart the gateway (or wait for the roster refresh) to see it as a channel.");
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn room_join(
    cfg_path: &Path,
    cfg: &Config,
    ctl: &RiverCtl,
    persona: &str,
    room: &str,
    nickname: Option<&str>,
    channel: Option<String>,
) -> Result<()> {
    let config_dir = cfg.persona_dir(persona);
    secure_dir(&config_dir)?;
    let target = RiverCtl::room_id_from_input(room);
    let before = owner_keys(ctl, &config_dir).await;

    let joined_key = if RiverCtl::looks_like_invitation_code(&target) {
        // An invitation code is River's normal way in: accept it and see which
        // room shows up.
        ctl.invite_accept(&config_dir, &target, nickname).await?;
        let after = ctl.room_list(&config_dir).await?;
        after
            .iter()
            .filter_map(|r| r.owner_key.clone())
            .find(|k| !before.contains(k))
    } else {
        let room_id = if RiverCtl::looks_like_handle(&target) {
            ctl.resolve_handle(&config_dir, &target).await?
        } else {
            target.clone()
        };
        let mut args: Vec<&str> = vec!["room", "join", &room_id];
        if let Some(n) = nickname {
            args.push("--nickname");
            args.push(n);
        }
        let out = ctl.run_ok(&config_dir, &args).await?;
        println!("{}", out.trim());
        // `riverctl room join <key>` for a room this persona cannot enter exits
        // 0 and only *explains* how to get in, so the exit status proves
        // nothing. The room list does: a stored membership appears there, an
        // open (proof-of-work) one never does.
        if !owner_keys(ctl, &config_dir).await.contains(&room_id) {
            bail!(
                "riverctl did not record a membership of room {room_id} for this persona, so \
                 there would be nothing to bridge.\n\n\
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
        Some(room_id)
    };

    let room_key = match joined_key {
        Some(k) => k,
        None => {
            println!(
                "Joined, but riverctl has not listed the room yet. Re-run `room join` once \
                 `riverctl room list --config-dir {}` shows it.",
                config_dir.display()
            );
            return Ok(());
        }
    };

    let mut updated = cfg.clone();
    if let Some(index) = updated.personas.iter().position(|p| p.name == persona) {
        if !updated.personas[index]
            .rooms
            .iter()
            .any(|r| r.room == room_key)
        {
            updated.personas[index].rooms.push(RoomConfig {
                room: room_key.clone(),
                channel,
                send: true,
            });
            write_config(cfg_path, &updated)?;
            println!(
                "Added room {room_key} to persona `{persona}` in {}.",
                cfg_path.display()
            );
        } else {
            println!("Persona `{persona}` already lists room {room_key}.");
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Doctor
// ---------------------------------------------------------------------------

/// Check a deployment and print one line per check. Returns the number of
/// problems found.
pub async fn doctor(cfg_path: &Path, cfg: &Config) -> Result<usize> {
    let mut problems = 0;
    let mut check = |ok: bool, line: String| {
        println!("{} {}", if ok { "[ok]" } else { "[!!]" }, line);
        if !ok {
            problems += 1;
        }
    };

    println!("Config: {}", cfg_path.display());
    println!();

    let parse_problems = cfg.problems();
    check(
        parse_problems.is_empty(),
        if parse_problems.is_empty() {
            "configuration is consistent".to_string()
        } else {
            format!(
                "configuration problems:\n      {}",
                parse_problems.join("\n      ")
            )
        },
    );

    if cfg.enabled_personas().next().is_none() {
        check(
            false,
            "no enabled personas: nobody can authenticate".to_string(),
        );
    } else {
        let count = cfg.enabled_personas().count();
        check(true, format!("{count} enabled persona(s)"));
    }

    // The data directory and its permissions.
    if cfg.river.data_dir.exists() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&cfg.river.data_dir)
                .map(|m| m.permissions().mode() & 0o777)
                .unwrap_or(0);
            check(
                mode & 0o077 == 0,
                format!(
                    "data directory {} has mode {:o}{}",
                    cfg.river.data_dir.display(),
                    mode,
                    if mode & 0o077 == 0 {
                        ""
                    } else {
                        " (should be 700: it holds River signing keys)"
                    }
                ),
            );
        }
        #[cfg(not(unix))]
        check(
            true,
            format!("data directory {}", cfg.river.data_dir.display()),
        );
    } else {
        check(
            true,
            format!(
                "data directory {} does not exist yet (it is created at startup)",
                cfg.river.data_dir.display()
            ),
        );
    }

    // Tokens.
    let store = TokenStore::load(&cfg.token_store_path())?;
    for persona in cfg.enabled_personas() {
        let count = store.for_persona(&persona.name).len();
        check(
            count > 0,
            if count > 0 {
                format!(
                    "persona `{}`: {count} active session token(s)",
                    persona.name
                )
            } else {
                format!(
                    "persona `{}`: no session token; mint one with \
                     `river-irc-gateway token add --persona {}`",
                    persona.name, persona.name
                )
            },
        );
    }

    // riverctl.
    let ctl = RiverCtl::from_config(&cfg.river);
    match ctl.version().await {
        Ok(v) => check(true, format!("riverctl: {v} ({})", cfg.river.riverctl.display())),
        Err(e) => check(
            false,
            format!(
                "riverctl is not usable at {}: {e}\n      Install it with `cargo install riverctl`, \
                 or set river.riverctl in the config.",
                cfg.river.riverctl.display()
            ),
        ),
    }

    // The shape canary: is everything this gateway parses still in riverctl's
    // output, under the same field names? Tolerance hides a rename, so this is
    // the only check that notices one before it turns into a quiet channel.
    let canary = crate::river::canary::Canary::from_config(&cfg.river);
    for persona in cfg.enabled_personas() {
        let Some(room) = persona.rooms.first() else {
            continue;
        };
        let config_dir = cfg.persona_dir(&persona.name);
        for finding in canary
            .check_room(&persona.name, &config_dir, &room.room)
            .await
        {
            check(
                finding.ok,
                format!("canary {}: {}", finding.name, finding.detail),
            );
        }
    }

    // The Freenet node's client API.
    let node = cfg.river.node_url.clone().unwrap_or_else(|| {
        "ws://127.0.0.1:7509/v1/contract/command?encodingProtocol=native".to_string()
    });
    match probe_node(&node).await {
        Ok(detail) => check(true, format!("Freenet node at {node}: {detail}")),
        Err(e) => check(
            false,
            format!("Freenet node at {node} is not answering: {e}"),
        ),
    }

    // Each persona's identity per room.
    for persona in cfg.enabled_personas() {
        let config_dir = cfg.persona_dir(&persona.name);
        for room in &persona.rooms {
            match ctl.identity_whoami(&config_dir, &room.room).await {
                Ok(who) => check(
                    true,
                    format!(
                        "persona `{}` in room {}: member {} (nickname \"{}\")",
                        persona.name,
                        short(&room.room),
                        who.member_id.unwrap_or_else(|| "?".to_string()),
                        who.nickname.unwrap_or_else(|| "none".to_string()),
                    ),
                ),
                Err(_) => check(
                    false,
                    format!(
                        "persona `{}` has no River identity for room {}: import one with \
                         `river-irc-gateway identity import --persona {} --room {}`",
                        persona.name,
                        short(&room.room),
                        persona.name,
                        room.room
                    ),
                ),
            }
        }
    }

    // Can we listen where we are told to? Note that a *running* gateway holds
    // the port, so "in use" is the healthy state when this check runs against a
    // live deployment — say so rather than crying wolf.
    match tokio::net::TcpListener::bind(&cfg.server.bind).await {
        Ok(listener) => {
            drop(listener);
            check(true, format!("bind address {} is free", cfg.server.bind));
        }
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => check(
            false,
            format!(
                "cannot bind {}: the address is already in use. That is fine if this gateway \
                 itself is running (`systemctl --user status river-irc-gateway`); stop it first \
                 if you want to check the address is otherwise free",
                cfg.server.bind
            ),
        ),
        Err(e) => check(false, format!("cannot bind {}: {e}", cfg.server.bind)),
    }

    println!();
    if problems == 0 {
        println!("No problems found.");
    } else {
        println!("{problems} problem(s) found.");
    }
    Ok(problems)
}

/// HTTP-GET `/v1/version` from the Freenet node, derived from the websocket
/// URL riverctl was given. No HTTP client dependency: this is one request.
async fn probe_node(node_url: &str) -> Result<String> {
    let after_scheme = node_url
        .split("://")
        .nth(1)
        .ok_or_else(|| anyhow!("node URL is not a URL: {node_url}"))?;
    let authority = after_scheme.split('/').next().unwrap_or("");
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (h.to_string(), p.parse::<u16>().unwrap_or(7509)),
        None => (authority.to_string(), 7509),
    };
    let host = host.trim_matches(['[', ']']).to_string();

    let stream = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tokio::net::TcpStream::connect((host.as_str(), port)),
    )
    .await
    .map_err(|_| anyhow!("timed out connecting to {host}:{port}"))?
    .map_err(|e| anyhow!("cannot connect to {host}:{port}: {e}"))?;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = stream;
    let request =
        format!("GET /v1/version HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    let mut response = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        stream.read_to_end(&mut response),
    )
    .await
    .map_err(|_| anyhow!("the node accepted the connection but did not answer"))??;
    let text = String::from_utf8_lossy(&response);
    let status = text.lines().next().unwrap_or("").to_string();
    if !status.contains(" 200") {
        bail!("node answered {status:?}");
    }
    let body = text
        .split("\r\n\r\n")
        .nth(1)
        .unwrap_or("")
        .trim()
        .to_string();
    let version = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| {
            v.get("version")
                .or_else(|| v.get("version_string"))
                .and_then(|s| s.as_str())
                .map(|s| s.to_string())
        })
        .unwrap_or_else(|| "answered 200".to_string());
    Ok(version)
}

fn short(room: &str) -> String {
    format!("{}...", room.chars().take(12).collect::<String>())
}

/// Nudge an operator who mistyped a persona name.
pub fn unknown_persona(cfg: &Config, name: &str) -> Result<PersonaConfig> {
    cfg.persona(name).cloned().ok_or_else(|| {
        let known: Vec<String> = cfg.personas.iter().map(|p| p.name.clone()).collect();
        anyhow!(
            "no persona named `{name}`. Configured personas: {}",
            if known.is_empty() {
                "(none)".to_string()
            } else {
                known.join(", ")
            }
        )
    })
}

/// Validate a token-shaped argument before it reaches the token store, so a
/// mistake is a clear message rather than a silent non-match.
pub fn looks_like_token(value: &str) -> bool {
    value.starts_with(TOKEN_PREFIX) && value.len() > TOKEN_PREFIX.len() + 16
}

/// Where the config file is, honouring `--config`.
pub fn resolve_config(path: Option<PathBuf>) -> PathBuf {
    path.unwrap_or_else(crate::config::default_config_path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persona_block_round_trips_as_toml() {
        let block = persona_block(
            "sam",
            "samue",
            PersonaMode::Puppet,
            &[(
                "ROOMKEY".to_string(),
                Some("#river-lounge-ab12".to_string()),
                true,
            )],
            true,
            false,
        );
        let parsed: Vec<PersonaConfig> = {
            let mut file = String::from("[server]\n");
            file.push_str(&block);
            let cfg: Config = toml::from_str(&file).unwrap();
            cfg.personas
        };
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].name, "sam");
        assert_eq!(parsed[0].nick, "samue");
        assert_eq!(parsed[0].rooms[0].room, "ROOMKEY");
        assert_eq!(
            parsed[0].rooms[0].channel.as_deref(),
            Some("#river-lounge-ab12")
        );
        assert!(parsed[0].rooms[0].send);
    }

    #[test]
    fn persona_block_marks_read_only_rooms_and_flags() {
        let block = persona_block(
            "bot",
            "bot",
            PersonaMode::Relay,
            &[("KEY".to_string(), None, false)],
            false,
            true,
        );
        let cfg: Config = toml::from_str(&block).unwrap();
        assert!(!cfg.personas[0].rooms[0].send);
        assert!(!cfg.personas[0].auto_join);
        assert!(cfg.personas[0].single_session);
        assert!(cfg.personas[0].enabled);
    }

    #[test]
    fn removing_a_persona_leaves_the_rest_alone() {
        let text = "[server]\nbind = \"1.2.3.4:6667\"\n\n[[persona]]\nname = \"sam\"\nnick = \"sam\"\n\n[[persona]]\nname = \"mom\"\nnick = \"hannah\"\n";
        let (updated, removed) = remove_persona_block(text, "sam");
        assert!(removed);
        assert!(updated.contains("[server]"));
        assert!(updated.contains("bind = \"1.2.3.4:6667\""));
        assert!(updated.contains("name = \"mom\""));
        assert!(!updated.contains("name = \"sam\""));
    }

    #[test]
    fn removing_an_absent_persona_changes_nothing_meaningful() {
        let text = "[[persona]]\nname = \"mom\"\nnick = \"hannah\"\n";
        let (updated, removed) = remove_persona_block(text, "nobody");
        assert!(!removed);
        assert!(updated.contains("name = \"mom\""));
    }

    #[test]
    fn removal_only_matches_the_name_field_exactly() {
        let text = "[[persona]]\nname = \"same\"\nnick = \"x\"\n\n[[persona]]\nname = \"sameer\"\nnick = \"y\"\n";
        let (updated, removed) = remove_persona_block(text, "same");
        assert!(removed);
        assert!(updated.contains("sameer"));
        assert!(!updated.contains("\"same\""));
    }

    #[test]
    fn append_preserves_existing_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "# keep me\n[server]\nbind = \"127.0.0.1:6667\"\n").unwrap();
        append_persona_block(&path, "[[persona]]\nname = \"sam\"\nnick = \"sam\"").unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.starts_with("# keep me\n"));
        assert!(text.contains("name = \"sam\""));
    }

    #[test]
    fn write_config_can_be_parsed_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut cfg = Config::default();
        cfg.personas.push(PersonaConfig {
            name: "sam".into(),
            nick: "sam".into(),
            mode: PersonaMode::Puppet,
            rooms: vec![RoomConfig {
                room: "ROOM".into(),
                channel: None,
                send: true,
            }],
            auto_join: true,
            single_session: false,
            enabled: true,
        });
        write_config(&path, &cfg).unwrap();
        let reloaded = Config::load(&path).unwrap();
        assert_eq!(reloaded.personas.len(), 1);
        assert_eq!(reloaded.personas[0].rooms[0].room, "ROOM");
    }

    #[test]
    fn token_shape_check() {
        assert!(looks_like_token("rirc_0123456789abcdef0123456789abcdef"));
        assert!(!looks_like_token("hunter2"));
        assert!(!looks_like_token("rirc_short"));
    }

    #[test]
    fn unknown_persona_lists_the_known_ones() {
        let mut cfg = Config::default();
        cfg.personas.push(PersonaConfig {
            name: "sam".into(),
            nick: "sam".into(),
            mode: PersonaMode::Puppet,
            rooms: vec![],
            auto_join: true,
            single_session: false,
            enabled: true,
        });
        let err = unknown_persona(&cfg, "sammy").unwrap_err().to_string();
        assert!(err.contains("sam"), "got: {err}");
    }
}
