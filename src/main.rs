//! `river-irc-gateway` — an IRC gateway for River, Freenet's decentralized
//! group chat.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};

use river_irc_gateway::config::{Config, PersonaMode};
use river_irc_gateway::river::RiverCtl;
use river_irc_gateway::{provision, service};

#[derive(Parser)]
#[command(
    name = "river-irc-gateway",
    version,
    about = "Bridge River (Freenet chat) rooms to IRC",
    long_about = "Presents each River room as an IRC channel and each River member as an IRC \
                  nickname, so any IRC client can take part in a River room.\n\n\
                  Run `river-irc-gateway init` to write a starter config, `river-irc-gateway \
                  doctor` to check a deployment, and `river-irc-gateway serve` to run it.",
    max_term_width = 100
)]
struct Cli {
    /// Path to config.toml (default: $XDG_CONFIG_HOME/river-irc-gateway/config.toml)
    #[arg(long, short = 'c', env = "RIVER_IRC_CONFIG", global = true)]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the gateway
    Serve {
        /// Start even when no personas are configured
        #[arg(long)]
        allow_empty: bool,
    },
    /// Write a starter configuration file
    Init {
        /// Overwrite an existing file
        #[arg(long)]
        force: bool,
    },
    /// Check a deployment and report one line per check
    Doctor,
    /// The River identities this gateway speaks as
    Persona {
        #[command(subcommand)]
        cmd: PersonaCmd,
    },
    /// IRC session tokens
    Token {
        #[command(subcommand)]
        cmd: TokenCmd,
    },
    /// Move River identities between this gateway and River itself
    Identity {
        #[command(subcommand)]
        cmd: IdentityCmd,
    },
    /// The rooms a persona takes part in
    Room {
        #[command(subcommand)]
        cmd: RoomCmd,
    },
    /// Print an example identity token, for testing the piping by hand
    #[command(hide = true)]
    Explain,
}

#[derive(Subcommand)]
enum PersonaCmd {
    /// Add a persona to the config file
    Add {
        #[arg(long)]
        name: String,
        /// The IRC nickname this persona appears as
        #[arg(long)]
        nick: String,
        /// puppet: sign as your own River identity. relay: one shared identity,
        /// with the IRC nick prefixed to each message.
        #[arg(long, value_enum, default_value_t = ModeArg::Puppet)]
        mode: ModeArg,
        /// Room owner key (base58) or a short room handle. Repeatable.
        ///
        /// Omit this for a brand-new persona: a persona with no rooms yet is
        /// valid, and `room create` / `room join` fill the list in.
        #[arg(long = "room")]
        room: Vec<String>,
        /// Channel name for the (single) room, e.g. #river-lounge
        #[arg(long)]
        channel: Option<String>,
        /// Do not let IRC messages be sent into the room
        #[arg(long)]
        read_only: bool,
    },
    /// Remove a persona from the config file
    Remove {
        #[arg(long)]
        name: String,
    },
    /// List configured personas and their rooms
    List,
}

#[derive(Subcommand)]
enum TokenCmd {
    /// Mint a session token (shown once) for a persona
    Add {
        #[arg(long)]
        persona: String,
        /// A label for you, e.g. the device it is for
        #[arg(long, default_value = "default")]
        label: String,
    },
    /// List active tokens
    List {
        #[arg(long)]
        persona: Option<String>,
    },
    /// Revoke a token by its id
    Revoke { id: String },
}

#[derive(Subcommand)]
enum IdentityCmd {
    /// Import a River identity token ("Back up identity" in River)
    Import {
        #[arg(long)]
        persona: String,
        #[arg(long)]
        room: String,
        /// Read the token from this file instead of standard input
        #[arg(long)]
        file: Option<PathBuf>,
        /// Replace an existing identity for that room
        #[arg(long, alias = "overwrite")]
        force: bool,
    },
    /// Print this persona's identity token, to import into River
    Export {
        #[arg(long)]
        persona: String,
        #[arg(long)]
        room: String,
    },
    /// Show which River member a persona signs as
    Whoami {
        #[arg(long)]
        persona: String,
    },
}

#[derive(Subcommand)]
enum RoomCmd {
    /// Add an existing room to a persona
    Add {
        #[arg(long)]
        persona: String,
        #[arg(long)]
        room: String,
        #[arg(long)]
        channel: Option<String>,
        #[arg(long)]
        read_only: bool,
    },
    /// Create a new room as this persona and print its share link
    Create {
        #[arg(long)]
        persona: String,
        #[arg(long)]
        name: String,
        /// Your nickname in the new room
        #[arg(long)]
        nickname: String,
        /// Create an encrypted (private) room
        #[arg(long)]
        private: bool,
        #[arg(long)]
        channel: Option<String>,
    },
    /// Join a room by invitation code, share link, handle or key
    Join {
        #[arg(long)]
        persona: String,
        #[arg(long)]
        room: String,
        #[arg(long)]
        nickname: Option<String>,
        #[arg(long)]
        channel: Option<String>,
    },
    /// List the rooms each persona is in, from riverctl
    List {
        #[arg(long)]
        persona: String,
    },
    /// Leave a room and drop it from the config
    Remove {
        #[arg(long)]
        persona: String,
        /// Room owner key (base58) — see `room list`
        #[arg(long)]
        room: String,
    },
}

#[derive(Copy, Clone, PartialEq, Eq, ValueEnum)]
enum ModeArg {
    Puppet,
    Relay,
}

impl From<ModeArg> for PersonaMode {
    fn from(mode: ModeArg) -> Self {
        match mode {
            ModeArg::Puppet => PersonaMode::Puppet,
            ModeArg::Relay => PersonaMode::Relay,
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let config_path = provision::resolve_config(cli.config);

    match cli.command {
        Command::Init { force } => provision::config_init(&config_path, force),
        Command::Doctor => {
            let cfg = load(&config_path)?;
            let problems = provision::doctor(&config_path, &cfg).await?;
            if problems > 0 {
                std::process::exit(1);
            }
            Ok(())
        }
        Command::Serve { allow_empty } => {
            init_logging();
            let cfg = Arc::new(load_ready(&config_path)?);
            service::serve(cfg, allow_empty).await
        }
        Command::Persona { cmd } => {
            let cfg = load_ready(&config_path)?;
            match cmd {
                PersonaCmd::Add {
                    name,
                    nick,
                    mode,
                    room,
                    channel,
                    read_only,
                } => {
                    if room.len() > 1 && channel.is_some() {
                        anyhow::bail!(
                            "--channel names one channel; add the other rooms with \
                             `river-irc-gateway room add` after creating the persona"
                        );
                    }
                    let rooms: Vec<(String, Option<String>, bool)> = room
                        .into_iter()
                        .map(|r| (r, channel.clone(), !read_only))
                        .collect();
                    provision::persona_add(&config_path, &cfg, &name, &nick, mode.into(), &rooms)
                }
                PersonaCmd::Remove { name } => provision::persona_remove(&config_path, &name),
                PersonaCmd::List => {
                    provision::persona_list(&cfg);
                    Ok(())
                }
            }
        }
        Command::Token { cmd } => {
            let cfg = load_ready(&config_path)?;
            match cmd {
                TokenCmd::Add { persona, label } => {
                    provision::unknown_persona(&cfg, &persona)?;
                    provision::token_add(&cfg, &persona, &label)
                }
                TokenCmd::List { persona } => provision::token_list(&cfg, persona.as_deref()),
                TokenCmd::Revoke { id } => provision::token_revoke(&cfg, &id),
            }
        }
        Command::Identity { cmd } => {
            let cfg = load_ready(&config_path)?;
            let ctl = RiverCtl::from_config(&cfg.river);
            match cmd {
                IdentityCmd::Import {
                    persona,
                    room,
                    file,
                    force,
                } => {
                    provision::unknown_persona(&cfg, &persona)?;
                    provision::identity_import(&cfg, &ctl, &persona, &room, file.as_deref(), force)
                        .await
                }
                IdentityCmd::Export { persona, room } => {
                    provision::unknown_persona(&cfg, &persona)?;
                    provision::identity_export(&cfg, &ctl, &persona, &room).await
                }
                IdentityCmd::Whoami { persona } => {
                    provision::unknown_persona(&cfg, &persona)?;
                    provision::identity_whoami(&cfg, &ctl, &persona).await
                }
            }
        }
        Command::Room { cmd } => {
            let cfg = load_ready(&config_path)?;
            let ctl = RiverCtl::from_config(&cfg.river);
            match cmd {
                RoomCmd::Add {
                    persona,
                    room,
                    channel,
                    read_only,
                } => {
                    provision::unknown_persona(&cfg, &persona)?;
                    provision::room_add(&config_path, &cfg, &persona, &room, channel, !read_only)
                }
                RoomCmd::Create {
                    persona,
                    name,
                    nickname,
                    private,
                    channel,
                } => {
                    provision::unknown_persona(&cfg, &persona)?;
                    provision::room_create(
                        &config_path,
                        &cfg,
                        &ctl,
                        &persona,
                        &name,
                        &nickname,
                        private,
                        channel,
                    )
                    .await
                }
                RoomCmd::Join {
                    persona,
                    room,
                    nickname,
                    channel,
                } => {
                    provision::unknown_persona(&cfg, &persona)?;
                    provision::room_join(
                        &config_path,
                        &cfg,
                        &ctl,
                        &persona,
                        &room,
                        nickname.as_deref(),
                        channel,
                    )
                    .await
                }
                RoomCmd::List { persona } => {
                    provision::unknown_persona(&cfg, &persona)?;
                    provision::room_list_persona(&cfg, &ctl, &persona).await
                }
                RoomCmd::Remove { persona, room } => {
                    provision::unknown_persona(&cfg, &persona)?;
                    provision::room_remove(&config_path, &cfg, &ctl, &persona, &room).await
                }
            }
        }
        Command::Explain => {
            println!(
                "River identities are exported as an armored token between the lines\n\
                 -----BEGIN RIVER IDENTITY----- and -----END RIVER IDENTITY-----.\n\
                 In River, open the room, click \"Back up identity\", copy the whole block,\n\
                 and import it here with:\n\n\
                 \x20 river-irc-gateway identity import --persona <name> --room <room key>\n"
            );
            Ok(())
        }
    }
}

fn load(path: &std::path::Path) -> Result<Config> {
    Config::load(path).with_context(|| {
        format!(
            "could not load {}\n(run `river-irc-gateway init` to write a starter config)",
            path.display()
        )
    })
}

/// `load`, plus the runtime directories this command is about to write into.
/// `doctor` deliberately does not use this: it reports the modes as they are,
/// and everything else heals them.
fn load_ready(path: &std::path::Path) -> Result<Config> {
    let cfg = load(path)?;
    cfg.ensure_secure_dirs()?;
    Ok(cfg)
}

fn init_logging() {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_env("RIVER_IRC_LOG")
        .unwrap_or_else(|_| EnvFilter::new("info,river_irc_gateway=info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}
