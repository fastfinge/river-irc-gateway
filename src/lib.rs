//! `river-irc-gateway`: an IRC gateway for [River](https://github.com/freenet/river),
//! the decentralized group chat built on [Freenet](https://freenet.org).
//!
//! The gateway presents each River room as an IRC channel and each River member
//! as an IRC nickname, so any IRC client can join a River room. It talks to
//! River through the official `riverctl` command line, which it supervises as a
//! child process per (persona, room).
//!
//! Module map:
//!
//! * [`config`] — the TOML configuration file and its derived values.
//! * [`auth`] — session tokens (how an IRC connection proves which River
//!   identity it may speak as) and the identity-token helpers.
//! * [`irc`] — IRC wire protocol, server and client state machine.
//! * [`river`] — everything that runs `riverctl`: invocation, event stream,
//!   event model.
//! * [`bridge`] — routing between the two worlds: room↔channel, member↔nick,
//!   both directions, plus de-duplication.
//! * [`provision`] — the CLI subcommands that set a deployment up.

pub mod auth;
pub mod bridge;
pub mod config;
pub mod irc;
pub mod provision;
pub mod river;
pub mod service;

pub use config::{Config, PersonaConfig, PersonaMode, RoomConfig};
