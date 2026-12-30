//! Everything that talks to River.
//!
//! The gateway speaks to River exclusively through the official `riverctl`
//! command line, which it runs as a supervised child process. That is a
//! deliberate choice:
//!
//! * riverctl's own README documents the JSONL stream and its restart rules
//!   **as** the interface for bridges, so this is the supported surface rather
//!   than an internal one.
//! * There is no version lockstep: `cargo install riverctl` on the host can
//!   move ahead of this gateway without breaking or even rebuilding it.
//! * A hung or panicking `riverctl` cannot take the IRC server down with it.
//! * riverctl is LGPL-3.0. Calling it as a separate program keeps this
//!   project's licensing simple.

pub mod canary;
pub mod events;
pub mod riverctl;
pub mod stream;

pub use canary::{Canary, Finding};
pub use events::RiverEvent;
pub use riverctl::{IdentityInfo, MemberRow, RiverCtl, StoredRoom};
pub use stream::{StreamMsg, StreamSpec, StreamSupervisor};
