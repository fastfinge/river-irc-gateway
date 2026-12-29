//! The IRC half of the gateway: protocol parsing/formatting, the TCP server,
//! and the per-connection client state machine.

pub mod client;
pub mod protocol;
pub mod server;

pub use protocol::{Message, MAX_LINE_BYTES};
