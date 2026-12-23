mod client;
pub mod discovery;
mod identity;
mod item;
mod node;
mod server;
mod stage;
mod store;
mod tls;
mod wire;

pub use item::{Item, Part, Source};
pub use node::{Arrival, Handler, Listening, Node, Report, save_into};
pub use store::{Direction, Entry, Peer};
pub use wire::{FileInfo, ItemInfo, Offer};

pub const PROTOCOL: u32 = 1;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("not paired with this peer")]
    NotPaired,
    #[error("declined")]
    Declined,
    #[error("data failed verification")]
    Corrupt,
    #[error("no such item: {0}")]
    NotFound(String),
    #[error("transfer interrupted, run it again to resume: {0}")]
    Interrupted(String),
    #[error("connection failed: {0}")]
    Connect(String),
    #[error("peer error: {0}")]
    Peer(String),
    #[error("invalid name or path: {0}")]
    BadPath(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
