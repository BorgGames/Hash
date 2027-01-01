//! Content addressed block cache, which readers access directly through a memory map.
//!
//! A single [`Writer`] (normally owned by the `hashd` daemon) adds and evicts blocks.
//! Any number of [`Reader`]s map the cache read-only.

#[cfg(not(target_pointer_width = "64"))]
compile_error!("only 64-bit targets are supported");

mod layout;
mod protocol;
mod reader;
mod sieve;
mod writer;

use std::fmt;
use std::io;
use std::path::PathBuf;

use sha2::{Digest, Sha256};

pub use protocol::{Client, DEFAULT_PORT, serve};
pub use reader::Reader;
pub use writer::Writer;

pub const DEFAULT_BLOCK_SIZE: usize = 16 * 1024;

/// SHA-256 of a block.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ContentHash(pub [u8; 32]);

impl ContentHash {
    pub fn of(content: &[u8]) -> Self {
        Self(Sha256::digest(content).into())
    }
}

impl fmt::Debug for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

#[derive(Debug)]
pub enum InsertError {
    TooLarge,
    HashMismatch,
    /// The cache is shutting down.
    Closed,
    Io(io::Error),
}

impl fmt::Display for InsertError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => f.write_str("block is too large"),
            Self::HashMismatch => f.write_str("hash mismatch"),
            Self::Closed => f.write_str("cache is closed"),
            Self::Io(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for InsertError {}

impl From<io::Error> for InsertError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// Where `hashd` keeps its cache by default.
pub fn default_dir() -> Option<PathBuf> {
    let var = |name| {
        std::env::var_os(name)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    };
    let data = if cfg!(windows) {
        var("LOCALAPPDATA")?
    } else if cfg!(target_os = "macos") {
        var("HOME")?.join("Library/Application Support")
    } else {
        var("XDG_DATA_HOME").or_else(|| Some(var("HOME")?.join(".local/share")))?
    };
    Some(data.join("Borg").join("Hash").join("Cache"))
}
