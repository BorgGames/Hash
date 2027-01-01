//! Blocks are inserted through the daemon, which owns the cache.
//! Reads never go through it, see [`Reader`](crate::Reader).
//!
//! All integers are little endian.
//! * greeting, sent by the server: `"BHv1"`, block size: `u32`
//! * request: content length: `u32`, SHA-256 of the content, content
//! * response: status: `u8`

use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::{ContentHash, InsertError, Writer};

pub const DEFAULT_PORT: u16 = 16 * 1024;

const VERSION: [u8; 4] = *b"BHv1";
const REQUEST_HEADER: usize = 4 + 32;

const OK: u8 = 0;
const HASH_MISMATCH: u8 = 1;
const CLOSED: u8 = 2;

/// Accepts connections forever, inserting the received blocks into the `cache`.
pub fn serve(listener: TcpListener, cache: Arc<Writer>) {
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let cache = cache.clone();
                thread::spawn(move || {
                    if let Err(e) = handle(stream, &cache)
                        && e.kind() != io::ErrorKind::UnexpectedEof
                    {
                        eprintln!("connection failed: {e}");
                    }
                });
            }
            Err(e) => {
                eprintln!("accept failed: {e}");
                thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

fn handle(mut stream: TcpStream, cache: &Writer) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.write_all(&VERSION)?;
    stream.write_all(&(cache.block_size() as u32).to_le_bytes())?;

    let mut content = vec![0; cache.block_size()];
    loop {
        let mut len = [0; 4];
        let mut hash = ContentHash([0; 32]);
        stream.read_exact(&mut len)?;
        stream.read_exact(&mut hash.0)?;
        let content = content
            .get_mut(..u32::from_le_bytes(len) as usize)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "block is too large"))?;
        stream.read_exact(content)?;

        let status = match cache.insert(&hash, content) {
            Ok(()) => OK,
            Err(InsertError::HashMismatch) => HASH_MISMATCH,
            Err(_) => CLOSED,
        };
        stream.write_all(&[status])?;
    }
}

/// Connection to the daemon to insert blocks.
pub struct Client {
    stream: TcpStream,
    block_size: usize,
}

impl Client {
    pub fn connect(address: impl ToSocketAddrs) -> io::Result<Self> {
        let mut stream = TcpStream::connect(address)?;
        stream.set_nodelay(true)?;
        let mut version = [0; 4];
        let mut block_size = [0; 4];
        stream.read_exact(&mut version)?;
        stream.read_exact(&mut block_size)?;
        if version != VERSION {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unsupported protocol version",
            ));
        }
        Ok(Self {
            stream,
            block_size: u32::from_le_bytes(block_size) as usize,
        })
    }

    /// Maximum size of a block.
    pub fn block_size(&self) -> usize {
        self.block_size
    }

    /// Adds a block. On success the block is visible to readers.
    pub fn insert(&mut self, hash: &ContentHash, content: &[u8]) -> Result<(), InsertError> {
        if content.len() > self.block_size {
            return Err(InsertError::TooLarge);
        }

        let mut request = Vec::with_capacity(REQUEST_HEADER + content.len());
        request.extend_from_slice(&(content.len() as u32).to_le_bytes());
        request.extend_from_slice(&hash.0);
        request.extend_from_slice(content);
        self.stream.write_all(&request)?;

        let mut status = [0];
        self.stream.read_exact(&mut status)?;
        match status[0] {
            OK => Ok(()),
            HASH_MISMATCH => Err(InsertError::HashMismatch),
            CLOSED => Err(InsertError::Closed),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "unknown status").into()),
        }
    }
}
