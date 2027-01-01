//! `hashd [CACHE_DIR [SIZE_IN_BYTES]]`

use std::error::Error;
use std::net::{Ipv4Addr, TcpListener};
use std::path::PathBuf;
use std::process;
use std::sync::Arc;

use borg_hash::{DEFAULT_BLOCK_SIZE, DEFAULT_PORT, Writer, default_dir, serve};

const DEFAULT_SIZE: u64 = 64 * 1024 * 1024 * 1024;

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    let dir = args
        .next()
        .map(PathBuf::from)
        .or_else(default_dir)
        .ok_or("no home directory, specify the cache directory")?;
    let size = match args.next() {
        Some(size) => size
            .to_str()
            .and_then(|size| size.parse().ok())
            .ok_or("size must be a number of bytes")?,
        None => DEFAULT_SIZE,
    };
    let slot_count = usize::try_from(size / DEFAULT_BLOCK_SIZE as u64)?;

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, DEFAULT_PORT))?;
    let cache = Arc::new(Writer::open(&dir, DEFAULT_BLOCK_SIZE, slot_count)?);

    let closing = cache.clone();
    ctrlc::set_handler(move || match closing.close() {
        Ok(()) => process::exit(0),
        Err(e) => {
            eprintln!("failed to flush the cache: {e}");
            process::exit(1)
        }
    })?;

    eprintln!("serving {} on {}", dir.display(), listener.local_addr()?);
    serve(listener, cache);
    Ok(())
}
