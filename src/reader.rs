use std::fs::{File, TryLockError};
use std::io;
use std::path::Path;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering::Relaxed;

use memmap2::{MmapOptions, MmapRaw};

use crate::ContentHash;
use crate::layout::{
    ATTEMPTS, CACHE_FILE, READY_FILE, RETIRED, Table, USED_FILE, load_bytes, read_validate,
};

/// Read-only access to a cache through a memory map.
///
/// Lookups and reads involve neither system calls nor communication with the writer,
/// which does not even need to be running, if it was [closed](crate::Writer::close)
/// properly.
///
/// A miss may be reported for a block that is in the cache if the writer stalls in the
/// middle of an update, but a hit always returns the complete block that was inserted.
pub struct Reader {
    table: Table,
    used: Option<MmapRaw>,
}

impl Reader {
    /// Maps the cache located in the directory `dir`.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref();
        let file = File::open(dir.join(CACHE_FILE))?;
        let table = Table::open(MmapOptions::new().map_raw_read_only(&file)?)?;
        // A crash of the whole system may leave the file partially written. Only trust
        // a file that was closed properly, or that a running writer has recovered.
        if table.header().clean.load(Relaxed) == 0
            // the writer holding the lock may have replaced this file: check that second
            && (!is_recovered(dir)? || table.header().state.load(Relaxed) == RETIRED)
        {
            return Err(io::Error::other(
                "the cache was not closed properly, a writer must recover it",
            ));
        }
        // use signals are only eviction hints, so it is fine not to be permitted to send them
        let used = File::options()
            .read(true)
            .write(true)
            .open(dir.join(USED_FILE))
            .and_then(|file| MmapRaw::map_raw(&file))
            .ok()
            .filter(|used| used.len() >= table.geometry.slot_count);
        Ok(Self { table, used })
    }

    /// Maximum size of a block.
    pub fn block_size(&self) -> usize {
        self.table.geometry.block_size
    }

    /// Checks if the block is in the cache. Does not count as a use of the block.
    pub fn contains(&self, hash: &ContentHash) -> bool {
        self.table.find(hash).is_some()
    }

    /// Copies the block, starting at `offset`, into `buffer`.
    ///
    /// Returns the number of bytes copied, or `None` if the block is not in the cache,
    /// in which case the contents of the `buffer` are unspecified.
    pub fn read(&self, hash: &ContentHash, offset: usize, buffer: &mut [u8]) -> Option<usize> {
        for _ in 0..ATTEMPTS {
            let (slot, version) = self.table.find(hash)?;
            let entry = &self.table.slots()[slot];
            let len = (entry.size.load(Relaxed) as usize)
                .saturating_sub(1)
                .min(self.block_size());
            let offset = offset.min(len);
            let count = buffer.len().min(len - offset);
            load_bytes(self.table.block(slot), offset, &mut buffer[..count]);
            // otherwise the block was evicted while we were copying it
            if read_validate(&entry.seq, version) {
                self.mark_used(slot);
                return Some(count);
            }
        }
        None
    }

    /// The writer replaced the cache file. Reopen to see blocks added after that.
    pub fn is_retired(&self) -> bool {
        self.table.header().state.load(Relaxed) == RETIRED
    }

    /// Asynchronously lets the writer know that the block is in use.
    fn mark_used(&self, slot: usize) {
        let Some(used) = &self.used else { return };
        // SAFETY: the mapping is writable and has a byte for every slot
        let flag = unsafe { &*used.as_ptr().add(slot).cast::<AtomicU8>() };
        // avoid bouncing the cache line between cores if already set
        if flag.load(Relaxed) == 0 {
            flag.store(1, Relaxed);
        }
    }
}

/// Whether a running writer holds the lock it takes after recovery.
fn is_recovered(dir: &Path) -> io::Result<bool> {
    match File::open(dir.join(READY_FILE))?.try_lock_shared() {
        // dropping the file releases the lock
        Ok(()) => Ok(false),
        Err(TryLockError::WouldBlock) => Ok(true),
        Err(TryLockError::Error(e)) => Err(e),
    }
}
