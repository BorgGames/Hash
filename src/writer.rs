use std::collections::HashSet;
use std::fs::{self, File};
use std::io;
use std::num::NonZero;
use std::path::Path;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering::{Relaxed, Release};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::thread;

use memmap2::MmapRaw;

use crate::layout::{
    CACHE_FILE, Geometry, READY, READY_FILE, RETIRED, Table, USED_FILE, begin_write, end_write,
    load_bytes, store_bytes,
};
use crate::sieve::Sieve;
use crate::{ContentHash, InsertError};

/// The only owner of a cache, which adds and evicts blocks.
pub struct Writer {
    table: Table,
    used: MmapRaw,
    state: Mutex<State>,
    committed: Condvar,
    _locks: [File; 2],
}

struct State {
    free: Vec<usize>,
    queue: Sieve,
    /// Blocks being copied into their slots
    pending: HashSet<ContentHash>,
    closed: bool,
}

impl Writer {
    /// Opens or creates a cache of `slot_count` blocks in the directory `dir`.
    ///
    /// An existing cache with a different geometry is discarded. Unless the cache was
    /// [closed](Self::close) properly, all blocks are verified and corrupt ones dropped.
    pub fn open(dir: impl AsRef<Path>, block_size: usize, slot_count: usize) -> io::Result<Self> {
        let dir = dir.as_ref();
        let geometry = Geometry::new(block_size, slot_count)?;
        fs::create_dir_all(dir)?;
        let lock = open_rw(&dir.join("cache.lock"))?;
        lock.try_lock()?;

        // these must exist before readers can see the cache file
        let ready = open_rw(&dir.join(READY_FILE))?;
        let used = open_used(dir, slot_count)?;
        let table = match reuse(dir, geometry)? {
            Some(table) => table,
            None => create(dir, geometry)?,
        };
        let state = recover(&table)?;
        // lets readers trust the contents; they only ever hold this lock momentarily
        ready.lock()?;

        Ok(Self {
            table,
            used,
            state: Mutex::new(state),
            committed: Condvar::new(),
            _locks: [lock, ready],
        })
    }

    /// Maximum size of a block.
    pub fn block_size(&self) -> usize {
        self.table.geometry.block_size
    }

    /// Adds a block, possibly evicting another one.
    /// On success the block is visible to readers.
    pub fn insert(&self, hash: &ContentHash, content: &[u8]) -> Result<(), InsertError> {
        if content.len() > self.block_size() {
            return Err(InsertError::TooLarge);
        }
        if ContentHash::of(content) != *hash {
            return Err(InsertError::HashMismatch);
        }

        let mut state = self.lock();
        let slot = loop {
            if state.closed {
                return Err(InsertError::Closed);
            }
            // a concurrent insert of the same block has to finish before we report success
            if !state.pending.contains(hash) {
                if let Some((slot, _)) = self.table.find(hash) {
                    self.used()[slot].store(1, Relaxed);
                    return Ok(());
                }
                if let Some(slot) = state.free.pop() {
                    break slot;
                }
                if let Some(slot) = state.queue.evict(self.used()) {
                    break slot;
                }
            }
            // either the same block or every slot is being written
            state = self.committed.wait(state).unwrap();
        };
        state.pending.insert(*hash);
        let entry = &self.table.slots()[slot];
        if entry.size.load(Relaxed) != 0 {
            self.table.unlink(slot);
        }
        begin_write(&entry.seq);
        drop(state);

        // The slot is exclusively ours while it is neither in the dictionary nor in the
        // queue, so the copy does not need to block other inserts.
        entry.set_hash(hash);
        entry.size.store(content.len() as u32 + 1, Relaxed);
        store_bytes(self.table.block(slot), content);

        let mut state = self.lock();
        end_write(&entry.seq);
        // reset before publishing the block, so that an early use signal is not lost
        self.used()[slot].store(0, Relaxed);
        self.table.link(slot);
        state.queue.push(slot);
        state.pending.remove(hash);
        self.committed.notify_all();
        Ok(())
    }

    /// Persists all blocks and marks the cache as consistent. Later inserts fail.
    pub fn close(&self) -> io::Result<()> {
        let mut state = self.lock();
        state.closed = true;
        self.committed.notify_all();
        while !state.pending.is_empty() {
            state = self.committed.wait(state).unwrap();
        }
        self.table.flush()?;
        self.table.header().clean.store(1, Relaxed);
        self.table.flush_header()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    fn used(&self) -> &[AtomicU8] {
        // SAFETY: the mapping is writable and lives as long as `self`
        unsafe { std::slice::from_raw_parts(self.used.as_ptr().cast(), self.used.len()) }
    }
}

fn open_rw(path: &Path) -> io::Result<File> {
    File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
}

fn open_used(dir: &Path, slot_count: usize) -> io::Result<MmapRaw> {
    let file = open_rw(&dir.join(USED_FILE))?;
    let len = slot_count as u64;
    // never shrink: readers may have it mapped
    if file.metadata()?.len() < len {
        file.set_len(len)?;
    }
    MmapRaw::map_raw(&file)
}

fn reuse(dir: &Path, geometry: Geometry) -> io::Result<Option<Table>> {
    let path = dir.join(CACHE_FILE);
    if !path.try_exists()? {
        return Ok(None);
    }

    match Table::open(MmapRaw::map_raw(&open_rw(&path)?)?) {
        Ok(table) if table.geometry == geometry => return Ok(Some(table)),
        Ok(table) => table.header().state.store(RETIRED, Release),
        Err(_) => {}
    }
    fs::remove_file(&path)?;
    Ok(None)
}

fn create(dir: &Path, geometry: Geometry) -> io::Result<Table> {
    // initialize aside, then rename, so that readers never see a partially created file
    let temp = dir.join("cache.tmp");
    let file = open_rw(&temp)?;
    file.set_len(0)?;
    file.set_len(geometry.file_len as u64)?;
    let table = Table::create(MmapRaw::map_raw(&file)?, geometry)?;
    fs::rename(temp, dir.join(CACHE_FILE))?;
    Ok(table)
}

/// Rebuilds the dictionary from the slots, which are the source of truth.
fn recover(table: &Table) -> io::Result<State> {
    let slot_count = table.geometry.slot_count;
    let header = table.header();
    let verify = header.clean.load(Relaxed) == 0;
    header.clean.store(0, Relaxed);
    // a replacement of this file may have been attempted, but failed
    header.state.store(READY, Relaxed);
    table.flush_header()?;

    // readers see misses rather than partially built chains
    for bucket in table.buckets() {
        begin_write(&bucket.seq);
        table.clear(bucket);
    }

    let mut intact = vec![true; slot_count];
    if verify {
        let threads = thread::available_parallelism().map_or(1, NonZero::get);
        let chunk = slot_count.div_ceil(threads);
        thread::scope(|scope| {
            for (n, part) in intact.chunks_mut(chunk).enumerate() {
                scope.spawn(move || verify_slots(table, n * chunk, part));
            }
        });
    }

    let mut state = State {
        free: Vec::new(),
        queue: Sieve::new(slot_count),
        pending: HashSet::new(),
        closed: false,
    };
    for (slot, (entry, intact)) in table.slots().iter().zip(intact).enumerate() {
        let size = entry.size.load(Relaxed) as usize;
        let complete = entry.seq.load(Relaxed) & 1 == 0;
        let hash = entry.hash();
        if intact
            && complete
            && (1..=table.geometry.block_size + 1).contains(&size)
            && !table
                .chain(table.bucket_of(&hash))
                .any(|other| table.slots()[other].hash() == hash)
        {
            table.link(slot);
            state.queue.push(slot);
        } else {
            if size != 0 || !complete {
                begin_write(&entry.seq);
                entry.size.store(0, Relaxed);
                end_write(&entry.seq);
            }
            state.free.push(slot);
        }
    }
    // fill the file from the start
    state.free.reverse();

    for bucket in table.buckets() {
        end_write(&bucket.seq);
    }
    Ok(state)
}

/// Checks that the contents of occupied slots match their hashes.
fn verify_slots(table: &Table, first: usize, intact: &mut [bool]) {
    let mut buffer = vec![0; table.geometry.block_size];
    for (slot, intact) in (first..).zip(intact) {
        let entry = &table.slots()[slot];
        let Some(len) = (entry.size.load(Relaxed) as usize).checked_sub(1) else {
            continue;
        };
        *intact = buffer.get_mut(..len).is_some_and(|content| {
            load_bytes(table.block(slot), 0, content);
            ContentHash::of(content) == entry.hash()
        });
    }
}
