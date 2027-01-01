//! The cache file, shared between one writer and any number of read-only processes.
//!
//! ```text
//! header | buckets | slots | (page aligned) blocks
//! ```
//!
//! The dictionary is a hash table: every bucket starts a chain of slots, and slot `i`
//! describes block `i`. Everything is accessed atomically, and concurrent modification
//! is detected with sequence locks (an odd value means "being modified"):
//! [`Bucket::seq`] guards removals from a chain, [`Slot::seq`] guards the slot and its block.
//!
//! Loads are `Relaxed` followed by fences, as stronger atomic loads are not guaranteed
//! to work on read-only memory.

use std::hint::spin_loop;
use std::io;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicU32, AtomicU64, fence};

use memmap2::MmapRaw;

use crate::ContentHash;

pub(crate) const CACHE_FILE: &str = "cache.hash";
/// One byte per slot, set by readers to tell the writer that the block is in use.
pub(crate) const USED_FILE: &str = "cache.used";
/// Locked exclusively by a writer once it has recovered the cache.
pub(crate) const READY_FILE: &str = "cache.ready";

const MAGIC: u64 = u64::from_le_bytes(*b"BorgHash");
const VERSION: u32 = 1;
pub(crate) const READY: u32 = 1;
/// The writer replaced this file with a new one.
pub(crate) const RETIRED: u32 = 2;
const PAGE: usize = 4096;

/// Bounds retries, so that a reader never blocks on a stalled or dead writer.
pub(crate) const ATTEMPTS: usize = 1024;

#[repr(C)]
pub(crate) struct Header {
    magic: AtomicU64,
    version: AtomicU32,
    pub state: AtomicU32,
    block_size: AtomicU32,
    slot_count: AtomicU32,
    /// Set only by a graceful shutdown, after all blocks reached the disk.
    pub clean: AtomicU32,
}

#[repr(C)]
pub(crate) struct Bucket {
    pub seq: AtomicU32,
    /// First slot of the chain + 1; 0 if the chain is empty.
    head: AtomicU32,
}

#[repr(C)]
pub(crate) struct Slot {
    pub seq: AtomicU32,
    /// Block length + 1; 0 if the slot is empty.
    pub size: AtomicU32,
    /// Next slot of the chain + 1; 0 at the end.
    next: AtomicU32,
    _reserved: AtomicU32,
    hash: [AtomicU64; 4],
}

impl Slot {
    pub fn hash(&self) -> ContentHash {
        let mut hash = [0; 32];
        load_bytes(&self.hash, 0, &mut hash);
        ContentHash(hash)
    }

    pub fn set_hash(&self, hash: &ContentHash) {
        store_bytes(&self.hash, &hash.0);
    }

    /// Returns the slot version if it holds the block with the specified `hash`.
    fn matches(&self, hash: &ContentHash) -> Option<u32> {
        let version = read_begin(&self.seq)?;
        let matches = self.size.load(Relaxed) != 0 && self.hash() == *hash;
        (matches && read_validate(&self.seq, version)).then_some(version)
    }
}

pub(crate) fn read_begin(seq: &AtomicU32) -> Option<u32> {
    let version = seq.load(Relaxed);
    fence(Acquire);
    (version & 1 == 0).then_some(version)
}

/// Returns `true` if nothing changed since [`read_begin`] returned `version`.
pub(crate) fn read_validate(seq: &AtomicU32, version: u32) -> bool {
    fence(Acquire);
    seq.load(Relaxed) == version
}

pub(crate) fn begin_write(seq: &AtomicU32) {
    // `|` rather than `+`: a crashed writer may have left the value odd
    seq.store(seq.load(Relaxed) | 1, Relaxed);
    fence(Release);
}

pub(crate) fn end_write(seq: &AtomicU32) {
    seq.store(seq.load(Relaxed).wrapping_add(1), Release);
}

pub(crate) fn load_bytes(words: &[AtomicU64], offset: usize, out: &mut [u8]) {
    let skip = offset % 8;
    let mut words = words[offset / 8..]
        .iter()
        .map(|word| word.load(Relaxed).to_ne_bytes());
    let (head, body) = out.split_at_mut(out.len().min((8 - skip) % 8));
    if !head.is_empty()
        && let Some(word) = words.next()
    {
        head.copy_from_slice(&word[skip..][..head.len()]);
    }
    // fixed size chunks are much faster to copy
    let (chunks, tail) = body.as_chunks_mut::<8>();
    for (chunk, word) in chunks.iter_mut().zip(&mut words) {
        *chunk = word;
    }
    if !tail.is_empty()
        && let Some(word) = words.next()
    {
        tail.copy_from_slice(&word[..tail.len()]);
    }
}

pub(crate) fn store_bytes(words: &[AtomicU64], content: &[u8]) {
    let (chunks, tail) = content.as_chunks::<8>();
    for (word, chunk) in words.iter().zip(chunks) {
        word.store(u64::from_ne_bytes(*chunk), Relaxed);
    }
    if !tail.is_empty() {
        let mut bytes = [0; 8];
        bytes[..tail.len()].copy_from_slice(tail);
        words[chunks.len()].store(u64::from_ne_bytes(bytes), Relaxed);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Geometry {
    pub block_size: usize,
    pub slot_count: usize,
    bucket_count: usize,
    slots_offset: usize,
    data_offset: usize,
    pub file_len: usize,
}

impl Geometry {
    pub fn new(block_size: usize, slot_count: usize) -> io::Result<Self> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "unsupported cache geometry");
        if !(64..=1 << 30).contains(&block_size)
            || !block_size.is_multiple_of(8)
            || !(1..=1 << 31).contains(&slot_count)
        {
            return Err(invalid());
        }

        let bucket_count = slot_count.next_power_of_two();
        let slots_offset = PAGE + bucket_count * size_of::<Bucket>();
        let data_offset = (slots_offset + slot_count * size_of::<Slot>()).next_multiple_of(PAGE);
        let file_len = slot_count
            .checked_mul(block_size)
            .and_then(|data| data.checked_add(data_offset))
            .filter(|&len| len <= isize::MAX as usize)
            .ok_or_else(invalid)?;

        Ok(Self {
            block_size,
            slot_count,
            bucket_count,
            slots_offset,
            data_offset,
            file_len,
        })
    }
}

/// A mapped cache file. Only the writer may call methods that modify it,
/// as readers map it read-only.
pub(crate) struct Table {
    map: MmapRaw,
    pub geometry: Geometry,
}

impl Table {
    /// Validates the header of an existing cache file.
    pub fn open(map: MmapRaw) -> io::Result<Self> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "not a compatible cache file");
        if map.len() < PAGE {
            return Err(invalid());
        }

        // SAFETY: the mapping is page aligned and at least a page long
        let header = unsafe { &*map.as_ptr().cast::<Header>() };
        if header.magic.load(Relaxed) != MAGIC || header.version.load(Relaxed) != VERSION {
            return Err(invalid());
        }

        let geometry = Geometry::new(
            header.block_size.load(Relaxed) as usize,
            header.slot_count.load(Relaxed) as usize,
        )?;
        if map.len() != geometry.file_len {
            return Err(invalid());
        }

        Ok(Self { map, geometry })
    }

    /// Writes the header of a new, zero filled, writable cache file.
    pub fn create(map: MmapRaw, geometry: Geometry) -> io::Result<Self> {
        assert_eq!(map.len(), geometry.file_len);
        let table = Self { map, geometry };
        let header = table.header();
        header.magic.store(MAGIC, Relaxed);
        header.version.store(VERSION, Relaxed);
        header.block_size.store(geometry.block_size as u32, Relaxed);
        header.slot_count.store(geometry.slot_count as u32, Relaxed);
        header.clean.store(1, Relaxed);
        header.state.store(READY, Release);
        table.flush_header()?;
        Ok(table)
    }

    /// # Safety
    /// `offset` must be suitably aligned for `T`, which must consist of atomics only,
    /// and `count` values of `T` must fit into the mapping at `offset`.
    unsafe fn array<T>(&self, offset: usize, count: usize) -> &[T] {
        // SAFETY: guaranteed by the caller; the mapping lives as long as `self`
        unsafe { std::slice::from_raw_parts(self.map.as_ptr().add(offset).cast(), count) }
    }

    pub fn header(&self) -> &Header {
        // SAFETY: the header is at the start of the first page
        unsafe { &self.array(0, 1)[0] }
    }

    pub fn buckets(&self) -> &[Bucket] {
        // SAFETY: see `Geometry::new`
        unsafe { self.array(PAGE, self.geometry.bucket_count) }
    }

    pub fn slots(&self) -> &[Slot] {
        // SAFETY: see `Geometry::new`
        unsafe { self.array(self.geometry.slots_offset, self.geometry.slot_count) }
    }

    pub fn block(&self, slot: usize) -> &[AtomicU64] {
        assert!(slot < self.geometry.slot_count);
        let offset = self.geometry.data_offset + slot * self.geometry.block_size;
        // SAFETY: see `Geometry::new`
        unsafe { self.array(offset, self.geometry.block_size / 8) }
    }

    pub fn bucket_of(&self, hash: &ContentHash) -> &Bucket {
        let mut prefix = [0; 8];
        prefix.copy_from_slice(&hash.0[..8]);
        let index = u64::from_le_bytes(prefix) as usize & (self.geometry.bucket_count - 1);
        &self.buckets()[index]
    }

    /// Slots of the chain. Bounded even if the chain is concurrently modified or corrupted.
    pub fn chain(&self, bucket: &Bucket) -> impl Iterator<Item = usize> {
        let slot_count = self.geometry.slot_count;
        let mut link = bucket.head.load(Relaxed);
        std::iter::from_fn(move || {
            let slot = (link as usize).checked_sub(1).filter(|&i| i < slot_count)?;
            fence(Acquire);
            link = self.slots()[slot].next.load(Relaxed);
            Some(slot)
        })
        .take(slot_count)
    }

    /// Returns the slot holding the block with the specified `hash` and the slot version.
    pub fn find(&self, hash: &ContentHash) -> Option<(usize, u32)> {
        let bucket = self.bucket_of(hash);
        for _ in 0..ATTEMPTS {
            let Some(version) = read_begin(&bucket.seq) else {
                spin_loop();
                continue;
            };
            let found = self
                .chain(bucket)
                .find_map(|slot| Some((slot, self.slots()[slot].matches(hash)?)));
            // a miss only counts if no removal could have derailed the search
            if found.is_some() || read_validate(&bucket.seq, version) {
                return found;
            }
        }
        None
    }

    /// Adds a completely written slot to the dictionary.
    pub fn link(&self, slot: usize) {
        let entry = &self.slots()[slot];
        let bucket = self.bucket_of(&entry.hash());
        entry.next.store(bucket.head.load(Relaxed), Relaxed);
        bucket.head.store(slot as u32 + 1, Release);
    }

    /// Removes the slot from the dictionary.
    pub fn unlink(&self, slot: usize) {
        let entry = &self.slots()[slot];
        let bucket = self.bucket_of(&entry.hash());
        let link = slot as u32 + 1;
        let next = entry.next.load(Relaxed);

        begin_write(&bucket.seq);
        if bucket.head.load(Relaxed) == link {
            bucket.head.store(next, Relaxed);
        } else if let Some(previous) = self
            .chain(bucket)
            .find(|&i| self.slots()[i].next.load(Relaxed) == link)
        {
            self.slots()[previous].next.store(next, Relaxed);
        }
        end_write(&bucket.seq);
    }

    /// Empties the bucket. The bucket must be write locked.
    pub fn clear(&self, bucket: &Bucket) {
        bucket.head.store(0, Relaxed);
    }

    pub fn flush(&self) -> io::Result<()> {
        self.map.flush()
    }

    pub fn flush_header(&self) -> io::Result<()> {
        self.map.flush_range(0, PAGE)
    }
}
