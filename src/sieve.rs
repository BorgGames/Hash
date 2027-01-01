use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering::Relaxed;

const NIL: u32 = u32::MAX;

/// [SIEVE](https://sievecache.com) eviction queue of slot indices.
///
/// The "visited" flags are stored outside, in the memory shared with readers.
pub(crate) struct Sieve {
    newer: Vec<u32>,
    older: Vec<u32>,
    newest: u32,
    oldest: u32,
    hand: u32,
    len: usize,
}

impl Sieve {
    pub fn new(capacity: usize) -> Self {
        Self {
            newer: vec![NIL; capacity],
            older: vec![NIL; capacity],
            newest: NIL,
            oldest: NIL,
            hand: NIL,
            len: 0,
        }
    }

    pub fn push(&mut self, slot: usize) {
        let index = slot as u32;
        self.newer[slot] = NIL;
        self.older[slot] = self.newest;
        match self.newest {
            NIL => self.oldest = index,
            newest => self.newer[newest as usize] = index,
        }
        self.newest = index;
        self.len += 1;
    }

    /// Removes the slot to be reused from the queue.
    pub fn evict(&mut self, visited: &[AtomicU8]) -> Option<usize> {
        let mut candidate = if self.hand == NIL {
            self.oldest
        } else {
            self.hand
        };
        if candidate == NIL {
            return None;
        }

        // Readers keep marking blocks concurrently, so stop looking after two laps
        for _ in 0..2 * self.len {
            if visited[candidate as usize].swap(0, Relaxed) == 0 {
                break;
            }
            candidate = match self.newer[candidate as usize] {
                NIL => self.oldest,
                newer => newer,
            };
        }

        let slot = candidate as usize;
        let (newer, older) = (self.newer[slot], self.older[slot]);
        match newer {
            NIL => self.newest = older,
            newer => self.older[newer as usize] = older,
        }
        match older {
            NIL => self.oldest = newer,
            older => self.newer[older as usize] = newer,
        }
        self.hand = newer;
        self.len -= 1;
        Some(slot)
    }
}
