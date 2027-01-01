use std::fs::File;
use std::io::{Seek, SeekFrom, Write};
use std::net::{Ipv4Addr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::thread;
use std::time::{Duration, Instant};

use borg_hash::{Client, ContentHash, InsertError, Reader, Writer, serve};
use tempfile::TempDir;

const BLOCK_SIZE: usize = 4096;

fn insert(cache: &Writer, content: &[u8]) -> ContentHash {
    let hash = ContentHash::of(content);
    cache.insert(&hash, content).unwrap();
    hash
}

fn get(reader: &Reader, hash: &ContentHash) -> Option<Vec<u8>> {
    let mut buffer = vec![0; reader.block_size()];
    let len = reader.read(hash, 0, &mut buffer)?;
    buffer.truncate(len);
    Some(buffer)
}

/// Deterministic content of a pseudo-random length
fn block(seed: u64, max_len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let len = next() as usize % (max_len + 1);
    (0..len).map(|_| next() as u8).collect()
}

#[test]
fn reads_what_was_inserted() {
    let dir = TempDir::new().unwrap();
    let cache = Writer::open(dir.path(), BLOCK_SIZE, 16).unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    assert_eq!(reader.block_size(), BLOCK_SIZE);

    let content: Vec<u8> = (0..1001).map(|i| i as u8).collect();
    let hash = ContentHash::of(&content);
    assert!(!reader.contains(&hash));
    assert_eq!(get(&reader, &hash), None);

    cache.insert(&hash, &content).unwrap();
    assert!(reader.contains(&hash));
    assert_eq!(get(&reader, &hash).as_ref(), Some(&content));

    for offset in [1, 7, 8, 9, 997, 1000, 1001, 5000] {
        for len in [0, 1, 3, 8, 17, 2000] {
            let mut buffer = vec![0; len];
            let expected = &content[offset.min(content.len())..];
            let expected = &expected[..expected.len().min(len)];
            let read = reader.read(&hash, offset, &mut buffer).unwrap();
            assert_eq!(&buffer[..read], expected, "offset {offset}, len {len}");
        }
    }

    let empty = insert(&cache, &[]);
    assert_eq!(get(&reader, &empty), Some(Vec::new()));
    let full = vec![42; BLOCK_SIZE];
    let full_hash = insert(&cache, &full);
    assert_eq!(get(&reader, &full_hash), Some(full));
}

#[test]
fn rejects_invalid_blocks() {
    let dir = TempDir::new().unwrap();
    let cache = Writer::open(dir.path(), BLOCK_SIZE, 16).unwrap();

    let wrong = ContentHash::of(b"something else");
    assert!(matches!(
        cache.insert(&wrong, b"content"),
        Err(InsertError::HashMismatch)
    ));
    let large = vec![0; BLOCK_SIZE + 1];
    assert!(matches!(
        cache.insert(&ContentHash::of(&large), &large),
        Err(InsertError::TooLarge)
    ));
    assert!(!Reader::open(dir.path()).unwrap().contains(&wrong));
}

#[test]
fn blocks_used_by_readers_survive_eviction() {
    let dir = TempDir::new().unwrap();
    let cache = Writer::open(dir.path(), BLOCK_SIZE, 2).unwrap();
    let reader = Reader::open(dir.path()).unwrap();

    let a = insert(&cache, b"a");
    let b = insert(&cache, b"b");
    // presence checks are not uses
    assert!(reader.contains(&b));
    assert!(get(&reader, &a).is_some());

    let c = insert(&cache, b"c");

    assert!(reader.contains(&a));
    assert!(!reader.contains(&b));
    assert!(reader.contains(&c));
}

#[test]
fn colliding_and_evicted_entries_stay_consistent() {
    let dir = TempDir::new().unwrap();
    // 5 slots share 8 buckets, so chains form and are unlinked from all positions
    let cache = Writer::open(dir.path(), BLOCK_SIZE, 5).unwrap();
    let reader = Reader::open(dir.path()).unwrap();

    let mut hashes = Vec::new();
    for seed in 0..1000 {
        let content = block(seed, 64);
        let hash = insert(&cache, &content);
        if hashes.contains(&hash) {
            continue;
        }
        hashes.push(hash);
        // reading some of the older blocks shuffles the eviction order
        get(&reader, &hashes[seed as usize * 7 % hashes.len()]);

        assert_eq!(get(&reader, &hash), Some(content));
        let present = hashes.iter().filter(|h| reader.contains(h)).count();
        assert_eq!(present, hashes.len().min(5));
    }
}

#[test]
fn persists_across_restarts() {
    let dir = TempDir::new().unwrap();
    let cache = Writer::open(dir.path(), BLOCK_SIZE, 16).unwrap();
    let hash = insert(&cache, b"persistent");
    cache.close().unwrap();
    assert!(matches!(
        cache.insert(&ContentHash::of(b"late"), b"late"),
        Err(InsertError::Closed)
    ));
    drop(cache);

    let reader = Reader::open(dir.path()).unwrap();
    assert_eq!(get(&reader, &hash), Some(b"persistent".to_vec()));

    let _cache = Writer::open(dir.path(), BLOCK_SIZE, 16).unwrap();
    assert_eq!(get(&reader, &hash), Some(b"persistent".to_vec()));
}

#[test]
fn corrupted_blocks_are_dropped_after_a_crash() {
    let dir = TempDir::new().unwrap();
    let cache = Writer::open(dir.path(), BLOCK_SIZE, 2).unwrap();
    let intact = insert(&cache, b"intact");
    let corrupted = insert(&cache, b"corrupted");
    // dropping without closing is what a crash looks like
    drop(cache);
    // the contents can not be trusted until a writer checks them
    assert!(Reader::open(dir.path()).is_err());

    let mut file = File::options()
        .write(true)
        .open(dir.path().join("cache.hash"))
        .unwrap();
    // the second slot has the last block in the file
    file.seek(SeekFrom::End(-(BLOCK_SIZE as i64))).unwrap();
    file.write_all(b"garbage").unwrap();
    drop(file);

    let cache = Writer::open(dir.path(), BLOCK_SIZE, 2).unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    assert!(reader.contains(&intact));
    assert!(!reader.contains(&corrupted));

    // the freed slot is reused without evicting the intact block
    let new = insert(&cache, b"new");
    assert!(reader.contains(&intact));
    assert!(reader.contains(&new));
}

#[test]
fn changing_geometry_retires_the_old_file() {
    let dir = TempDir::new().unwrap();
    let cache = Writer::open(dir.path(), BLOCK_SIZE, 16).unwrap();
    let hash = insert(&cache, b"old");
    cache.close().unwrap();
    drop(cache);
    let old = Reader::open(dir.path()).unwrap();
    assert!(!old.is_retired());

    // Windows does not allow to delete mapped files
    if cfg!(windows) {
        return;
    }
    let _cache = Writer::open(dir.path(), BLOCK_SIZE, 8).unwrap();
    assert!(old.is_retired());
    assert!(old.contains(&hash));
    let new = Reader::open(dir.path()).unwrap();
    assert!(!new.is_retired());
    assert!(!new.contains(&hash));
}

#[test]
fn rejects_a_crashed_file_replaced_by_the_running_writer() {
    let dir = TempDir::new().unwrap();
    Writer::open(dir.path(), BLOCK_SIZE, 16)
        .unwrap()
        .close()
        .unwrap();
    // What a reader sees, if it maps a crashed file right before a writer replaces it:
    // the state (at offset 12) is retired, and the clean flag (at offset 24) is not set
    let mut file = File::options()
        .write(true)
        .open(dir.path().join("cache.hash"))
        .unwrap();
    for (offset, value) in [(12, 2u32), (24, 0)] {
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&value.to_ne_bytes()).unwrap();
    }
    // the lock of the writer, which has recovered the replacement
    let ready = File::open(dir.path().join("cache.ready")).unwrap();
    ready.lock().unwrap();

    assert!(Reader::open(dir.path()).is_err());
}

#[test]
fn only_one_writer() {
    let dir = TempDir::new().unwrap();
    let _cache = Writer::open(dir.path(), BLOCK_SIZE, 16).unwrap();
    assert!(Writer::open(dir.path(), BLOCK_SIZE, 16).is_err());
}

/// Concurrent reads and writes must never produce corrupted data.
#[test]
fn concurrent_read_write_produces_no_corruption() {
    // Few slots, so that eviction happens constantly and readers race with it
    const SLOTS: usize = 8;
    const BLOCKS: u64 = 32;

    let dir = TempDir::new().unwrap();
    let cache = Writer::open(dir.path(), BLOCK_SIZE, SLOTS).unwrap();
    let blocks: Vec<_> = (0..BLOCKS)
        .map(|seed| {
            let content = block(seed, BLOCK_SIZE);
            (ContentHash::of(&content), content)
        })
        .collect();
    let stop = AtomicBool::new(false);
    let hits = AtomicUsize::new(0);

    thread::scope(|scope| {
        for writer in 0..2 {
            let (cache, blocks, stop) = (&cache, &blocks, &stop);
            scope.spawn(move || {
                for i in (writer..).step_by(3) {
                    if stop.load(Relaxed) {
                        break;
                    }
                    let (hash, content) = &blocks[i % blocks.len()];
                    cache.insert(hash, content).unwrap();
                }
            });
        }
        for thread in 0..4 {
            let (blocks, stop, hits, dir) = (&blocks, &stop, &hits, dir.path());
            scope.spawn(move || {
                // separate mapping, like another process would have
                let reader = Reader::open(dir).unwrap();
                let mut buffer = vec![0; BLOCK_SIZE];
                for i in (thread..).step_by(5) {
                    if stop.load(Relaxed) {
                        break;
                    }
                    let (hash, content) = &blocks[i % blocks.len()];
                    let offset = i % 13;
                    if let Some(len) = reader.read(hash, offset, &mut buffer) {
                        let expected = &content[offset.min(content.len())..];
                        assert!(&buffer[..len] == expected, "corrupted block {hash:?}");
                        hits.fetch_add(1, Relaxed);
                    }
                }
            });
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            thread::sleep(Duration::from_millis(50));
        }
        stop.store(true, Relaxed);
    });

    assert!(hits.load(Relaxed) > 0);
}

#[test]
fn inserts_over_tcp() {
    let dir = TempDir::new().unwrap();
    // room for all blocks, so that none of them gets evicted before it is read
    let cache = Arc::new(Writer::open(dir.path(), BLOCK_SIZE, 128).unwrap());
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || serve(listener, cache));

    thread::scope(|scope| {
        for client in 0..4 {
            let dir = dir.path();
            scope.spawn(move || {
                let mut server = Client::connect(address).unwrap();
                assert_eq!(server.block_size(), BLOCK_SIZE);
                let reader = Reader::open(dir).unwrap();

                for seed in 0..16 {
                    let content = block(client * 100 + seed, BLOCK_SIZE);
                    let hash = ContentHash::of(&content);
                    server.insert(&hash, &content).unwrap();
                    assert_eq!(get(&reader, &hash), Some(content));
                }

                let wrong = ContentHash::of(b"something else");
                assert!(matches!(
                    server.insert(&wrong, b"content"),
                    Err(InsertError::HashMismatch)
                ));
                // the connection remains usable
                server.insert(&ContentHash::of(b"x"), b"x").unwrap();
            });
        }
    });
}
