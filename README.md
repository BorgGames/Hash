# Borg Hash

Content addressed block cache. Blocks are identified by their SHA-256, and clients read
them directly from a read-only memory map: no RPC and no system calls per read.

A single writer, the `hashd` daemon, adds blocks and evicts old ones
([SIEVE](https://sievecache.com)).

## Usage

```sh
cargo run --release --bin hashd -- [CACHE_DIR [SIZE_IN_BYTES]]
```

By default `hashd` keeps 64 GiB of 16 KiB blocks in the `Borg/Hash/Cache` subdirectory of
the local application data directory, and listens on `127.0.0.1:16384`.

On Linux and macOS disk space is only taken as the cache fills up. Make sure there is
enough of it, as `hashd` crashes if the disk gets full.

```rust
use borg_hash::{Client, DEFAULT_PORT, Reader, default_dir};

let reader = Reader::open(default_dir().ok_or("no home directory")?)?;
let mut buffer = vec![0; reader.block_size()];
match reader.read(&hash, 0, &mut buffer) {
    Some(len) => consume(&buffer[..len]),
    None => {
        let content = fetch_from_elsewhere(&hash)?;
        Client::connect(("127.0.0.1", DEFAULT_PORT))?.insert(&hash, &content)?;
    }
}
```

* `Reader::contains` quickly finds missing blocks, without affecting eviction.
* `Reader::read` asynchronously signals the use of a block to the writer by setting
  a byte in shared memory.
* `Reader::is_retired` tells that the writer replaced the cache file, so it has to be
  reopened.

## Guarantees

* A hit returns exactly the block that was inserted: the writer verifies hashes, and
  readers detect blocks evicted while being read.
* Readers never wait for the writer for long. If it stalls in the middle of an update,
  they may report a miss for a cached block.
* After an unclean shutdown all blocks are verified, and the cache can not be opened
  until `hashd` has done that.
* Changing the cache size or block size discards the cached blocks. On Windows this may
  require closing all readers.

## Protocol

Only used to insert blocks. Integers are little endian.

* greeting from the server: `"BHv1"`, block size: `u32`
* request: content length: `u32`, SHA-256, content
* response: `u8` (0: inserted, 1: hash mismatch, 2: shutting down)

## File format

For readers not using this library. Integers are in native byte order.

`cache.hash` consists of:

| offset | content |
|--------|---------|
| 0 | header: magic `"BorgHash"`, version (`u32`, 1), state (`u32`, 2: retired), block size (`u32`), slot count (`u32`), clean (`u32`) |
| 4096 | buckets, as many as slot count rounded up to a power of two: sequence (`u32`), head (`u32`) |
| after buckets | slots: sequence (`u32`), size (`u32`), next (`u32`), reserved (`u32`), SHA-256 |
| next multiple of 4096 | blocks: block size × slot count |

Slot `i` describes block `i`. `size` is the block length + 1 (0: empty slot). `head` and
`next` are slot index + 1 (0: end of the chain). The bucket of a block is the first 8 bytes
of its hash as a little endian integer, modulo the number of buckets.

Sequence numbers are odd while the writer is modifying. Readers must:

1. Read the bucket sequence, starting over if it is odd, and walk the chain (at most slot
   count steps).
2. For every slot, read its sequence **before** its size and hash, skipping the slot if the
   sequence is odd. If the slot is not empty and the hash matches, copy the block, and check
   that the slot sequence is still the same. Start over if it changed.
3. On a miss, check that the bucket sequence did not change. Otherwise start over.

Use acquire ordering after loading a sequence number or a link, and an acquire fence
before checking that a sequence number did not change.

After a hit set byte `i` of `cache.used` to 1.

If `clean` is 0 when opening the file, only use it if a writer holds an exclusive lock
(`flock` on Unix, `LockFileEx` on Windows) on `cache.ready`, and `state`, read after checking
the lock, is not 2.
