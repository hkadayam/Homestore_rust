# BlobStream Design Documentation

## Overview

`BlobStream` is a high-level construct in the BlobDevice that manages logical groupings of writes across multiple chunks. It provides efficient append-only write buffering with automatic chunk allocation.

## Core Concepts

### BlobStream

A `BlobStream` is a logical grouping of writes that:
- Owns a list of chunks (grows dynamically)
- Maintains one `WriteUnit` per segment within each chunk
- Persists metadata via `MetaBlk` with minimal state

**Key Properties:**
- `BlobStreamId`: Unique 64-bit identifier
- Chunks: Dynamic list that grows as space is needed
- WriteUnits: Ephemeral buffers, created on-demand, destroyed at CP flush
- Metadata: Only chunk list is persisted (via `MetaBlk`)

### WriteUnit

A `WriteUnit` is a per-segment write buffer that:
- Pre-allocates a block range at creation
- Accepts append-only writes (fixed-size buffers)
- Automatically seals when full or explicitly sealed
- Returns excess (unused) blocks on finalization

**Key Properties:**
- `base_blk_id`: Pre-allocated block range
- `blocks_per_buffer`: Fixed size for all appends
- Status: `Open` or `Sealed`
- Atomic consistency: BlkId returned from `append()` exactly matches buffer position

### ChunkSegmentId

A composite identifier combining chunk and segment into a single `u64`:
```
+----------------+----------------+--------------------------------+
| chunk_num (16) | reserved (16)  | segment_id (32)               |
+----------------+----------------+--------------------------------+
```

## Architecture

```
BlobStream (stream_id: 42)
  ├─ MetaBlk (name: "42", data: [chunk_1, chunk_5, chunk_12])
  ├─ Chunk 1
  │   ├─ Segment 0 → WriteUnit (base_blk: 100-199, status: Sealed)
  │   └─ Segment 1 → WriteUnit (base_blk: 200-299, status: Open)
  ├─ Chunk 5
  │   └─ Segment 0 → WriteUnit (base_blk: 500-599, status: Open)
  └─ Chunk 12
      └─ Segment 2 → WriteUnit (base_blk: 1200-1299, status: Open)
```

## Workflow

### 1. BlobDevice Initialization

```rust
// Create new BlobDevice (first boot)
let blob_dev = BlobDevice::create("my_blob", vdev).await?;
// - Registers as meta client with MetaBlkManager
// - No meta_client parameter needed

// Load existing BlobDevice (recovery)
let blob_dev = BlobDevice::load("my_blob", vdev).await?;
// - Registers/recovers as meta client
// - Loads all existing BlobStreams from metadata
```

### 2. Stream Creation

```rust
// Create stream with initial chunk
let stream_id = blob_dev.create_stream(None).await?;

// Stream creation:
// - Allocates first chunk from VirtualDev
// - Creates MetaBlk with name="stream_{id}"
// - Writes BlobStreamMetadata (only chunk list)
// - Returns unique stream_id
```

### 2. Cached Write (Append)

```rust
// User writes data
blob_dev.alloc_and_write(stream_id, buffer, WriteMode::Cached).await?;

// Internally:
// 1. Find/create WriteUnit for available segment
// 2. Append to WriteUnit
// 3. Return BlkId where data will be written
```

**WriteUnit Selection Algorithm:**
```
1. Try all segments in stream's existing chunks
2. If all full/sealed:
   - Allocate new chunk
   - Add to stream's chunk list
   - Update MetaBlk
   - Create WriteUnit for segment in new chunk
3. Append to selected WriteUnit
```

### 3. Checkpoint Flush

```rust
// CP flush triggered
blob_dev.cp_flush().await?;

// For each WriteUnit:
// 1. Finalize() → (buffers, used_blk_id, excess_blk_id)
// 2. writev(buffers, used_blk_id)
// 3. free_blk(excess_blk_id) if any
// 4. Destroy WriteUnit

// After flush:
// - All WriteUnits destroyed
// - Chunks remain (space can be reused)
// - Next write creates new WriteUnits
```

## Key Design Decisions

### 1. WriteUnit per Segment (not per Chunk)

**Rationale:** Segments provide natural alignment with block allocator portions, allowing better concurrency and space utilization.

### 2. Ephemeral WriteUnits

**Rationale:** 
- Created on-demand during writes
- Destroyed at CP flush
- Reduces memory footprint
- Clean lifecycle tied to checkpoint boundaries

### 3. Minimal Persisted State

**What's Persisted:** Only the list of chunk IDs in `MetaBlk`

**What's NOT Persisted:**
- WriteUnit state (ephemeral)
- Buffer contents (written at flush)
- Statistics (reconstructed on recovery)

**Rationale:** Minimizes I/O overhead and simplifies recovery

### 4. Append-Only with Fixed Buffer Size

**Rationale:**
- Simplifies block ID calculation
- Enables atomic append operation
- No fragmentation within WriteUnit
- Predictable space usage

### 5. Auto-seal on Full

**Rationale:**
- Prevents partial writes
- Clear state transition (Open → Sealed)
- Automatic space management

## Data Structures

### BlobStreamMetadata (Persisted)

```rust
struct BlobStreamMetadata {
    stream_id: BlobStreamId,
    chunk_ids: Vec<u32>,  // Only this is persisted!
}
```

### WriteUnit States

```
Created → Open → Sealed → Finalized → Destroyed
           │      │         │
           │      │         └─> Returns (buffers, used_blk, excess_blk)
           │      └─> No more appends
           └─> Accepting appends
```

### Atomic Append Consistency

```rust
// Critical: Lock ensures BlkId matches vector position
let mut inner = self.inner.lock();
let blk_id = calculate_blk_id(inner.next_offset);  // 1. Calculate
inner.pending_buffers.push(buffer);                // 2. Append
inner.next_offset += blocks;                       // 3. Increment
// BlkId returned == vector position guaranteed!
```

## Usage Examples

### Example 1: Basic Stream Usage

```rust
// Create stream
let stream_id = blob_dev.create_stream().await?;

// Write data (cached)
let buf1 = IOBuffer::from(vec![0u8; 4096]);
let blk_id_1 = blob_dev.alloc_and_write(stream_id, &buf1, WriteMode::Cached).await?;

// More writes...
let blk_id_2 = blob_dev.alloc_and_write(stream_id, &buf2, WriteMode::Cached).await?;

// Checkpoint flush
blob_dev.cp_flush().await?;

// WriteUnits destroyed, chunks available for reuse
```

### Example 2: WriteUnit Lifecycle

```rust
// Create WriteUnit with 100 blocks, 8 blocks per buffer
let base_blk_id = allocate_blocks(100);
let unit = WriteUnit::new(base_blk_id, 8);

// Append until full
for i in 0..12 {  // 12 buffers * 8 blocks = 96 blocks
    if let Some(blk_id) = unit.append(buffer) {
        println!("Written to {}", blk_id);
    } else {
        println!("Unit full/sealed");
        break;
    }
}

// Finalize for flush
let (buffers, write_blk_id, excess_blk_id) = unit.finalize();

// write_blk_id covers 96 blocks (used)
// excess_blk_id covers 4 blocks (unused tail)

vdev.writev(buffers, &write_blk_id).await?;
if let Some(excess) = excess_blk_id {
    vdev.free_blk(&excess)?;  // Free 4 unused blocks
}
```

### Example 3: Multi-Chunk Stream

```rust
let stream_id = blob_dev.create_stream().await?;

// Write to Chunk 1, Segment 0
blob_dev.alloc_and_write(stream_id, &buf, WriteMode::Cached).await?;

// ... more writes ...

// Chunk 1 fills up, automatically allocates Chunk 5
blob_dev.alloc_and_write(stream_id, &buf, WriteMode::Cached).await?;

// Stream now owns: [Chunk 1, Chunk 5]
// MetaBlk updated automatically
```

## Benefits

1. **Space Efficiency**: Chunks shared across writes, minimal fragmentation
2. **Performance**: Zero-copy IOBuffer handling, batched writes
3. **Scalability**: Dynamic chunk allocation, grows with data
4. **Simplicity**: Minimal persisted state, clear lifecycle
5. **Consistency**: Atomic append guarantees, no torn writes

## Trade-offs

1. **GC Complexity**: Deleted data mixed with live data across chunks
2. **Chunk Fragmentation**: Stream's data scattered across multiple chunks
3. **Fixed Buffer Size**: Less flexible than variable-size writes
4. **Memory Overhead**: Multiple WriteUnits active simultaneously

## Future Enhancements

1. **Write Coalescing**: Merge small writes into larger blocks
2. **Compaction**: Consolidate sparse chunks
3. **Stream Priorities**: QoS for different streams
4. **Tiering**: Move cold streams to slower storage

## File Location

- **Implementation**: `src/homestore/blob/blob_stream.rs`
- **Integration**: `src/homestore/blob/blob_dev.rs`
- **Module**: `src/homestore/blob/mod.rs`

## Dependencies

- `serde`: For metadata serialization
- `bincode`: For compact binary encoding
- `parking_lot`: For RwLock/Mutex primitives
- `iomgr`: For IOBuffer zero-copy handling
