# BlobStream Refactoring Summary

## Changes Implemented

### 1. BlobDevice Registration as Meta Client

**Before:**
```rust
BlobDevice::create(dev_name, vdev, meta_client).await?
BlobDevice::load(dev_name, vdev, meta_client).await?
```

**After:**
```rust
BlobDevice::create(dev_name, vdev).await?
BlobDevice::load(dev_name, vdev).await?
```

**Key Changes:**
- ✅ BlobDevice now registers itself as a meta client with MetaBlkManager
- ✅ No need to pass `meta_client` parameter
- ✅ Meta client name: `blob_dev_{dev_name}`
- ✅ Automatic recovery during `load()`

### 2. BlobStream Initialization

**New Methods:**
```rust
// Create new stream
BlobStream::new(
    stream_id,
    vdev,
    meta_client,
    config: Option<BlobStreamConfig>
).await?

// Load existing stream
BlobStream::load(
    stream_id,
    vdev,
    meta_client,
    config: Option<BlobStreamConfig>
).await?
```

**What Happens:**

#### `BlobStream::new()`
1. Allocates new chunk from VirtualDev (configurable size)
2. Creates MetaBlk with name `stream_{id}`
3. Writes BlobStreamMetadata (only chunk list)
4. Returns BlobStream instance

#### `BlobStream::load()`
1. Finds MetaBlk for `stream_{id}`
2. Reads BlobStreamMetadata
3. Loads chunk list from metadata
4. Returns BlobStream instance with recovered chunks

### 3. BlobStreamConfig

**New Configuration Structure:**
```rust
pub struct BlobStreamConfig {
    pub chunk_size: u64,           // Default: 128MB
    pub unit_alloc_size: u32,      // Default: 256 blocks
    pub min_alloc_blocks: u32,     // Default: 1
    pub max_alloc_blocks: u32,     // Default: 256
}
```

**Usage:**
```rust
// Use default config
let stream_id = blob_dev.create_stream(None).await?;

// Custom config
let config = BlobStreamConfig {
    chunk_size: 256 * 1024 * 1024,  // 256MB
    unit_alloc_size: 512,             // 512 blocks
    min_alloc_blocks: 8,
    max_alloc_blocks: 512,
};
let stream_id = blob_dev.create_stream(Some(config)).await?;
```

### 4. WriteUnit Allocation

**New Method in BlobStream:**
```rust
pub async fn create_unit(
    &self,
    cs_id: ChunkSegmentId,
    segment_id: SegmentId
) -> io::Result<Arc<WriteUnit>>
```

**Allocation Flow:**
1. Uses `vdev.alloc_blk()` with configurable unit size
2. Passes allocation hints:
   - `chunk_id_hint`: Target chunk
   - `desired_temp`: Segment ID for temperature
   - `min_blks_per_piece`: From config
   - `max_blks_per_piece`: From config
3. Creates WriteUnit with allocated `base_blk_id`
4. Stores in `active_units` map

### 5. Cached Write Flow (alloc_and_write)

**New Signature:**
```rust
pub async fn alloc_and_write(
    &self,
    stream_id: BlobStreamId,
    data: &IOBuffer,
    mode: WriteMode,
) -> io::Result<BlkId>
```

**Cached Write Algorithm:**
```
1. Get stream by stream_id
2. For each chunk in stream:
   a. Try to get/create WriteUnit for segment
   b. Try to append to WriteUnit
   c. If successful, return BlkId
   d. If full/sealed, continue to next chunk
3. If no space in any chunk:
   a. Allocate new chunk from VirtualDev
   b. Add chunk to stream (updates MetaBlk)
   c. Create WriteUnit for new chunk
   d. Append to WriteUnit
   e. Return BlkId
```

**Direct Write:**
- Allocates blocks immediately
- Writes directly to VirtualDev
- No WriteUnit buffering

### 6. Checkpoint Flush

**New Methods:**

#### BlobDevice::cp_flush()
```rust
pub async fn cp_flush(&self) -> io::Result<()>
```
- Flushes all BlobStreams
- Called during checkpoint

#### BlobStream::flush()
```rust
pub async fn flush(&self) -> io::Result<()>
```
- Finalizes all active WriteUnits
- Writes buffers via `vdev.writev()`
- Frees excess blocks
- Removes WriteUnits from active list

**Flush Flow:**
```
For each WriteUnit:
1. Finalize() → (buffers, used_blk_id, excess_blk_id)
2. writev(buffers, used_blk_id)
3. commit_blk(used_blk_id)
4. free_blk(excess_blk_id) if any
5. Remove from active_units map
```

### 7. Updated BlobDevice Structure

```rust
pub struct BlobDevice {
    name: String,
    vdev: Arc<VirtualDev>,
    blk_read_tracker: BlkReadTracker,
    meta_client: MetaClient,                    // NEW
    streams: RwLock<HashMap<StreamId, Arc<BlobStream>>>,  // NEW
    next_stream_id: AtomicU64,                  // NEW
}
```

### 8. Updated BlobStream Structure

```rust
pub struct BlobStream {
    id: BlobStreamId,
    chunks: RwLock<Vec<ChunkNum>>,
    active_units: RwLock<HashMap<ChunkSegmentId, Arc<WriteUnit>>>,
    meta_blk: MetaBlk,                                           // Stream metadata
    chunk_metablks: RwLock<HashMap<ChunkNum, MetaBlk>>,         // NEW: Chunk bitmaps
    vdev: Arc<VirtualDev>,                                       // NEW
    config: BlobStreamConfig,                                    // NEW
}
```

## API Changes Summary

### BlobDevice

| Method | Before | After |
|--------|--------|-------|
| `create()` | `(name, vdev, meta_client)` | `(name, vdev)` |
| `load()` | `(name, vdev, meta_client)` | `(name, vdev)` |
| `create_stream()` | ❌ N/A | ✅ `(config: Option<BlobStreamConfig>)` |
| `get_stream()` | ❌ N/A | ✅ `(stream_id)` |
| `alloc_and_write()` | `(data, hints, batch)` | `(stream_id, data, mode)` |
| `cp_flush()` | ❌ N/A | ✅ `()` |

### BlobStream

| Method | Before | After |
|--------|--------|-------|
| `new()` | ❌ N/A | ✅ `(id, vdev, meta_client, config)` |
| `load()` | ❌ N/A | ✅ `(id, vdev, meta_client, config)` |
| `create_unit()` | ❌ N/A | ✅ `(cs_id, segment_id)` |
| `add_chunk()` | `(chunk_num)` | `(chunk_num, meta_client)` - updates MetaBlk |
| `flush()` | ❌ N/A | ✅ `()` |

## Complete Usage Example

```rust
// 1. Create BlobDevice (first boot)
let blob_dev = Arc::new(BlobDevice::create("my_blob", vdev).await?);

// 2. Create a stream
let stream_id = blob_dev.create_stream(None).await?;

// 3. Cached writes
let buf1 = IOBuffer::from(vec![0u8; 4096]);
let blk_id_1 = blob_dev.alloc_and_write(stream_id, &buf1, WriteMode::Cached).await?;

let buf2 = IOBuffer::from(vec![1u8; 4096]);
let blk_id_2 = blob_dev.alloc_and_write(stream_id, &buf2, WriteMode::Cached).await?;

// 4. Direct write (immediate)
let buf3 = IOBuffer::from(vec![2u8; 4096]);
let blk_id_3 = blob_dev.alloc_and_write(stream_id, &buf3, WriteMode::Direct).await?;

// 5. Checkpoint flush (flushes all cached writes)
blob_dev.cp_flush().await?;

// 6. More writes after flush (creates new WriteUnits)
let blk_id_4 = blob_dev.alloc_and_write(stream_id, &buf1, WriteMode::Cached).await?;

// 7. Next checkpoint
blob_dev.cp_flush().await?;

// 8. On recovery
let blob_dev = Arc::new(BlobDevice::load("my_blob", vdev).await?);
// All streams automatically loaded!
```

## Benefits of Refactoring

1. **Simplified API**: No need to pass `meta_client` everywhere
2. **Self-Contained**: BlobDevice manages its own metadata
3. **Configurable**: Chunk size, unit allocation size, etc.
4. **Automatic Recovery**: Streams loaded automatically during `load()`
5. **Clean Separation**: BlobDevice → BlobStream → WriteUnit hierarchy
6. **Efficient Allocation**: Configurable min/max blocks per allocation
7. **Proper Lifecycle**: Clear create/load/flush operations

## Files Modified

1. **`src/homestore/blob/blob_stream.rs`**:
   - Added `BlobStreamConfig`
   - Added `new()` and `load()` methods
   - Added `create_unit()` method
   - Updated `add_chunk()` to persist metadata
   - Added `flush()` method
   - Updated structure with `vdev` and `config`

2. **`src/homestore/blob/blob_dev.rs`**:
   - Removed `meta_client` parameter from `create()`/`load()`
   - Added `meta_client` field (self-registered)
   - Added `streams` and `next_stream_id` fields
   - Added `create_stream()` and `get_stream()` methods
   - Refactored `alloc_and_write()` with stream_id
   - Added `cached_write()` and `direct_write()` helpers
   - Added `cp_flush()` method

3. **`src/homestore/blob/mod.rs`**:
   - Exported `BlobStreamConfig`
   - Exported `SegmentId`

## Migration Guide

### Before
```rust
// Old way
let meta_mgr = metablk_mgr();
let meta_client = meta_mgr.register_client("my_client").await?;
let blob_dev = BlobDevice::create("blob", vdev, &meta_client).await?;
```

### After
```rust
// New way
let blob_dev = BlobDevice::create("blob", vdev).await?;
// That's it! Meta client registered automatically
```

## Testing Checklist

- [ ] BlobDevice::create() registers meta client
- [ ] BlobDevice::load() recovers meta client and streams
- [ ] BlobStream::new() allocates chunk and creates MetaBlk
- [ ] BlobStream::load() reads MetaBlk and recovers chunks
- [ ] alloc_and_write() with Cached mode creates WriteUnits
- [ ] WriteUnit allocation uses configurable size
- [ ] New chunk allocation when existing chunks full
- [ ] cp_flush() flushes all streams
- [ ] WriteUnits destroyed after flush
- [ ] Excess blocks freed after finalization
- [ ] MetaBlk updated when chunks added
