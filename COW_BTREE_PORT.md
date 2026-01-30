# COW B-tree Port from C++ to Rust

## Summary

This document describes the port of the C++ COWBtree implementation to Rust, focusing on the basic node management operations.

## Ported Components

### 1. BtreeNode (btree_node.rs)

**C++ Source**: `Homestore/src/include/homestore/btree/detail/btree_node.hpp`

**Rust Port**: `src/homestore/index/btree_node.rs`

**What was ported**:
- Basic node structure with node ID, leaf flag, size
- Non-persistent version (PersistentHeader skipped as requested)
- Physical buffer using `ArcSwap<Vec<u8>>` for lock-free COW
- Atomic metadata: modified_cp_id, nentries, node_gen, level
- Buffer sharing and replacement methods

**Key differences**:
- C++ uses raw pointers + intrusive_ptr, Rust uses Arc + ArcSwap
- C++ has allocator tokens, Rust uses default allocator for now
- C++ has persistent header with checksum, Rust skips this initially
- Rust uses atomics for thread-safe metadata access

### 2. COWBtree (cow_btree.rs)

**C++ Source**: `Homestore/src/lib/index/cow_btree/cow_btree.cpp` + `cow_btree.h`

**Rust Port**: `src/homestore/index/cow_btree.rs`

**Ported operations**:

✅ **create_node()** (lines 78-90 in C++)
- Generate node ID
- Allocate node buffer
- Add to cache
- Add to dirty list
- Set modified CP ID

✅ **read_node()** (lines 97-127 in C++)
- Check cache first
- Look up block ID in map
- Read from vdev if not cached
- Add to cache on successful read
- Handle concurrent read races

✅ **write_node()** (lines 92-95 in C++)
- No-op implementation (write happens during flush)

✅ **refresh_node()** (lines 129-146 in C++)
- Check if already modified in current CP
- Implement COW if modified in older CP
- Add to dirty list
- Update modified CP ID

✅ **remove_node()** (lines 148-157 in C++)
- Add to deleted list
- Remove from cache

✅ **flush_nodes()** (lines 454-535 in C++)
- Iterate through dirty nodes
- Allocate blocks for each node
- Write node buffers to disk
- Update node ID → block ID map
- Free old blocks (COW)

**Not yet ported**:
- ❌ Map persistence (full map flush)
- ❌ Journal support (incremental updates)
- ❌ Superblock integration
- ❌ Crash recovery / load_existing
- ❌ Multi-threaded parallel flush
- ❌ BNodeMapWriteUnit (map serialization)
- ❌ FlushUnit optimization (packing multiple nodes)
- ❌ Allocator token support

### 3. Supporting Structures

**CompactBlkId** - Packed block ID representation (6 bytes)
**CompactNodeId** - 32-bit node ID (lower bits of BNodeId)
**FlushNodeInfo** - Node + buffer wrapper for flushing
**CPContext** - Checkpoint context (simplified)
**CPSession** - Per-checkpoint dirty/deleted node tracking

## Design Choices

### 1. ArcSwap for COW Buffers

**C++ Approach**:
```cpp
std::pair<uint8_t*, int32_t> share_phys_node_buf();
void set_phys_node_buf(uint8_t* buf);
```
- Manual reference counting
- Explicit buffer sharing/release

**Rust Approach**:
```rust
phys_node_buf: ArcSwap<Vec<u8>>
```
- Lock-free atomic load/store
- Automatic reference counting via Arc
- COW by cloning + swapping

**Benefits**:
- No locks on hot path (reads are atomic load)
- Automatic cleanup when no longer referenced
- Safe sharing across threads/checkpoints

### 2. DashMap for Node Cache

**C++ Approach**:
```cpp
shared<sisl::SimpleCache<bnodeid_t, BtreeNodePtr>> cache
```
- Custom cache implementation
- LRU eviction policy

**Rust Approach**:
```rust
cache: DashMap<BNodeId, BtreeNodePtr>
```
- Concurrent HashMap with sharding
- No eviction policy yet (can be added)
- Simple get/insert/remove API

**Trade-off**: Lost LRU eviction, gained simplicity and concurrency.

### 3. Simplified Checkpoint Sessions

**C++ Approach**:
- Complex state machine (DIRTYING, NODES_FLUSHING, NODES_FLUSHED, MAP_FLUSHING, MAP_FLUSHED, ALL_DONE)
- Parallel flushing with fiber coordination
- Incremental journal building

**Rust Approach**:
- Simplified state tracking
- Only 2 concurrent CP sessions (vs CPManager::max_concurrent_cps)
- No parallel flush yet
- No journal yet

**Rationale**: Start simple, add complexity as needed.

## API Comparison

### Creating a Node

**C++ API**:
```cpp
BtreeNodePtr COWBtree::create_node(bool is_leaf, CPContext* context);
```

**Rust API**:
```rust
pub fn create_node(&self, is_leaf: bool, cp_ctx: &CPContext) -> BtreeNodePtr;
```

**Similarity**: Nearly identical, Rust uses references instead of pointers.

### Reading a Node

**C++ API**:
```cpp
btree_status_t COWBtree::read_node(bnodeid_t node_id, BtreeNodePtr& node) const;
```

**Rust API**:
```rust
pub async fn read_node(&self, node_id: BNodeId) -> Result<BtreeNodePtr, BtreeStatus>;
```

**Differences**:
- Rust is async (C++ uses sync_read)
- Rust returns Result instead of out-parameter
- More idiomatic for Rust

### Refreshing a Node (COW)

**C++ API**:
```cpp
btree_status_t COWBtree::refresh_node(const BtreeNodePtr& node, 
                                      bool for_read_modify_write, 
                                      CPContext* context);
```

**Rust API**:
```rust
pub fn refresh_node(&self, node: &BtreeNodePtr, 
                    for_read_modify_write: bool, 
                    cp_ctx: &CPContext) -> BtreeStatus;
```

**Similarity**: Nearly identical signature.

### Flushing Nodes

**C++ API**:
```cpp
std::tuple<bool, unique<Journal>> COWBtree::flush_nodes(COWBtreeCPContext* cp_ctx);
```

**Rust API**:
```rust
pub async fn flush_nodes(&self, cp_ctx: &CPContext) -> Result<(), std::io::Error>;
```

**Differences**:
- Rust is async
- Rust doesn't return Journal yet (not implemented)
- Simplified return type

## Node ID Format

Both C++ and Rust use the same format:

```
| 32 bits: Ordinal | 32 bits: Compact Node ID |
|------------------|--------------------------|
|   (tree index)   |   (node within tree)     |
```

**Constants**:
- `BTREE_NODEID_BITS = 32`
- `BTREE_ORDINAL_BITS = 32`
- `BTREE_NODEID_MASK = 0xFFFFFFFF`

**Generation**:
```rust
fn generate_node_id(&self) -> BNodeId {
    let compact_id = self.next_node_id.fetch_add(1, Ordering::AcqRel);
    self.ordinal_shifted | (compact_id as u64)
}
```

## Testing

Created test skeleton in `src/homestore/index/tests/mod.rs`:
- `test_basic_create_and_read()`
- `test_refresh_cow()`
- `test_delete_node()`
- `test_multiple_checkpoints()`
- `test_node_creation()`
- `test_node_buffer_sharing()`

Tests are currently `#[ignore]` because they need real VirtualDev setup.

## Files Created

```
src/homestore/index/
├── mod.rs                      # Module exports
├── btree_node.rs              # BtreeNode implementation (268 lines)
├── cow_btree.rs               # COWBtree implementation (628 lines)
├── tests/
│   └── mod.rs                 # Test cases (163 lines)
└── README.md                  # Documentation (296 lines)
```

## Dependencies Added

```toml
arc-swap = "1.6"      # Already present
parking_lot = "0.12"  # Already present
dashmap = "6.0"       # ✅ ADDED
futures = "0.3"       # Already present
```

## Build Status

⚠️ **Not yet compiled** - As requested, significant changes are expected.

**Known issues**:
- Some imports may need adjustment
- Tests need VirtualDev test harness
- Integration with checkpoint manager pending
- Async/await patterns need validation

## Next Steps

### Phase 1: Compilation
1. Fix any compilation errors
2. Adjust imports and module structure
3. Validate async/await patterns

### Phase 2: Basic Testing
1. Create VirtualDev test harness
2. Enable and run basic tests
3. Verify create/read/flush cycle

### Phase 3: Advanced Features
1. Add persistent header to BtreeNode
2. Implement map persistence
3. Add journal support
4. Implement crash recovery

### Phase 4: Integration
1. Integrate with checkpoint manager
2. Add upper-layer B-tree algorithms
3. Performance testing and optimization
4. Port remaining C++ features

## References

### C++ Files Analyzed
- `Homestore/src/include/homestore/btree/btree.hpp` - Upper layer B-tree interface
- `Homestore/src/include/homestore/btree/detail/btree_node.hpp` - Node structure
- `Homestore/src/lib/index/cow_btree/cow_btree.h` - COW B-tree header
- `Homestore/src/lib/index/cow_btree/cow_btree.cpp` - COW B-tree implementation

### Rust Files Created
- `src/homestore/index/mod.rs`
- `src/homestore/index/btree_node.rs`
- `src/homestore/index/cow_btree.rs`
- `src/homestore/index/tests/mod.rs`
- `src/homestore/index/README.md`

### Updated Files
- `src/homestore/lib.rs` - Added index module export
- `src/homestore/Cargo.toml` - Added dashmap dependency

## Lines of Code

- **btree_node.rs**: ~270 lines
- **cow_btree.rs**: ~630 lines
- **tests/mod.rs**: ~165 lines
- **Total**: ~1,065 lines of Rust code
- **Documentation**: ~300 lines in README

Compared to C++ cow_btree.cpp (~943 lines), the Rust port is similar in size but more documented inline.
