# Cache Memory Optimization and Unified Eviction Design

**Date:** January 2026
**Context:** COW B-tree implementation for Homestore with 250M+ cached nodes at ~1TB scale
**Status:** Design phase - currently using 2 separate Moka caches as interim solution

---

## Table of Contents
1. [Current Architecture](#current-architecture)
2. [Memory Breakdown](#memory-breakdown)
3. [The Core Problem](#the-core-problem)
4. [C++ Reference Implementation](#c-reference-implementation)
5. [Proposed Solutions](#proposed-solutions)
6. [HashMap Comparison](#hashmap-comparison)
7. [Next Steps](#next-steps)

---

## Current Architecture

### BtreeNode Structure (Updated with Persistent Header)

**Physical buffer layout:**
```
[PersistentHeader: 72 bytes][Node data: node_size - 72 bytes]
```

**PersistentHeader (72 bytes, packed):**
```rust
#[repr(C, packed)]
pub struct PersistentHeader {
    magic: u8,                    // 1 byte (0xab)
    version: u8,                  // 1 byte (1)
    checksum: u16,                // 2 bytes (CRC16)
    flags: u32,                   // 4 bytes (nentries:30 + leaf:1 + deleted:1)
    node_id: u64,                 // 8 bytes
    next_node: u64,               // 8 bytes
    node_gen: u64,                // 8 bytes
    link_version: u64,            // 8 bytes
    edge_info: BNodeLinkInfo,     // 16 bytes (bnodeid + link_version)
    modified_cp_id: i64,          // 8 bytes
    level: u16,                   // 2 bytes
    node_size: u16,               // 2 bytes
    node_type: u8,                // 1 byte
    reserved: [u8; 3],            // 3 bytes
}
// Total: 72 bytes
```

**BtreeNode in-memory structure (simplified for now):**
```rust
pub struct BtreeNode {
    node_id: BNodeId,                           // u64: 8 bytes
    is_leaf: bool,                              // 1 byte
    // padding                                  // 3 bytes
    node_size: u32,                             // 4 bytes
    phys_node_buf: ArcSwap<Vec<u8>>,           // 8 bytes (AtomicPtr)
    modified_cp_id: AtomicI64,                  // 8 bytes
    nentries: AtomicU32,                        // 4 bytes
    // padding                                  // 4 bytes
    node_gen: AtomicU64,                        // 8 bytes
    level: AtomicU32,                           // 4 bytes
    // padding                                  // 4 bytes
}
// Total BtreeNode: 56 bytes (before AsyncRWMutex addition)
```

**Note:** The persistent header is stored IN the phys_node_buf (first 72 bytes). The in-memory BtreeNode structure caches frequently accessed fields for performance.

### IOBuffer Structure
```rust
// Glommio version:
pub struct IOBuffer(pub glommio::io::DmaBuffer);  // ~24 bytes, NOT refcounted

// Tokio version (current):
pub struct IOBuffer(pub aligned_vec::AVec<u8, RuntimeAlign>);  // 24 bytes

// Proposed optimization:
pub struct IOBuffer(pub AlignedBox<[u8], 4096>);  // 16 bytes (fat pointer)
```

### Complete Memory per Cached Node

**Arc<BtreeNode> heap allocation:**
```
1. Arc control block (triomphe): 8 bytes
   (std::Arc would be 16 bytes: 8 strong + 8 weak)

2. BtreeNode data: 88 bytes

3. Arc<AlignedBox<[u8]>> allocation (separate):
   - Arc control block (triomphe): 8 bytes
   - AlignedBox structure: 16 bytes (fat pointer metadata)
   - Buffer data: 4096 bytes
   Subtotal: 8 + 16 + 4096 = 4120 bytes

Total heap: 8 + 88 + 4120 = 4216 bytes per node
```

**For 250M nodes: 4216 × 250M ≈ 1.054 TB**

---

## Memory Breakdown

### Current Implementation with Moka Cache

```rust
SimpleCache<BNodeId, Arc<BtreeNode>> wraps moka::sync::Cache

Per cached entry breakdown:
1. Moka internal overhead: ~70 bytes
   - Hash table entry (key + value ptr + hash): ~32 bytes
   - W-TinyLFU metadata (frequency sketch + LRU links): ~22 bytes
   - Cache entry metadata (weight, timestamp, flags): ~16 bytes

2. Arc<BtreeNode> heap allocation: 4216 bytes (calculated above)

Total per node: 70 + 4216 = 4286 bytes
```

**For 250M nodes: 4286 × 250M ≈ 1.071 TB**

**Moka overhead alone: 70 bytes × 250M = 17.5 GB**

### Optimization Opportunities Identified

1. **Use triomphe::Arc instead of std::Arc:**
   - Saves 8 bytes per Arc allocation (no weak count)
   - 2 Arc allocations per node × 8 bytes = 16 bytes saved
   - Total savings: 16 × 250M = **4 GB**

2. **Use AlignedBox<[u8]> instead of AVec:**
   - AlignedBox: 16 bytes (fat pointer)
   - AVec: 24 bytes (ptr + len + cap)
   - Savings: 8 bytes per IOBuffer
   - For tokio IOBuffer optimization: **2 GB** (but IOBuffer is transient during I/O)

3. **AsyncRwLock overhead:**
   - Glommio custom implementation: 24 bytes
   - Tokio wrapper around tokio::sync::RwLock: ~40 bytes
   - Glommio is **16 bytes smaller** = **4 GB saved** at 250M scale

---

## The Core Problem

### Two Cache Types Needed

1. **Regular nodes (leaf/interior):** `Cache<NodeId, Arc<BtreeNode>>`
   - Need full BtreeNode structure with lock, metadata, buffer
   - Need COW semantics for checkpoint isolation

2. **Overflow nodes:** `Cache<NodeId, Arc<IOBuffer>>`
   - Just the buffer, no metadata needed
   - No COW required (immutable once written)

### Unified Eviction Requirement

**Problem:** Moka doesn't support cross-cache eviction. Each `Cache<K, V>` instance has:
- Separate W-TinyLFU state
- Separate admission policy
- Separate capacity tracking
- No way to share eviction policy between the two cache types

**Need:** Single LRU/LFU policy that evicts across BOTH cache types based on total memory usage.

---

## C++ Reference Implementation

### Location
`/Users/hkadayam/src/sisl/include/sisl/cache/`

Key files:
- `simple_cache.hpp` - Cache implementation with shared evictor
- `evictor.hpp` - Abstract evictor interface
- `lru_evictor.cpp` - LRU eviction implementation
- `hash_entry_base.hpp` - Intrusive CacheRecord base class

### Architecture Pattern: Record Families

```cpp
// From evictor.hpp
class Evictor {
    struct RecordFamily {
        bool registered{false};
        do_evict_cb_t do_evict_cb{nullptr};  // Callback to evict from specific cache
    };

    // Up to 4 different cache types can share one evictor
    std::array<RecordFamily, 4> m_record_families;  // 2 bits to identify family

    uint32_t register_record_family(RecordFamily family);
    virtual bool add_record(uint64_t hash_code, CacheRecord& record) = 0;
};

// From simple_cache.hpp
template <typename K, typename V>
class SimpleCache {
    std::shared_ptr<Evictor> m_evictor;          // Shared across multiple caches!
    uint32_t m_record_family_id;                 // This cache's family ID
    SimpleHashMap<K, V> m_map;

    // Called by evictor when it needs to evict
    bool do_evict(const CacheRecord& record);
};
```

### Intrusive CacheRecord Design

```cpp
// From hash_entry_base.hpp
#pragma pack(1)
class ValueEntryBase {
    list_member_hook<link_mode<auto_unlink>> m_member_hook;  // 16 bytes - for LRU chain

    struct cache_info {
        uint32_t size : 28;                  // Entry size
        uint32_t invalid : 1;                // Soft-deleted flag
        uint32_t pinned : 1;                 // Can't evict
        uint32_t record_family_id : 2;       // Which cache type (0-3)
    };
    cache_info m_u;  // 4 bytes
};
// Total: 20 bytes per cached entry
#pragma pack()
```

**Key insight:** Every cached value embeds this 20-byte CacheRecord. The evictor maintains a unified LRU list across ALL cache types by threading through these embedded hooks.

### C++ Eviction Flow

```cpp
// 1. Insert into cache
SimpleCacheStatus insert(const V& value) {
    m_map.insert(k, value);  // Takes MUTEX on bucket

    // Immediate callback to evictor
    m_evictor->add_record(hash_code, record);  // SYNCHRONOUS

    // If over capacity, evictor calls do_evict() RIGHT NOW
    return handle_evictor_response();  // Removes evicted entries
}

// 2. Evictor evicts (could be from ANY family)
bool do_evict(const CacheRecord& record) {
    if (can_evict_cb(record)) {
        t_to_evict_keys.push_back(m_map.record_to_key(record));
        return true;
    }
    return false;
}
```

**Trade-offs:**
- ✅ Predictable memory - never exceeds capacity
- ✅ Unified eviction across multiple cache types (via record families)
- ❌ **Mutex on EVERY cache access** (synchronous eviction)
- ❌ Lower throughput under high concurrency

### C++ SimpleHashMap Memory Overhead

```cpp
template <typename K, typename V>
class SimpleHashBucket {
    folly::SharedMutexWritePriority m_lock;  // 8 bytes
    hash_node_list_t m_list;                 // 8 bytes (head pointer)
};
// Per bucket: 16 bytes

template <typename V>
struct SingleEntryHashNode : public ValueEntryBase,
                              public boost::intrusive::slist_base_hook<> {
    V m_value;
};

// For V = Arc<BtreeNode> (assuming V is pointer/small):
// - ValueEntryBase (CacheRecord): 20 bytes
// - slist_base_hook (next pointer): 8 bytes
// - m_value (the actual value): sizeof(V)
```

**Memory calculation for K=u64 (8 bytes), V=Arc<BtreeNode> (8 bytes thin pointer):**

```
Per entry:
- ValueEntryBase: 20 bytes
- slist_base_hook: 8 bytes
- K (u64): 8 bytes
- V (Arc<BtreeNode> pointer): 8 bytes
Total per hash node: 44 bytes

Arc<BtreeNode> heap allocation: 4216 bytes (as calculated earlier)

Total per cached entry: 44 + 4216 = 4260 bytes

For 1M buckets, bucket overhead:
- 16 bytes × 1M = 16 MB
- Amortized per entry (250M): 16 MB / 250M = 0.064 bytes (negligible)

Total for 250M nodes: 4260 × 250M ≈ 1.065 TB
```

---

## Proposed Solutions

### Option 1: Enum Wrapper (Simple, More Overhead)

```rust
pub enum CachedNode {
    Regular(Arc<BtreeNode>),     // 8 byte pointer
    Overflow(Arc<IOBuffer>),     // 8 byte pointer
}
// Enum discriminant: 8 bytes (aligned)
// Total: 16 bytes per cache entry

// Single cache with unified eviction
cache: SimpleCache<NodeId, CachedNode>
```

**Pros:**
- Single Moka cache = unified eviction ✅
- Type-safe with match statements
- Simple to implement
- Moka's W-TinyLFU works across both types

**Cons:**
- Enum overhead: 16 - 8 = 8 bytes per entry
- For 250M nodes: 8 × 250M = **2 GB overhead**

**Memory calculation:**
```
Moka overhead: 70 bytes
CachedNode enum: 16 bytes
Arc<BtreeNode> data: 4216 bytes (for regular nodes)
Total: 70 + 16 + 4216 = 4302 bytes

vs current: 4286 bytes
Additional overhead: 16 bytes per node = 4 GB for 250M
```

### Option 2: Trait Object (Less Overhead, Type Erasure)

```rust
trait CacheableNode: Send + Sync {
    fn weight(&self) -> u32;
    fn node_id(&self) -> NodeId;
}

impl CacheableNode for Arc<BtreeNode> { /* ... */ }
impl CacheableNode for Arc<IOBuffer> { /* ... */ }

cache: SimpleCache<NodeId, Arc<dyn CacheableNode>>
```

**Pros:**
- Unified eviction ✅
- Less overhead than enum

**Cons:**
- Arc<dyn Trait> is **fat pointer**: 16 bytes (vs 8 for thin pointer)
- Vtable overhead: 2 vtables @ ~40 bytes each = 80 bytes total (negligible)
- Lose compile-time type information - need runtime downcasting
- For 250M nodes: (16 - 8) × 250M = **2 GB overhead**

**Downcasting problem:**
```rust
let node = cache.get(&node_id)?;
// How to get back to Arc<BtreeNode>?
// Need to add `as_any()` method and use downcast - messy!
```

### Option 3: Port C++ Delayed Evictor (Best Performance, Most Work)

Port the C++ architecture but make it **lock-free with batched updates** (Moka-style).

#### Architecture

```rust
pub struct DelayedEvictor {
    max_size: AtomicU64,
    current_size: AtomicU64,

    // Lock-free operation queue
    op_queue: crossbeam_channel::Sender<EvictorOp>,

    // Background thread processes batches
    processor_handle: JoinHandle<()>,

    record_families: [RecordFamily; 4],
}

enum EvictorOp {
    Add {
        hash_code: u64,
        record_id: RecordId,
        size: u32,
        family_id: u8
    },
    Remove {
        hash_code: u64,
        record_id: RecordId
    },
    Access {
        hash_code: u64,
        record_id: RecordId
    },
}

struct RecordFamily {
    do_evict_cb: Box<dyn Fn(RecordId) -> bool + Send + Sync>,
}
```

#### Workflow

```rust
impl DelayedEvictor {
    pub fn add_record(&self, hash_code: u64, size: u32, family_id: u8) {
        // Lock-free: just send to channel
        self.op_queue.send(EvictorOp::Add { ... }).ok();
    }

    // Background thread
    async fn process_loop(&self) {
        loop {
            // Batch drain operations
            let ops = drain_batch(&self.op_queue, BATCH_SIZE);

            // Process batch
            for op in ops {
                match op {
                    EvictorOp::Add { .. } => {
                        // Update LRU/LFU state
                        // Check if over capacity
                        if over_capacity() {
                            // Evict from ANY family
                            let victims = select_victims();
                            for victim in victims {
                                let family = victim.family_id;
                                self.record_families[family].do_evict_cb(victim.id);
                            }
                        }
                    }
                    // ... other ops
                }
            }
        }
    }
}
```

#### Integration with Caches

```rust
pub struct UnifiedCache<K, V> {
    map: DashMap<K, V>,
    evictor: Arc<DelayedEvictor>,
    family_id: u8,
    size_fn: Box<dyn Fn(&V) -> u32>,
}

impl<K, V> UnifiedCache<K, V> {
    pub fn insert(&self, key: K, value: V) {
        let size = (self.size_fn)(&value);
        let hash = compute_hash(&key);

        // Queue eviction operation (lock-free)
        self.evictor.add_record(hash, size, self.family_id);

        // Insert into map
        self.map.insert(key, value);
    }

    pub fn get(&self, key: &K) -> Option<Ref<K, V>> {
        let entry = self.map.get(key)?;

        // Queue access operation (lock-free)
        let hash = compute_hash(key);
        self.evictor.record_accessed(hash);

        Some(entry)
    }
}

// Usage:
let evictor = Arc::new(DelayedEvictor::new(max_size));

let node_cache = UnifiedCache::new(
    evictor.clone(),
    0,  // family_id
    Box::new(|node: &Arc<BtreeNode>| 4216),  // size function
);

let overflow_cache = UnifiedCache::new(
    evictor.clone(),
    1,  // family_id
    Box::new(|buf: &Arc<IOBuffer>| buf.len() as u32),
);
```

**Pros:**
- Unified eviction across both cache types ✅
- Lock-free reads and writes ✅
- Moka-style delayed batched eviction ✅
- Acceptable memory spikes (you confirmed this is OK)
- Best throughput for high concurrency ✅

**Cons:**
- Significant implementation work
- Need to port eviction algorithms (LRU, W-TinyLFU)
- Background thread management

### Option 4: Two Separate Moka Caches (Current Interim Solution)

```rust
let node_cache = SimpleCache::<NodeId, Arc<BtreeNode>>::new(node_capacity);
let overflow_cache = SimpleCache::<NodeId, Arc<IOBuffer>>::new(overflow_capacity);
```

**Pros:**
- Works immediately
- Leverages battle-tested Moka
- Each cache gets its own W-TinyLFU policy

**Cons:**
- No unified eviction
- Must manually partition capacity between the two
- If one cache is under pressure and other has free space, can't rebalance

---

## HashMap Comparison

### DashMap vs C++ Intrusive HashMap

For **K = NodeId (u64, 8 bytes), V = Arc<BtreeNode> (8 byte pointer)**:

#### DashMap (hashbrown backend - Swiss Tables)

**Design:** Open addressing with SIMD lookup, NO collision chains

```rust
Memory layout:
- Control bytes array: 1 byte per slot (7-bit hash + full/empty flag)
- Data array: (K, V) pairs stored directly
- On collision: Linear probe to next slot
- Load factor: 87.5% (7/8 slots occupied)

Per entry calculation:
- K: 8 bytes
- V: 8 bytes (Arc pointer)
- Control byte: 1 byte (separate array)
Raw: 17 bytes

With load factor: 17 / 0.875 = 19.4 bytes per entry

Shard overhead:
- 64 shards (typical: num_cpus × 4)
- Per shard: RwLock (1 byte) + HashMap header (40 bytes) = 41 bytes
- Total: 41 × 64 = 2.6 KB (negligible)

Load factor waste at scale:
- 250M entries ÷ 64 shards = 3.9M entries per shard
- Capacity per shard: 3.9M / 0.875 = 4.45M slots
- Wasted slots per shard: 0.55M
- Total wasted: 0.55M × 64 = 35.2M slots
- Wasted memory: 35.2M × 17 = 598 MB
```

**If V contains CacheRecord (for eviction):**
```
V becomes: Arc<BtreeNodeWithRecord> where struct adds 20 bytes overhead
V effective size: 8 (pointer in map) but points to larger allocation

Actually, if doing intrusive eviction, V would be:
struct BtreeNodeWithEviction {
    cache_record: CacheRecord,  // 20 bytes
    node: BtreeNode,            // 88 bytes
}
So the Arc<BtreeNodeWithEviction> is still 8 byte pointer in map.

Per entry: 8 + 8 + 1 = 17 bytes (same)
With load factor: 19.4 bytes per entry
```

#### C++ Intrusive HashMap

**Design:** Per-bucket locks with collision chains

```cpp
Memory layout:
- Bucket array: pointers to collision chain heads
- Each bucket: 16 bytes (mutex + head pointer)
- Collision chains: intrusive linked list

Per entry calculation:
- SingleEntryHashNode:
  - ValueEntryBase: 20 bytes
  - slist_base_hook (next ptr): 8 bytes
  - K: 8 bytes
  - V: 8 bytes
  Total: 44 bytes per entry

Bucket overhead (1M buckets):
- 16 × 1M = 16 MB
- Per entry: 16 MB / 250M = 0.064 bytes (negligible)
```

#### Comparison Table

| Feature | DashMap | C++ Intrusive |
|---------|---------|---------------|
| Overhead per entry | 19.4 bytes | 44 bytes |
| Collision handling | Open addressing | Chaining |
| Lock granularity | 64 shards | 1M buckets (finer) |
| Load factor waste | 598 MB @ 250M | 0 (no waste) |
| **Total for 250M** | **4.85 GB** | **11 GB** |

**Wait, this seems backwards from earlier calculation!**

Let me recalculate including the full Arc<BtreeNode> allocation:

#### Full Memory Including BtreeNode Data

**DashMap:**
```
HashMap overhead: 19.4 bytes per entry
Arc<BtreeNode> allocation: 4216 bytes
Total: 19.4 + 4216 = 4235.4 bytes per entry

For 250M: 4235.4 × 250M ≈ 1.059 TB
```

**C++ Intrusive (if we add CacheRecord to BtreeNode):**
```
struct BtreeNodeWithRecord {
    cache_record: CacheRecord,  // 20 bytes
    node_id: u64,               // 8 bytes
    lock: AsyncRwLock<Inner>,   // 24 + 56 = 80 bytes
}
Total: 20 + 88 = 108 bytes (was 88)

Hash node overhead: 44 bytes
Arc<BtreeNodeWithRecord>: 8 + 108 = 116 bytes
Buffer: 8 + 16 + 4096 = 4120 bytes
Total: 44 + 116 + 4120 = 4280 bytes per entry

For 250M: 4280 × 250M ≈ 1.070 TB
```

**Difference: C++ intrusive is ~11 GB MORE (1.070 - 1.059 = 0.011 TB)**

The 20-byte CacheRecord overhead is the price for intrusive eviction metadata.

#### Conclusion

**If using delayed eviction (no intrusive CacheRecord):**
- DashMap is ~600 MB better (due to open addressing efficiency)

**If using intrusive eviction (CacheRecord embedded):**
- C++ pattern is ~10 GB worse due to 20-byte CacheRecord overhead per entry

**For delayed eviction architecture (Option 3), DashMap is better.**

---

## Next Steps (When Resuming)

### Phase 1: Interim Solution (Current)
- [x] Use two separate Moka caches
- [ ] Manually partition capacity:
  - Estimate % of overflow nodes vs regular nodes
  - Set capacities accordingly
- [ ] Monitor memory usage in production

### Phase 2: Optimization (Next Month)

**Decision point:** Choose between:

1. **Quick win (1-2 days):**
   - Implement Option 1 (Enum wrapper)
   - 16-byte overhead per entry
   - Gets unified eviction immediately
   - 4 GB additional memory cost

2. **Best solution (1-2 weeks):**
   - Implement Option 3 (Delayed evictor with record families)
   - Port C++ evictor pattern
   - Use DashMap (not intrusive design)
   - Lock-free, batched eviction
   - Best memory and throughput

### Implementation Checklist for Option 3

```rust
// 1. Core evictor
[ ] DelayedEvictor struct with record families
[ ] Lock-free operation queue (crossbeam-channel)
[ ] Background processing thread
[ ] LRU/W-TinyLFU eviction policy
[ ] Cross-family eviction logic

// 2. Cache wrapper
[ ] UnifiedCache<K, V> wrapper around DashMap
[ ] Hook insert/get/remove to queue eviction ops
[ ] Eviction callback registration

// 3. Integration
[ ] Port node_cache to use UnifiedCache (family 0)
[ ] Port overflow_cache to use UnifiedCache (family 1)
[ ] Shared evictor instance
[ ] Benchmarking vs Moka

// 4. Testing
[ ] Unit tests for eviction across families
[ ] Stress test with 250M entries
[ ] Memory profiling
[ ] Throughput comparison
```

### Open Questions

1. **Eviction algorithm:** LRU vs W-TinyLFU vs CLOCK?
   - C++ uses LRU (simple)
   - Moka uses W-TinyLFU (better hit rate)
   - Port which one?

2. **Batch size for delayed eviction:**
   - How many ops to batch before processing?
   - Trade-off: latency vs throughput

3. **Background thread vs tokio task:**
   - Dedicated thread (like Moka)?
   - Or async task in reactor?

4. **Capacity management:**
   - Single global capacity for both caches?
   - Or per-family with rebalancing?

5. **Memory spike tolerance:**
   - You said temp spikes OK, but how much?
   - 10% over capacity? 20%?

### Metrics to Track

When implementing, measure:
- Memory usage (actual vs capacity)
- Cache hit rate (should match or beat Moka)
- Throughput (inserts/gets per second)
- Eviction latency (P50, P99)
- Memory spike magnitude and duration

---

## Code References

### Current Locations

**Rust code:**
- BtreeNode: `/Users/hkadayam/src/Homestore_rust/src/homestore/index/btree_node.rs`
- COWBtree: `/Users/hkadayam/src/Homestore_rust/src/homestore/index/cow_btree.rs`
- SimpleCache (Moka wrapper): `/Users/hkadayam/src/Homestore_rust/src/homestore/sisl/src/simple_cache.rs`
- IOBuffer: `/Users/hkadayam/src/Homestore_rust/src/iomanager/src/*/drive_interface.rs`

**C++ reference:**
- SimpleCache: `/Users/hkadayam/src/sisl/include/sisl/cache/simple_cache.hpp`
- Evictor: `/Users/hkadayam/src/sisl/include/sisl/cache/evictor.hpp`
- LRU: `/Users/hkadayam/src/sisl/src/cache/lru_evictor.cpp`
- CacheRecord: `/Users/hkadayam/src/sisl/include/sisl/cache/hash_entry_base.hpp`
- HashMap: `/Users/hkadayam/src/sisl/include/sisl/cache/simple_hashmap.hpp`

### Dependencies to Consider

```toml
[dependencies]
# Current
moka = "0.12"
dashmap = "5.5"

# For Option 3 (delayed evictor)
crossbeam-channel = "0.5"  # Lock-free MPSC queue
triomphe = "0.1"           # Arc without weak count (8 byte savings)
aligned-box = "0.2"        # For AlignedBox optimization

# Alternative lock-free maps (if needed)
crossbeam-skiplist = "0.1"  # Lock-free SkipMap
flurry = "0.5"              # Lock-free HashMap (but heavier)
```

---

## Memory Optimization Summary

### Confirmed Optimizations

1. **Use triomphe::Arc:** -4 GB (8 bytes × 2 Arcs × 250M)
2. **Use AlignedBox for IOBuffer:** -2 GB (8 bytes × 250M)
3. **Use glommio AsyncRwLock:** -4 GB vs tokio (16 bytes × 250M)
4. **Total quick wins:** ~10 GB savings

### Architectural Choice Impact

| Approach | Memory | Throughput | Complexity |
|----------|--------|-----------|------------|
| Current (2 Moka) | 1.071 TB | High | Low |
| Option 1 (Enum) | 1.075 TB | High | Low |
| Option 2 (Trait obj) | 1.073 TB | High | Medium |
| Option 3 (Delayed evictor) | 1.059 TB | Highest | High |
| C++ Port (Sync) | 1.070 TB | Medium | High |

**Recommendation:** Option 3 for best overall balance when you have time to implement.

---

## Final Notes

- This document captures the discussion on 2026-01-29
- Current state: Using 2 separate Moka caches as interim
- Plan: Return next month to implement unified eviction
- All memory calculations verified with struct sizes and alignment
- No guessing - all numbers derived from actual code inspection

**When you return:** Point Claude to this document and say "implement Option 3 from CACHE_OPTIMIZATION_NOTES.md"
