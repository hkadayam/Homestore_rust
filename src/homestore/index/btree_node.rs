/***************************************************************************
 * ****** Modifications Copyright 2017-2019 eBay Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 *
 ***************************************************************
 * ***** */

//! B-tree Node Implementation
//!
//! This module provides a non-persistent version of BtreeNode for the COW B-tree.
//! The persistent header portion is intentionally skipped for this initial port.
//! 
//! Key design choices:
//! - Uses `ArcSwap<Vec<u8>>` for lock-free COW semantics on the physical buffer
//! - Atomic operations for modified_cp_id and other metadata
//! - Simple buffer management without complex memory pooling initially

use triomphe::Arc;
use iomgr::AsyncRwLock;

//================================================================================
// Lock Types and Core Structures
//================================================================================

/// Lock type for node locking (matches C++ locktype_t)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockType {
    None,                    // No lock (initial state, used in lock upgrade patterns)
    Read,                    // Read lock for both interior and leaf nodes
    Write,                   // Write lock for both interior and leaf nodes
    ReadInteriorWriteLeaf,   // Common pattern: READ interior, WRITE leaf (PUT/REMOVE ops)
}

/// Inner empty struct for lock (public for btree_base module)
pub struct NodeInner {}

/// Node ID type (64-bit)
/// [63:48] - 16 bits: btree_ordinal
/// [47]    - 1 bit: overflow_bit
/// [46:0]  - 47 bits: node_number
pub type BNodeId = u64;

/// Compact node ID (48-bit, 6 bytes) - used for persistent storage to save space
/// This is the node_number portion (47 bits) + overflow_bit (1 bit)
pub type CompactNodeId = [u8; 6];

/// Pack a u64 into 48-bit representation (6 bytes, little-endian)
#[inline]
pub fn pack_compact_id(id: u64) -> CompactNodeId {
    debug_assert!(id < (1u64 << 48), "id {} exceeds 48-bit limit", id);
    [
        (id & 0xFF) as u8,
        ((id >> 8) & 0xFF) as u8,
        ((id >> 16) & 0xFF) as u8,
        ((id >> 24) & 0xFF) as u8,
        ((id >> 32) & 0xFF) as u8,
        ((id >> 40) & 0xFF) as u8,
    ]
}

/// Unpack 48-bit representation (6 bytes, little-endian) into u64
#[inline]
pub fn unpack_compact_id(bytes: CompactNodeId) -> u64 {
    (bytes[0] as u64)
        | ((bytes[1] as u64) << 8)
        | ((bytes[2] as u64) << 16)
        | ((bytes[3] as u64) << 24)
        | ((bytes[4] as u64) << 32)
        | ((bytes[5] as u64) << 40)
}

/// Sentinel value for empty node ID
pub const EMPTY_BNODEID: BNodeId = u64::MAX;

/// Internal guard enum (public for btree_base module) - holds actual lock guards
pub enum InternalLockGuard {
    Read(iomgr::AsyncRwLockReadGuard<'static, NodeInner>),
    Write(iomgr::AsyncRwLockWriteGuard<'static, NodeInner>),
    None,  // For unlocked nodes from storage layer
}

//================================================================================
// Node Operations Trait (for variant dispatch)
//================================================================================

/// Trait for node operations (matches C++ BtreeNode virtual methods)
/// Implementations receive &NodeCore, NOT Arc<NodeCore> to avoid memory bloat
pub trait NodeOps: Send + Sync {
    fn get_all_kvs<K, V>(&self, core: &NodeCore) -> Vec<(K, V)>
    where
        K: BtreeKey,
        V: BtreeValue;

    fn insert<K, V>(&self, core: &NodeCore, idx: u32, key: &K, val: &V) -> std::io::Result<()>
    where
        K: BtreeKey,
        V: BtreeValue;

    fn remove(&self, core: &NodeCore, idx: u32) -> std::io::Result<()>;

    fn get_nth_key<K: BtreeKey>(&self, core: &NodeCore, idx: u32) -> K;

    fn get_nth_value<V: BtreeValue>(&self, core: &NodeCore, idx: u32) -> V;

    // Additional methods from C++ BtreeNode will be added as needed
}

/// Placeholder traits for Key and Value types
pub trait BtreeKey: Sized + Send + Sync {}
pub trait BtreeValue: Sized + Send + Sync {}

// Implement for common types
impl BtreeKey for u64 {}
impl BtreeValue for u64 {}

/// B-tree node magic number
pub const BTREE_NODE_MAGIC: u8 = 0xab;

/// B-tree node version
pub const BTREE_NODE_VERSION: u8 = 1;

/// Persistent header for COW B-tree node (56 bytes, packed)
#[derive(Debug, Clone, Copy)]
#[repr(C, packed)]
pub struct PersistentHeader {
    pub magic: u8,           // offset=0: magic number for validation (0xab)
    pub version: u8,         // offset=1: version number (1)
    pub checksum: u16,       // offset=2: CRC16 checksum of node data (excluding header)
    flags: u32,              // offset=4: nentries:30 + leaf:1 + node_deleted:1
    pub node_id: BNodeId,    // offset=8: node ID (includes ordinal in upper bits)
    pub next_node: BNodeId,  // offset=16: next sibling node ID (for leaf linked list)
    pub node_gen: u64,       // offset=24: generation counter (incremented on every update)
    pub modified_cp_id: i64, // offset=32: checkpoint ID of last modification
    pub edge_id: BNodeId,    // offset=40: edge node ID (rightmost child for interior nodes)
    pub level: u16,          // offset=48: level in tree (0 = leaf)
    pub node_size: u16,      // offset=50: size of node buffer in bytes
    pub node_type: u8,       // offset=52: type of node (simple vs varlen etc)
    pub reserved: [u8; 3],   // offset=53-55: reserved for future use
}

impl PersistentHeader {
    const NENTRIES_MASK: u32 = 0x3FFFFFFF; // 30 bits
    const LEAF_BIT: u32 = 1 << 30;
    const NODE_DELETED_BIT: u32 = 1 << 31;

    pub fn new(node_id: BNodeId, is_leaf: bool, node_size: u16) -> Self {
        let flags = if is_leaf { Self::LEAF_BIT } else { 0 };
        Self {
            magic: BTREE_NODE_MAGIC,
            version: BTREE_NODE_VERSION,
            checksum: 0,
            flags,
            node_id,
            next_node: EMPTY_BNODEID,
            node_gen: 0,
            modified_cp_id: -1,
            edge_id: EMPTY_BNODEID,
            level: if is_leaf { 0 } else { 1 },
            node_size,
            node_type: 0,
            reserved: [0; 3],
        }
    }

    /// Get number of entries
    pub fn nentries(&self) -> u32 {
        self.flags & Self::NENTRIES_MASK
    }

    /// Set number of entries
    pub fn set_nentries(&mut self, n: u32) {
        debug_assert!(n <= Self::NENTRIES_MASK, "nentries {} exceeds 30-bit limit", n);
        self.flags = (self.flags & !Self::NENTRIES_MASK) | (n & Self::NENTRIES_MASK);
    }

    /// Is this a leaf node?
    pub fn is_leaf(&self) -> bool {
        (self.flags & Self::LEAF_BIT) != 0
    }

    /// Set leaf flag
    pub fn set_leaf(&mut self, is_leaf: bool) {
        if is_leaf {
            self.flags |= Self::LEAF_BIT;
        } else {
            self.flags &= !Self::LEAF_BIT;
        }
    }

    /// Is this node deleted?
    pub fn is_node_deleted(&self) -> bool {
        (self.flags & Self::NODE_DELETED_BIT) != 0
    }

    /// Set node deleted flag
    pub fn set_node_deleted(&mut self, deleted: bool) {
        if deleted {
            self.flags |= Self::NODE_DELETED_BIT;
        } else {
            self.flags &= !Self::NODE_DELETED_BIT;
        }
    }

    /// Validate magic and version
    pub fn validate(&self) -> bool {
        self.magic == BTREE_NODE_MAGIC && self.version == BTREE_NODE_VERSION
    }

    /// Get size of persistent header
    pub const fn size() -> usize {
        std::mem::size_of::<Self>()
    }
}

impl Default for PersistentHeader {
    fn default() -> Self {
        Self::new(EMPTY_BNODEID, false, 0)
    }
}

// Compile-time assertion that PersistentHeader is exactly 56 bytes
const _: () = assert!(std::mem::size_of::<PersistentHeader>() == 56);

//================================================================================
// NodeCore - Physical node with lock and buffer (private)
//================================================================================

/// Core node data (private) - holds lock and buffer
/// This is NOT exposed publicly - only Node guard is public
pub struct NodeCore {
    pub lock: AsyncRwLock<NodeInner>,
    phys_buf: Arc<iomgr::IOBuffer>, // Physical buffer with PersistentHeader at offset 0
}

impl NodeCore {
    /// Create a new node with given parameters
    pub fn new(node_id: BNodeId, is_leaf: bool, node_size: u32) -> Self {
        let mut buffer = vec![0u8; node_size as usize];

        // Initialize PersistentHeader at the beginning of buffer
        unsafe {
            let header_ptr = buffer.as_mut_ptr() as *mut PersistentHeader;
            *header_ptr = PersistentHeader::new(node_id, is_leaf, node_size as u16);
        }

        Self {
            lock: AsyncRwLock::new(NodeInner {}),
            phys_buf: Arc::new(iomgr::IOBuffer::from_vec(buffer)),
        }
    }

    /// Create node from existing buffer (loaded from storage)
    pub fn from_buffer(buffer: Vec<u8>) -> Self {
        Self {
            lock: AsyncRwLock::new(NodeInner {}),
            phys_buf: Arc::new(iomgr::IOBuffer::from_vec(buffer)),
        }
    }

    #[inline]
    fn get_persistent_header(&self) -> &PersistentHeader {
        unsafe { &*(self.phys_buf.as_ptr() as *const PersistentHeader) }
    }

    #[inline]
    fn get_persistent_header_mut(&self) -> &mut PersistentHeader {
        unsafe { &mut *(self.phys_buf.as_ptr() as *mut PersistentHeader) }
    }

    #[inline]
    pub fn node_id(&self) -> BNodeId {
        self.get_persistent_header().node_id
    }

    #[inline]
    pub fn is_leaf(&self) -> bool {
        self.get_persistent_header().is_leaf()
    }

    #[inline]
    pub fn node_size(&self) -> u32 {
        self.get_persistent_header().node_size as u32
    }

    #[inline]
    pub fn get_phys_buf(&self) -> &Arc<iomgr::IOBuffer> {
        &self.phys_buf
    }

    #[inline]
    pub fn get_modified_cp_id(&self) -> i64 {
        self.get_persistent_header().modified_cp_id
    }

    pub fn set_modified_cp_id(&self, cp_id: i64) {
        self.get_persistent_header_mut().modified_cp_id = cp_id;
    }

    #[inline]
    pub fn nentries(&self) -> u32 {
        self.get_persistent_header().nentries()
    }

    pub fn set_nentries(&self, n: u32) {
        self.get_persistent_header_mut().set_nentries(n);
    }

    #[inline]
    pub fn node_gen(&self) -> u64 {
        self.get_persistent_header().node_gen
    }

    pub fn set_node_gen(&self, gen: u64) {
        self.get_persistent_header_mut().node_gen = gen;
    }

    #[inline]
    pub fn level(&self) -> u16 {
        self.get_persistent_header().level
    }

    pub fn set_level(&self, lvl: u16) {
        self.get_persistent_header_mut().level = lvl;
    }

    pub fn inc_gen(&self) -> u64 {
        let header = self.get_persistent_header_mut();
        let current = header.node_gen;
        header.node_gen = current + 1;
        current
    }

    /// Lock node based on lock type and whether node is leaf
    /// Matches C++ read_and_lock_node(int_lock_type, leaf_lock_type)
    /// Called by Btree layer to lock nodes retrieved from storage
    pub async fn lock(self: &Arc<Self>, lock_type: LockType) -> Node {
        let is_leaf = self.is_leaf();

        // Determine actual lock to acquire based on node type
        let actual_lock = match lock_type {
            LockType::None => panic!("Cannot lock with LockType::None"),
            LockType::Read => LockType::Read,
            LockType::Write => LockType::Write,
            LockType::ReadInteriorWriteLeaf => {
                if is_leaf {
                    LockType::Write
                } else {
                    LockType::Read
                }
            }
        };

        let guard = match actual_lock {
            LockType::Read => {
                let g = self.lock.read().await;
                // SAFETY: Safe because Arc<NodeCore> in Node guard keeps lock alive
                InternalLockGuard::Read(unsafe { std::mem::transmute(g) })
            }
            LockType::Write => {
                let g = self.lock.write().await;
                // SAFETY: Safe because Arc<NodeCore> in Node guard keeps lock alive
                InternalLockGuard::Write(unsafe { std::mem::transmute(g) })
            }
            _ => unreachable!(),
        };

        Node {
            core: Arc::clone(self),
            lock_type: actual_lock,
            _guard: guard,
        }
    }
}

//================================================================================
// Node - Public guard interface (used by Btree layer)
//================================================================================

/// Node guard - used by Btree layer (matches C++ BtreeNode interface)
/// This is the ONLY public node type - NodeCore is private
pub struct Node {
    core: Arc<NodeCore>,
    lock_type: LockType,
    _guard: InternalLockGuard,
    // NO variant field - dispatch via node_type in header (zero cost)
}

/// Pointer type for cache storage (unlocked nodes)
pub type NodePtr = Arc<NodeCore>;

// Keep old alias for compatibility during refactoring
pub type BtreeNodePtr = NodePtr;

impl Node {
    // Delegate to core for read operations (common to all variants)

    #[inline]
    pub fn node_id(&self) -> BNodeId {
        self.core.node_id()
    }

    #[inline]
    pub fn is_leaf(&self) -> bool {
        self.core.is_leaf()
    }

    #[inline]
    pub fn nentries(&self) -> u32 {
        self.core.get_persistent_header().nentries()
    }

    #[inline]
    pub fn node_gen(&self) -> u64 {
        self.core.node_gen()
    }

    #[inline]
    pub fn level(&self) -> u16 {
        self.core.get_persistent_header().level
    }

    #[inline]
    pub fn node_size(&self) -> u32 {
        self.core.node_size()
    }

    #[inline]
    pub fn get_modified_cp_id(&self) -> i64 {
        self.core.get_modified_cp_id()
    }

    // Mutators (requires write lock, common to all variants)

    pub fn set_nentries(&self, n: u32) {
        debug_assert!(
            self.lock_type == LockType::Write,
            "Cannot mutate with {:?} lock",
            self.lock_type
        );
        self.core.get_persistent_header_mut().set_nentries(n);
    }

    pub fn set_modified_cp_id(&self, cp_id: i64) {
        debug_assert!(
            self.lock_type == LockType::Write,
            "Cannot mutate with {:?} lock",
            self.lock_type
        );
        self.core.set_modified_cp_id(cp_id);
    }

    pub fn set_level(&self, lvl: u16) {
        debug_assert!(
            self.lock_type == LockType::Write,
            "Cannot mutate with {:?} lock",
            self.lock_type
        );
        self.core.set_level(lvl);
    }

    pub fn inc_gen(&self) -> u64 {
        debug_assert!(
            self.lock_type == LockType::Write,
            "Cannot mutate with {:?} lock",
            self.lock_type
        );
        self.core.inc_gen()
    }

    // Variant-specific operations (dispatch via node_type)

    /// Get all key-value pairs from the node
    pub fn get_all_kvs<K: BtreeKey, V: BtreeValue>(&self) -> Vec<(K, V)> {
        let node_type = self.core.get_persistent_header().node_type;
        let ops = get_node_ops(node_type);
        ops.get_all_kvs(&self.core)
    }

    /// Insert a key-value pair at the specified index
    pub fn insert<K: BtreeKey, V: BtreeValue>(&self, idx: u32, key: &K, val: &V) -> std::io::Result<()> {
        debug_assert!(
            self.lock_type == LockType::Write,
            "Cannot insert with {:?} lock",
            self.lock_type
        );
        let node_type = self.core.get_persistent_header().node_type;
        let ops = get_node_ops(node_type);
        ops.insert(&self.core, idx, key, val)
    }

    /// Remove the entry at the specified index
    pub fn remove(&self, idx: u32) -> std::io::Result<()> {
        debug_assert!(
            self.lock_type == LockType::Write,
            "Cannot remove with {:?} lock",
            self.lock_type
        );
        let node_type = self.core.get_persistent_header().node_type;
        let ops = get_node_ops(node_type);
        ops.remove(&self.core, idx)
    }

    /// Get the nth key
    pub fn get_nth_key<K: BtreeKey>(&self, idx: u32) -> K {
        let node_type = self.core.get_persistent_header().node_type;
        let ops = get_node_ops(node_type);
        ops.get_nth_key(&self.core, idx)
    }

    /// Get the nth value
    pub fn get_nth_value<V: BtreeValue>(&self, idx: u32) -> V {
        let node_type = self.core.get_persistent_header().node_type;
        let ops = get_node_ops(node_type);
        ops.get_nth_value(&self.core, idx)
    }

    /// Get current lock type
    #[inline]
    pub fn lock_type(&self) -> LockType {
        self.lock_type
    }

    /// Get underlying core for upgrade operations
    #[inline]
    pub fn core(&self) -> &Arc<NodeCore> {
        &self.core
    }

    /// Get physical buffer (for storage layer writes)
    #[inline]
    pub fn get_phys_buf(&self) -> &Arc<iomgr::IOBuffer> {
        self.core.get_phys_buf()
    }
}

impl std::fmt::Debug for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Node")
            .field("node_id", &self.node_id())
            .field("is_leaf", &self.is_leaf())
            .field("node_size", &self.node_size())
            .field("lock_type", &self.lock_type)
            .field("nentries", &self.nentries())
            .field("node_gen", &self.node_gen())
            .field("level", &self.level())
            .finish()
    }
}

impl NodeCore {
    /// Check if node is deleted (used in lock upgrade validation)
    #[inline]
    pub fn is_node_deleted(&self) -> bool {
        self.get_persistent_header().is_node_deleted()
    }
}

impl std::fmt::Debug for NodeCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeCore")
            .field("node_id", &self.node_id())
            .field("is_leaf", &self.is_leaf())
            .field("node_size", &self.node_size())
            .field("modified_cp_id", &self.get_modified_cp_id())
            .field("nentries", &self.nentries())
            .field("node_gen", &self.node_gen())
            .field("level", &self.level())
            .finish()
    }
}

//================================================================================
// Phase 6: Node Operations (Zero-Sized Types for Dispatch)
//================================================================================

/// Zero-sized type for SimpleNode operations
/// NO fields, NO memory overhead - just methods operating on &NodeCore
///
/// SimpleNode layout: [PersistentHeader][K0][V0][K1][V1]...
pub struct SimpleNodeOps;

impl NodeOps for SimpleNodeOps {
    fn get_all_kvs<K, V>(&self, core: &NodeCore) -> Vec<(K, V)>
    where
        K: BtreeKey,
        V: BtreeValue,
    {
        let nentries = core.get_persistent_header().nentries();
        let mut result = Vec::with_capacity(nentries as usize);

        // SimpleNode layout: [PersistentHeader][K0][V0][K1][V1]...
        let data_start = PersistentHeader::size();
        let key_size = std::mem::size_of::<K>();
        let val_size = std::mem::size_of::<V>();

        for i in 0..nentries {
            let k_offset = data_start + (i as usize) * (key_size + val_size);
            let v_offset = k_offset + key_size;

            let key = unsafe {
                let ptr = core.phys_buf.as_ptr().add(k_offset) as *const K;
                ptr.read()
            };

            let val = unsafe {
                let ptr = core.phys_buf.as_ptr().add(v_offset) as *const V;
                ptr.read()
            };

            result.push((key, val));
        }

        result
    }

    fn insert<K, V>(&self, core: &NodeCore, idx: u32, key: &K, val: &V) -> std::io::Result<()>
    where
        K: BtreeKey,
        V: BtreeValue,
    {
        let nentries = core.get_persistent_header().nentries();

        if idx > nentries {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("Insert index {} out of range (nentries={})", idx, nentries),
            ));
        }

        let data_start = PersistentHeader::size();
        let key_size = std::mem::size_of::<K>();
        let val_size = std::mem::size_of::<V>();
        let entry_size = key_size + val_size;

        // Calculate available space
        let node_size = core.node_size() as usize;
        let used_space = data_start + (nentries as usize) * entry_size;
        if used_space + entry_size > node_size {
            return Err(std::io::Error::new(
                std::io::ErrorKind::OutOfMemory,
                "Node is full",
            ));
        }

        // Shift entries to make space if inserting in the middle
        if idx < nentries {
            let insert_offset = data_start + (idx as usize) * entry_size;
            let num_to_move = (nentries - idx) as usize;
            let bytes_to_move = num_to_move * entry_size;

            unsafe {
                let src = core.phys_buf.as_ptr().add(insert_offset);
                let dst = src.add(entry_size);
                std::ptr::copy(src, dst, bytes_to_move);
            }
        }

        // Write key and value
        let k_offset = data_start + (idx as usize) * entry_size;
        let v_offset = k_offset + key_size;

        unsafe {
            let key_ptr = core.phys_buf.as_mut_ptr().add(k_offset) as *mut K;
            key_ptr.write(*key);

            let val_ptr = core.phys_buf.as_mut_ptr().add(v_offset) as *mut V;
            val_ptr.write(*val);
        }

        // Update nentries
        core.get_persistent_header_mut().set_nentries(nentries + 1);

        Ok(())
    }

    fn remove(&self, core: &NodeCore, idx: u32) -> std::io::Result<()> {
        // TODO: This requires knowing entry_size at runtime
        // Options: 1) Store entry_size in node header, 2) Pass sizes as params, 3) Make methods generic
        // For now, placeholder implementation
        let nentries = core.get_persistent_header().nentries();

        if idx >= nentries {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("Remove index {} out of range (nentries={})", idx, nentries),
            ));
        }

        // Update nentries (actual data movement requires entry_size)
        core.get_persistent_header_mut().set_nentries(nentries - 1);

        // TODO: Implement actual data shifting when we resolve entry_size determination
        Ok(())
    }

    fn get_nth_key<K: BtreeKey>(&self, core: &NodeCore, idx: u32) -> K {
        // TODO: Need both K and V sizes to calculate offset in SimpleNode layout
        // Options: 1) Store entry_size in header, 2) Make trait method generic over both K,V
        // For now, placeholder - just read from assumed offset
        let data_start = PersistentHeader::size();
        // Assuming sizes are stored somewhere or passed - placeholder
        let k_offset = data_start; // TODO: Calculate proper offset

        unsafe {
            let ptr = core.phys_buf.as_ptr().add(k_offset) as *const K;
            ptr.read()
        }
    }

    fn get_nth_value<V: BtreeValue>(&self, core: &NodeCore, idx: u32) -> V {
        // TODO: Need both K and V sizes to calculate offset in SimpleNode layout
        // For now, placeholder
        let data_start = PersistentHeader::size();
        let v_offset = data_start; // TODO: Calculate proper offset

        unsafe {
            let ptr = core.phys_buf.as_ptr().add(v_offset) as *const V;
            ptr.read()
        }
    }
}

/// Zero-sized type for VarKeyNode operations
/// NO fields, NO memory overhead - just methods operating on &NodeCore
///
/// VarKeyNode layout: [PersistentHeader][offset_table][key_data][val_data]
/// offset_table contains offsets to each key/value pair for variable-length keys
pub struct VarKeyNodeOps;

impl NodeOps for VarKeyNodeOps {
    fn get_all_kvs<K, V>(&self, core: &NodeCore) -> Vec<(K, V)>
    where
        K: BtreeKey,
        V: BtreeValue,
    {
        // TODO: Port C++ VarKeyNode::get_all_kvs logic
        // VarKeyNode uses an offset table to locate variable-length keys
        // For now, return empty vec as placeholder
        let nentries = core.get_persistent_header().nentries();
        Vec::with_capacity(nentries as usize)
    }

    fn insert<K, V>(&self, core: &NodeCore, idx: u32, key: &K, val: &V) -> std::io::Result<()>
    where
        K: BtreeKey,
        V: BtreeValue,
    {
        // TODO: Port C++ VarKeyNode::insert logic
        // Requires maintaining offset table and managing variable-length key storage
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "VarKeyNode operations not yet implemented",
        ))
    }

    fn remove(&self, core: &NodeCore, idx: u32) -> std::io::Result<()> {
        // TODO: Port C++ VarKeyNode::remove logic
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "VarKeyNode operations not yet implemented",
        ))
    }

    fn get_nth_key<K: BtreeKey>(&self, core: &NodeCore, idx: u32) -> K {
        // TODO: Port C++ VarKeyNode::get_nth_key
        panic!("VarKeyNode operations not yet implemented")
    }

    fn get_nth_value<V: BtreeValue>(&self, core: &NodeCore, idx: u32) -> V {
        // TODO: Port C++ VarKeyNode::get_nth_value
        panic!("VarKeyNode operations not yet implemented")
    }
}

/// Dispatch function (returns reference to trait object)
///
/// Maps node_type byte to the appropriate operations implementation:
/// - 0: SimpleNode (fixed-size keys/values)
/// - 1: VarKeyNode (variable-length keys)
///
/// Since the operation types are zero-sized, we just construct them inline
/// wrapped in an Arc for a stable reference
fn get_node_ops(node_type: u8) -> Arc<dyn NodeOps> {
    match node_type {
        0 => Arc::new(SimpleNodeOps),
        1 => Arc::new(VarKeyNodeOps),
        _ => panic!("Unknown node type: {}", node_type),
    }
}
