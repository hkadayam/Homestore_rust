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

//! Btree Base Layer
//!
//! This is the upper layer of the btree architecture that handles ALL locking logic.
//! Storage layers (COWBtree, MemBtree) handle ONLY persistence/storage, NO locking.
//!
//! Architecture:
//! ```
//! Btree (this layer) - handles ALL locking
//!   ↓
//! UnderlyingBtree trait (COWBtree/MemBtree) - handles ONLY storage/persistence
//!   ↓
//! Node/NodeCore (core library) - tangent to both layers
//! ```

use std::io;
use std::sync::Arc;
use iomgr::{AsyncRwLock, AsyncRwLockReadGuard, AsyncRwLockWriteGuard};

use super::btree_node::{BNodeId, Node, NodeCore, LockType, InternalLockGuard, BtreeKey, BtreeValue};

//================================================================================
// Error Types
//================================================================================

#[derive(Debug)]
pub enum BtreeError {
    /// Lock upgrade failed due to concurrent modification - retry operation
    Retry,
    /// Node not found in storage
    NodeNotFound,
    /// I/O error from storage layer
    Io(io::Error),
}

impl From<io::Error> for BtreeError {
    fn from(e: io::Error) -> Self {
        BtreeError::Io(e)
    }
}

//================================================================================
// Phase 5: Lock Upgrade Functions (Standalone, NOT Node methods)
//================================================================================

/// Upgrade single node lock from READ to WRITE (matches C++ upgrade_node_lock)
///
/// This is a standalone function in btree_base.rs, NOT a method on Node struct.
/// Matches C++ implementation in btree_node_mgr.ipp.
///
/// # Process
/// 1. Drop current lock
/// 2. Reacquire WRITE lock
/// 3. Validate node wasn't modified (check node_gen and deleted flag)
/// 4. Return Retry error if validation fails
///
/// # Arguments
/// * `guard` - Current node guard (will be dropped)
///
/// # Returns
/// * `Ok(Node)` - New guard with WRITE lock
/// * `Err(BtreeError::Retry)` - Node was modified, caller must retry operation
pub async fn upgrade_node_lock(
    guard: Node,
) -> Result<Node, BtreeError> {
    let core = guard.core().clone();
    let prev_gen = core.node_gen();

    // Drop current lock
    drop(guard);

    // Acquire WRITE lock
    let write_guard = core.lock.write().await;

    // Validate node wasn't modified
    if core.is_node_deleted() || core.node_gen() != prev_gen {
        return Err(BtreeError::Retry);
    }

    // Create new guard with WRITE lock
    // SAFETY: Arc<NodeCore> in Node keeps the lock alive, so 'static transmute is safe
    let write_guard = unsafe { std::mem::transmute(write_guard) };
    Ok(Node {
        core,
        lock_type: LockType::Write,
        _guard: InternalLockGuard::Write(write_guard),
    })
}

/// Upgrade parent and child node locks to WRITE (matches C++ upgrade_node_locks)
///
/// This is a standalone function, NOT a method on Node. Upgrades both nodes atomically.
///
/// # Process
/// 1. Drop both current locks
/// 2. Reacquire WRITE locks for both (parent first, then child)
/// 3. Validate both nodes weren't modified
/// 4. Return Retry error if either validation fails
///
/// # Arguments
/// * `parent_guard` - Current parent node guard (will be dropped)
/// * `child_guard` - Current child node guard (will be dropped)
///
/// # Returns
/// * `Ok((Node, Node))` - New guards with WRITE locks (parent, child)
/// * `Err(BtreeError::Retry)` - One or both nodes modified, caller must retry
pub async fn upgrade_node_locks(
    parent_guard: Node,
    child_guard: Node,
) -> Result<(Node, Node), BtreeError> {
    let parent_core = parent_guard.core().clone();
    let child_core = child_guard.core().clone();
    let parent_prev_gen = parent_core.node_gen();
    let child_prev_gen = child_core.node_gen();

    // Drop both locks
    drop(child_guard);
    drop(parent_guard);

    // Acquire WRITE locks (parent first, then child - matches C++ ordering)
    let parent_write = parent_core.lock.write().await;
    let child_write = child_core.lock.write().await;

    // Validate both nodes
    if parent_core.is_node_deleted() || parent_core.node_gen() != parent_prev_gen
        || child_core.is_node_deleted() || child_core.node_gen() != child_prev_gen
    {
        return Err(BtreeError::Retry);
    }

    // Create new guards with WRITE locks
    // SAFETY: Arc<NodeCore> in Node keeps the lock alive, so 'static transmute is safe
    let parent_write = unsafe { std::mem::transmute(parent_write) };
    let child_write = unsafe { std::mem::transmute(child_write) };

    Ok((
        Node {
            core: parent_core,
            lock_type: LockType::Write,
            _guard: InternalLockGuard::Write(parent_write),
        },
        Node {
            core: child_core,
            lock_type: LockType::Write,
            _guard: InternalLockGuard::Write(child_write),
        },
    ))
}

//================================================================================
// Phase 7: Btree Upper Layer (Handles ALL Locking)
//================================================================================

/// Trait for underlying storage implementation (COWBtree, MemBtree)
///
/// Storage layers handle ONLY persistence/storage, NO locking.
/// All locking is handled by the Btree layer above.
pub trait UnderlyingBtree: Send + Sync {
    /// Read node from storage - returns UNLOCKED node
    ///
    /// The Btree layer is responsible for locking the returned node.
    async fn read_node(&self, id: BNodeId) -> Result<Arc<NodeCore>, BtreeError>;

    /// Write node to storage
    ///
    /// The node is already locked by the Btree layer before this call.
    async fn write_node(&self, node: &Node) -> Result<(), BtreeError>;

    /// Create new node in storage
    ///
    /// Returns UNLOCKED node that Btree layer will lock as needed.
    async fn create_node(&self, node_id: BNodeId, is_leaf: bool, node_type: u8) -> Result<Arc<NodeCore>, BtreeError>;

    /// Delete node from storage (for cleanup)
    async fn delete_node(&self, id: BNodeId) -> Result<(), BtreeError>;
}

/// Tree lock guard (shared) - ensures guard lives through operation scope
///
/// **CRITICAL**: This guard MUST be held for the entire operation scope!
/// If it drops early, the tree becomes unprotected while still operating.
pub struct TreeLockGuard<'a> {
    _guard: AsyncRwLockReadGuard<'a, ()>,
}

/// Tree lock guard (exclusive) - for root split/collapse operations
///
/// **CRITICAL**: This guard MUST be held for the entire operation scope!
pub struct TreeLockGuardExclusive<'a> {
    _guard: AsyncRwLockWriteGuard<'a, ()>,
}

/// Btree upper layer - handles ALL locking logic
///
/// The storage layer (COWBtree/MemBtree) handles ONLY persistence/storage.
/// This layer is responsible for:
/// - Tree-wide locking (btree_lock)
/// - Node-level locking (via read_and_lock_node)
/// - Lock upgrades (via upgrade_node_lock/upgrade_node_locks functions)
pub struct Btree<K, V>
where
    K: BtreeKey,
    V: BtreeValue,
{
    /// Tree-wide lock (matches C++ m_btree_lock)
    ///
    /// Protects root node changes and tree structure modifications.
    /// - Shared lock: Normal operations (GET/PUT/REMOVE)
    /// - Exclusive lock: Root split/collapse
    btree_lock: AsyncRwLock<()>,

    /// Underlying storage (COWBtree or MemBtree)
    ///
    /// Handles persistence only, NO locking.
    storage: Box<dyn UnderlyingBtree>,

    /// Root node ID
    root_node_id: BNodeId,

    _phantom: std::marker::PhantomData<(K, V)>,
}

impl<K, V> Btree<K, V>
where
    K: BtreeKey,
    V: BtreeValue,
{
    /// Create a new Btree with the given storage backend
    pub fn new(storage: Box<dyn UnderlyingBtree>, root_node_id: BNodeId) -> Self {
        Self {
            btree_lock: AsyncRwLock::new(()),
            storage,
            root_node_id,
            _phantom: std::marker::PhantomData,
        }
    }

    /// Acquire shared tree lock (for normal operations)
    ///
    /// **MUST hold returned guard for entire operation!**
    ///
    /// Used for normal operations (GET/PUT/REMOVE) that don't modify root.
    pub async fn lock_tree_shared(&self) -> TreeLockGuard<'_> {
        TreeLockGuard {
            _guard: self.btree_lock.read().await,
        }
    }

    /// Acquire exclusive tree lock (for root split/collapse)
    ///
    /// **MUST hold returned guard for entire operation!**
    ///
    /// Used for operations that modify the root node (split/collapse).
    pub async fn lock_tree_exclusive(&self) -> TreeLockGuardExclusive<'_> {
        TreeLockGuardExclusive {
            _guard: self.btree_lock.write().await,
        }
    }

    /// Read node from storage and lock it (Btree layer responsibility)
    ///
    /// This is the main entry point for getting locked nodes.
    ///
    /// # Process
    /// 1. Get UNLOCKED node from storage (COWBtree/MemBtree handles persistence)
    /// 2. Lock it (Btree layer handles locking)
    /// 3. Dispatch to operations via node_type (zero cost)
    ///
    /// # Arguments
    /// * `id` - Node ID to read
    /// * `lock_type` - Type of lock to acquire (Read/Write/ReadInteriorWriteLeaf)
    ///
    /// # Returns
    /// * Locked Node guard
    pub async fn read_and_lock_node(
        &self,
        id: BNodeId,
        lock_type: LockType,
    ) -> Result<Node, BtreeError> {
        // Get UNLOCKED node from storage (storage layer handles persistence only)
        let node_core = self.storage.read_node(id).await?;

        // Lock it (Btree layer handles all locking)
        Ok(node_core.lock(lock_type).await)
    }

    /// Get root node ID
    pub fn root_node_id(&self) -> BNodeId {
        self.root_node_id
    }

    /// Set root node ID (called during root split/collapse)
    pub fn set_root_node_id(&mut self, id: BNodeId) {
        self.root_node_id = id;
    }
}

//================================================================================
// Usage Examples (for documentation)
//================================================================================

/// Example: Simple read operation (GET)
///
/// ```ignore
/// // Btree layer acquires tree lock, gets unlocked node from storage, locks it
/// let _tree_lock = btree.lock_tree_shared().await;  // MUST keep in scope!
/// let node = btree.read_and_lock_node(node_id, LockType::Read).await?;
///
/// // Use the locked node
/// let value: MyValue = node.get_nth_value(index);
/// drop(node); // Auto-unlock via RAII
/// // tree_lock still held until function exits
/// ```
///
/// Example: Write operation with lock upgrade (PUT/REMOVE)
///
/// ```ignore
/// // Acquire shared tree lock (normal operation)
/// let _tree_lock = btree.lock_tree_shared().await;
///
/// // Read parent and child with ReadInteriorWriteLeaf
/// // Interior nodes get READ lock, leaf nodes get WRITE lock
/// let parent = btree.read_and_lock_node(parent_id, LockType::ReadInteriorWriteLeaf).await?;
/// let child = btree.read_and_lock_node(child_id, LockType::ReadInteriorWriteLeaf).await?;
///
/// if child.needs_split() {
///     // Upgrade both to WRITE locks
///     let (parent, child) = upgrade_node_locks(parent, child).await?;
///
///     // Now both have WRITE locks - can mutate
///     split_node(&parent, &child)?;
/// }
/// ```
///
/// Example: Root split operation
///
/// ```ignore
/// // Acquire EXCLUSIVE tree lock for root changes
/// let _tree_lock = btree.lock_tree_exclusive().await;
///
/// // Lock root with WRITE
/// let root = btree.read_and_lock_node(root_id, LockType::Write).await?;
///
/// // Perform root split
/// create_new_root(&root)?;
/// ```
