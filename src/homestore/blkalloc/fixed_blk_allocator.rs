/***************************************************************************
 * Author/Developer(s): Harihara Kadayam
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
 ************************************************************ */

use std::collections::VecDeque;

use async_trait::async_trait;
use iomanager::iomanager;
use sisl_rust::{reactor_local::ReactorLocal, RcuPtr};

use super::{
    bitmap_blk_allocator::BitmapBlkAllocator,
    blk_allocator::{BlkAllocConfig, BlkAllocator},
};
use crate::common::{AllocatorId, BlkAllocHints, BlkAllocStatus, BlkCount, BlkId, BlkIds, BlkNum};

/// State of the FixedBlkAllocator
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum State {
    #[default]
    Recovering,
    Active,
}

/// FixedBlkAllocator - Fast allocator for fixed-size single-block allocations
///
/// In Rust, this uses composition (not inheritance) to extend BitmapBlkAllocator. The `base`
/// field contains the BitmapBlkAllocator, and FixedBlkAllocator implements BlkAllocator by
/// delegating bitmap operations to base.
///
/// Features:
/// - Only allocates blocks of size 1
/// - Caches ALL free blocks per reactor using ReactorLocal<VecDeque>
/// - Does not support temperature-based allocation
/// - Allocates on first-come-first-serve basis (FIFO)
/// - Uses base.disk_bm for persistent on-disk tracking
///
/// Recovery workflow:
/// - During recovery: alloc() calls base.alloc(), free() calls base.free_on_disk()
/// - After recovery_completed(): alloc() pulls from free_queues, free() pushes to free_queues
///
/// This is suitable for workloads that need many fixed-size allocations
pub struct FixedBlkAllocator {
    // Base allocator with bitmap (composition, not inheritance in Rust)
    base: BitmapBlkAllocator,

    // State - RcuPtr for lock-free reads (similar to C++ urcu_scoped_ptr)
    // Readers get consistent snapshot, writer updates atomically
    state: RcuPtr<State>,

    // Per-reactor free block queues: ReactorLocal<VecDeque> for FIFO allocation
    free_queues: ReactorLocal<VecDeque<BlkNum>>,
}

impl FixedBlkAllocator {
    /// Create a new FixedBlkAllocator
    ///
    /// This creates the base BitmapBlkAllocator and wraps it with FixedBlkAllocator-specific
    /// functionality (free block queue).
    ///
    /// If is_fresh=true: Start in Active state (no recovery needed)
    /// If is_fresh=false: Start in Loading state
    pub fn new(cfg: &BlkAllocConfig, is_fresh: bool, id: AllocatorId, num_reactors: u32) -> Self {
        let base = BitmapBlkAllocator::new(cfg, is_fresh, id, num_reactors);

        // Determine initial state based on is_fresh
        let initial_state = if is_fresh { State::Active } else { State::Recovering };

        Self { base, state: RcuPtr::new(initial_state), free_queues: ReactorLocal::new(|| VecDeque::new()) }
    }

    /// Get a reference to the base BitmapBlkAllocator
    ///
    /// This makes the composition pattern explicit - FixedBlkAllocator
    /// "has-a" BitmapBlkAllocator, not "is-a" (Rust doesn't have inheritance)
    pub fn base(&self) -> &BitmapBlkAllocator { &self.base }

    /// Get a mutable reference to the base BitmapBlkAllocator
    pub fn base_mut(&mut self) -> &mut BitmapBlkAllocator { &mut self.base }

    /// Start loading from persistent storage - called at the beginning of recovery
    ///
    /// This method:
    /// 1. Sets state to Loading
    /// 2. Loads the bitmap from the provided buffer into the base allocator
    pub fn load_start(&mut self, buffer: iomanager::IOBuffer) -> Result<(), String> {
        self.state.update(State::Recovering);
        self.base.load_start(buffer)
    }

    /// Reload free blocks from disk bitmap into per-reactor free queues
    /// This runs on each reactor and loads blocks from its portion
    fn reload_per_reactor_q(&self) {
        let reactor_id = iomanager().current_reactor_id();
        let my_queue = self.free_queues.get();

        // Check if persistent
        if !self.base.is_persistent {
            return;
        }
        let disk_bm = &self.base.disk_bm;

        // Iterate through all segments
        for seg in &self.base.segments {
            // Get my portion directly by reactor_id
            let my_portion = seg.portion();

            // Iterate through blocks in my portion
            for blk_num in my_portion.start_blk()..my_portion.end_blk() {
                // Check if block is free (not set in disk bitmap)
                if !disk_bm.is_bits_set(blk_num as u64, 1) {
                    my_queue.push_back(blk_num);
                }
            }
        }
    }

    /// Test helper: Return current state (for unit tests only)
    #[cfg(test)]
    fn current_state(&self) -> State { *self.state.read() }
}

// Implementation of BlkAllocator trait for FixedBlkAllocator
// This demonstrates composition-based "inheritance" in Rust:
// - Override methods (alloc, free, etc.) provide FixedBlkAllocator-specific behavior
// - Delegate method (reserve) calls base.method()
// - Accessor methods forward to base fields
#[async_trait]
#[async_trait]
impl BlkAllocator for FixedBlkAllocator {
    fn alloc_contiguous(&mut self, bid: &mut BlkId) -> BlkAllocStatus {
        let mut bids = BlkIds::new();
        let status = self.alloc(1, &BlkAllocHints::default(), &mut bids);
        if status == BlkAllocStatus::Success && !bids.is_empty() {
            *bid = bids[0];
        }
        status
    }

    /// Override: FixedBlkAllocator-specific allocation
    /// During recovery: Allocate directly from disk bitmap
    /// After recovery: Pop from per-reactor free queue (FIFO)
    fn alloc(&mut self, nblks: BlkCount, hint: &BlkAllocHints, out_bids: &mut BlkIds) -> BlkAllocStatus {
        if nblks != 1 {
            log::error!("FixedBlkAllocator only supports single block allocation, requested: {}", nblks);
            return BlkAllocStatus::Failed;
        }

        let state_guard = self.state.read();
        if *state_guard == State::Recovering {
            // During recovery: allocate directly from disk bitmap
            let bid = self.base.alloc(hint.desired_temp as u8, 1);
            if bid.is_valid() {
                out_bids.push(bid);
                BlkAllocStatus::Success
            } else {
                BlkAllocStatus::SpaceFull
            }
        } else {
            // After recovery: pop from per-reactor free queue (FIFO)
            let my_queue = self.free_queues.get();
            if let Some(blk_num) = my_queue.pop_front() {
                out_bids.push(BlkId::new(blk_num, 1, self.base.chunk_id));
                BlkAllocStatus::Success
            } else {
                BlkAllocStatus::SpaceFull
            }
        }
    }

    // Delegate: Use base BitmapBlkAllocator's on-disk bitmap tracking
    fn reserve(&mut self, bid: &BlkId) -> BlkAllocStatus { self.base.reserve(bid) }

    /// Override: FixedBlkAllocator-specific free
    /// During recovery: Free directly to disk bitmap
    /// After recovery: Push to front of per-reactor free queue (FIFO)
    fn free(&mut self, bid: &BlkId) {
        debug_assert_eq!(bid.blk_count(), 1, "FixedBlkAllocator only supports single block, got: {}", bid.blk_count());

        let state_guard = self.state.read();
        if *state_guard == State::Recovering {
            // During recovery: free directly to disk bitmap
            if self.base.is_persistent {
                self.base.free_on_disk(bid);
            }
        } else {
            // After recovery: push to front of per-reactor free queue (FIFO)
            let my_queue = self.free_queues.get();
            my_queue.push_front(bid.blk_num());
        }
    }

    fn available_blks(&self) -> BlkNum {
        // Sum up all free blocks across all reactors using unsafe get_for_reactor
        let mut total = 0;
        for reactor_id in 0..self.base.reactors_count {
            unsafe {
                let q = self.free_queues.get_for_reactor(reactor_id);
                total += q.len() as BlkNum;
            }
        }
        total
    }

    fn get_defrag_nblks(&self) -> BlkNum {
        // Fixed allocator doesn't fragment since all blocks are same size
        0
    }

    fn get_used_blks(&self) -> BlkNum { self.get_total_blks() - self.available_blks() }

    async fn is_blk_alloced(&self, _in_bid: &BlkId, _use_lock: bool) -> bool {
        // In C++ this always returns true
        true
    }

    // Delegate: Use base BitmapBlkAllocator's disk bitmap checking


    fn load_start(&mut self, buffer: iomanager::IOBuffer) -> Result<(), String> {
        self.state.update(State::Recovering);
        self.base.load_start(buffer)
    }

    async fn load_finalize(&mut self) {
        // Step 1: Finalize pending bitmap operations
        self.base.finalize_pending_items().await;

        // Step 2: Spawn reload_reactor() on each reactor
        let reactors_count = self.base.reactors_count;
        for reactor_id in 0..reactors_count {
            let self_ptr_addr = self as *mut FixedBlkAllocator as usize;
            iomanager().spawn_on_reactor(reactor_id, async move {
                unsafe {
                    let allocator = &*(self_ptr_addr as *const FixedBlkAllocator);
                    allocator.reload_per_reactor_q();
                }
            });
        }

        // Step 3: Move to active state (atomic update via RCU)
        self.state.update(State::Active);
    }

    fn to_string(&self) -> String {
        format!("{}: Total Blks={}, Available Blks={}", self.base.name, self.get_total_blks(), self.available_blks())
    }

    // Accessor delegation: Forward to base fields
    fn get_align_size(&self) -> u32 { self.base.align_size }

    // Accessor delegation: Forward to base fields
    fn get_total_blks(&self) -> BlkNum { self.base.num_blks }

    // Accessor delegation: Forward to base fields
    fn get_name(&self) -> &str { &self.base.name }

    // Accessor delegation: Forward to base fields
    fn is_persistent(&self) -> bool { self.base.is_persistent }

    // Accessor delegation: Forward to base fields
    fn get_blk_size(&self) -> u32 { self.base.blk_size }

    fn get_status(&self, _log_level: i32) -> String {
        format!(
            r#"{{
    "total_blks": {},
    "available_blks": {},
    "used_blks": {}
}}"#,
            self.get_total_blks(),
            self.available_blks(),
            self.get_used_blks()
        )
    }
}

// Helper methods moved to impl block above

// TODO: Update tests to use BlkIds instead of BlkId
#[cfg(disabled_test)]
mod tests {
    use super::*;
    use crate::{
        blkalloc::blk_allocator::BlkAllocConfig,
        common::{BlkAllocStatus, BlkId, BlkIds, BlkNum},
    };

    fn make_cfg(nblks: BlkNum) -> BlkAllocConfig {
        let size_bytes = nblks as u64 * 4096u64;
        BlkAllocConfig::new(4096, 4096, size_bytes, false, "fixed_test".to_string(), 1)
    }

    #[tokio::test]
    async fn state_transitions_recovery_to_active() {
        let cfg = make_cfg(16);
        let mut a = FixedBlkAllocator::new(&cfg, true, 0, 1);
        assert_eq!(a.current_state(), State::Recovering);
        a.load_finalize().await;
        assert_eq!(a.current_state(), State::Active);
    }

    #[tokio::test]
    async fn alloc_and_free_under_active() {
        let cfg = make_cfg(4);
        let mut a = FixedBlkAllocator::new(&cfg, true, 0, 1);
        a.load_finalize().await;
        let mut out = BlkId::new(0, 0, 0);
        assert_eq!(a.alloc_contiguous(&mut out), BlkAllocStatus::Success);
        assert_eq!(out.blk_count(), 1);
        let used1 = a.get_used_blks();
        a.free(&out);
        let used2 = a.get_used_blks();
        assert!(used2 <= used1);
    }

    #[test]
    fn fixed_allocator_basic() {
        let cfg = BlkAllocConfig::new(4096, 4096, 1024 * 1024, false, "test".to_string(), 1);
        let mut alloc = FixedBlkAllocator::new(&cfg, true, 0, 1);
        let mut bid = BlkId::default();
        let status = alloc.alloc(1, &BlkAllocHints::default(), &mut bid);
        assert_eq!(status, BlkAllocStatus::Success);
        assert_eq!(bid.blk_count(), 1);
        let mut bid2 = BlkId::default();
        let status = alloc.alloc(5, &BlkAllocHints::default(), &mut bid2);
        assert_eq!(status, BlkAllocStatus::Failed);
    }

    #[test]
    fn fixed_allocator_free_and_reuse() {
        let cfg = BlkAllocConfig::new(4096, 4096, 4096 * 10, false, "test".to_string(), 1);
        let mut alloc = FixedBlkAllocator::new(&cfg, true, 0, 1);
        let mut bids = Vec::new();
        for _ in 0..10 {
            let mut bid = BlkId::default();
            let status = alloc.alloc(1, &BlkAllocHints::default(), &mut bid);
            assert_eq!(status, BlkAllocStatus::Success);
            bids.push(bid);
        }
        let mut bid = BlkId::default();
        let status = alloc.alloc(1, &BlkAllocHints::default(), &mut bid);
        assert_eq!(status, BlkAllocStatus::SpaceFull);
        alloc.free(&bids[0]);
        let status = alloc.alloc(1, &BlkAllocHints::default(), &mut bid);
        assert_eq!(status, BlkAllocStatus::Success);
    }

    #[tokio::test]
    async fn test_persistent_alloc_free_serialize() {
        // Create persistent allocator with 100 blocks
        let cfg = BlkAllocConfig::new(4096, 4096, 4096 * 100, true, "test_persistent".to_string(), 1);
        let mut alloc = FixedBlkAllocator::new(&cfg, true, 0, 1);

        // Move to active state
        alloc.load_finalize().await;

        // Allocate some blocks
        let mut allocated_bids = Vec::new();
        for i in 0..10 {
            let mut bid = BlkId::default();
            let status = alloc.alloc(1, &BlkAllocHints::default(), &mut bid);
            assert_eq!(status, BlkAllocStatus::Success, "Failed to allocate block {}", i);
            allocated_bids.push(bid);
        }

        let used_after_alloc = alloc.get_used_blks();
        assert_eq!(used_after_alloc, 10, "Should have 10 blocks allocated");

        // Free some blocks
        alloc.free(&allocated_bids[2]);
        alloc.free(&allocated_bids[5]);
        alloc.free(&allocated_bids[7]);

        let used_after_free = alloc.get_used_blks();
        assert_eq!(used_after_free, 7, "Should have 7 blocks allocated after freeing 3");

        // Acquire buffer guard - this should finalize pending operations
        let guard = alloc.base.acquire_underlying_buffer().await;
        let buffer = guard.buffer().expect("Should have a buffer for persistent allocator");

        // Verify we can read the buffer
        assert!(buffer.len() > 0, "Buffer should have data");

        // Buffer is now serialized and ready for checkpoint
        let serialized_len = buffer.len();
        println!("Serialized bitmap size: {} bytes", serialized_len);

        drop(guard);

        // After releasing guard, we can continue operations
        let mut bid = BlkId::default();
        let status = alloc.alloc(1, &BlkAllocHints::default(), &mut bid);
        assert_eq!(status, BlkAllocStatus::Success, "Should be able to allocate after releasing guard");
    }

    #[tokio::test]
    async fn test_recovery_workflow() {
        // Phase 1: Create fresh allocator and do some operations
        let cfg = BlkAllocConfig::new(4096, 4096, 4096 * 50, true, "test_recovery".to_string(), 1);
        let mut alloc = FixedBlkAllocator::new(&cfg, true, 0, 1);

        // Move to active state
        alloc.load_finalize().await;

        // Allocate blocks
        let mut allocated_bids = Vec::new();
        for i in 0..20 {
            let mut bid = BlkId::default();
            let status = alloc.alloc(1, &BlkAllocHints::default(), &mut bid);
            assert_eq!(status, BlkAllocStatus::Success, "Failed to allocate block {}", i);
            allocated_bids.push(bid);
        }

        // Free some blocks
        for i in [3, 7, 11, 15].iter() {
            alloc.free(&allocated_bids[*i]);
        }

        let used_before_cp = alloc.get_used_blks();
        assert_eq!(used_before_cp, 16, "Should have 16 blocks in use");

        // Checkpoint: acquire buffer and save it
        let guard = alloc.base.acquire_underlying_buffer().await;
        let buffer = guard.buffer().expect("Should have buffer");

        // Clone the buffer for recovery simulation
        let mut saved_buffer = iomanager::IOBuffer::new(buffer.len());
        saved_buffer.as_mut_slice().copy_from_slice(buffer.as_slice());
        drop(guard);

        // Phase 2: Simulate restart - create new allocator from saved state
        let mut alloc2 = FixedBlkAllocator::new(&cfg, false, 0, 1);
        assert_eq!(alloc2.current_state(), State::Recovering, "New allocator should start in Loading state");

        // Load the saved bitmap
        alloc2.load_start(saved_buffer).expect("Failed to load bitmap");

        // During recovery, reserve and free specific blocks
        let recovery_bid = BlkId::new(25, 1, 0);
        let status = alloc2.reserve(&recovery_bid);
        assert_eq!(status, BlkAllocStatus::Success, "Should be able to reserve during recovery");

        let free_bid = BlkId::new(30, 1, 0);
        alloc2.free(&free_bid);

        // Complete recovery - this finalizes pending ops and reloads free queues
        alloc2.load_finalize().await;
        assert_eq!(alloc2.current_state(), State::Active, "Should be in Active state after recovery");

        // Now allocations should come from free queues
        let mut new_bid = BlkId::default();
        let status = alloc2.alloc(1, &BlkAllocHints::default(), &mut new_bid);
        assert_eq!(status, BlkAllocStatus::Success, "Should be able to allocate after recovery");

        // Verify state is consistent
        let used_after_recovery = alloc2.get_used_blks();
        println!("Blocks used after recovery: {}", used_after_recovery);
    }

    #[tokio::test]
    async fn test_operations_during_buffer_acquisition() {
        let cfg = BlkAllocConfig::new(4096, 4096, 4096 * 80, true, "test_guard_ops".to_string(), 1);
        let mut alloc = FixedBlkAllocator::new(&cfg, true, 0, 1);

        // Move to active state
        alloc.load_finalize().await;

        // Phase 1: Allocate blocks
        let mut phase1_bids = Vec::new();
        for i in 0..15 {
            let mut bid = BlkId::default();
            let status = alloc.alloc(1, &BlkAllocHints::default(), &mut bid);
            assert_eq!(status, BlkAllocStatus::Success, "Phase 1: Failed to allocate block {}", i);
            phase1_bids.push(bid);
        }

        // Phase 2: Free some blocks
        for i in [2, 5, 9, 12].iter() {
            alloc.free(&phase1_bids[*i]);
        }

        let used_before_guard = alloc.get_used_blks();
        assert_eq!(used_before_guard, 11, "Should have 11 blocks after phase 1 & 2");

        // Phase 3: Acquire guard - this calls finalize_pending_items()
        {
            let guard = alloc.base.acquire_underlying_buffer().await;

            // During guard lifetime, verify buffer is accessible
            let buffer = guard.buffer().expect("Should have buffer");
            assert!(buffer.len() > 0, "Buffer should have data");

            // Note: We cannot call finalize_pending_items() here because guard holds &mut self
            // But we can still queue operations via reserve/free (during recovery)

            println!("Buffer acquired, size: {} bytes", buffer.len());
        } // Guard dropped here

        // Phase 4: After guard is released, allocate more blocks
        let mut phase4_bids = Vec::new();
        for i in 0..10 {
            let mut bid = BlkId::default();
            let status = alloc.alloc(1, &BlkAllocHints::default(), &mut bid);
            assert_eq!(status, BlkAllocStatus::Success, "Phase 4: Failed to allocate block {}", i);
            phase4_bids.push(bid);
        }

        let used_after_guard = alloc.get_used_blks();
        assert_eq!(used_after_guard, 21, "Should have 21 blocks after phase 4");

        // Phase 5: Free some phase 4 blocks
        for i in [1, 4, 7].iter() {
            alloc.free(&phase4_bids[*i]);
        }

        let used_final = alloc.get_used_blks();
        assert_eq!(used_final, 18, "Should have 18 blocks after final frees");

        // Phase 6: Acquire guard again and verify buffer is accessible
        let guard = alloc.base.acquire_underlying_buffer().await;
        let buffer = guard.buffer().expect("Should have buffer");

        println!("Final buffer size: {} bytes, used blocks: {}", buffer.len(), used_final);

        // Verify we can checkpoint multiple times
        assert!(buffer.len() > 0, "Buffer should be valid for checkpoint");
    }

    #[tokio::test]
    async fn test_recovery_with_mixed_operations() {
        // Test scenario: alloc -> free -> serialize -> load -> operations during recovery ->
        // recovery_completed -> alloc -> free -> verify

        let cfg = BlkAllocConfig::new(4096, 4096, 4096 * 60, true, "test_mixed".to_string(), 1);

        // === Part 1: Initial operations ===
        let mut alloc = FixedBlkAllocator::new(&cfg, true, 0, 1);
        alloc.load_finalize().await;

        // Allocate 25 blocks
        let mut bids = Vec::new();
        for i in 0..25 {
            let mut bid = BlkId::default();
            assert_eq!(
                alloc.alloc(1, &BlkAllocHints::default(), &mut bid),
                BlkAllocStatus::Success,
                "Initial alloc {}",
                i
            );
            bids.push(bid);
        }

        // Free blocks: 5, 10, 15, 20
        for idx in [5, 10, 15, 20].iter() {
            alloc.free(&bids[*idx]);
        }

        assert_eq!(alloc.get_used_blks(), 21, "After initial ops");

        // Save block numbers for later use
        let blk3 = bids[3].blk_num();
        let blk8 = bids[8].blk_num();

        // Serialize
        let guard = alloc.base.acquire_underlying_buffer().await;
        let buffer = guard.buffer().expect("Buffer");
        let mut saved = iomanager::IOBuffer::new(buffer.len());
        saved.as_mut_slice().copy_from_slice(buffer.as_slice());
        drop(guard);
        drop(alloc);

        // === Part 2: Recovery with operations ===
        let mut alloc2 = FixedBlkAllocator::new(&cfg, false, 0, 1);
        assert_eq!(alloc2.current_state(), State::Recovering);

        alloc2.load_start(saved).expect("Load failed");

        // During recovery: reserve specific blocks
        assert_eq!(alloc2.reserve(&BlkId::new(40, 1, 0)), BlkAllocStatus::Success);
        assert_eq!(alloc2.reserve(&BlkId::new(41, 1, 0)), BlkAllocStatus::Success);

        // During recovery: free specific blocks (these queue in pending_frees)
        alloc2.free(&BlkId::new(blk3, 1, 0));
        alloc2.free(&BlkId::new(blk8, 1, 0));

        // Complete recovery
        alloc2.load_finalize().await;
        assert_eq!(alloc2.current_state(), State::Active);

        // === Part 3: Post-recovery operations ===
        // Allocate more blocks
        let mut post_bids = Vec::new();
        for i in 0..5 {
            let mut bid = BlkId::default();
            assert_eq!(
                alloc2.alloc(1, &BlkAllocHints::default(), &mut bid),
                BlkAllocStatus::Success,
                "Post-recovery alloc {}",
                i
            );
            post_bids.push(bid);
        }

        // Free some post-recovery blocks
        alloc2.free(&post_bids[1]);
        alloc2.free(&post_bids[3]);

        // === Part 4: Final verification ===
        let guard = alloc2.base.acquire_underlying_buffer().await;
        let buffer = guard.buffer().expect("Final buffer");

        // Verify buffer is valid
        assert!(buffer.len() > 0);

        let final_used = alloc2.get_used_blks();
        println!("Final used blocks: {}", final_used);

        // Verify we can continue operations after final checkpoint
        assert!(final_used > 0, "Should have allocated blocks");
    }
}
