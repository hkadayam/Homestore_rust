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
 *********************************************************** */

use std::sync::{
    atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering},
    Arc,
};

use async_trait::async_trait;
use iomanager::{iomanager, IOBuffer};
use sisl_rust::{collector_vec::CollectorVec, reactor_local::ReactorLocal, Bitset};

use super::blk_allocator::{BlkAllocConfig, BlkAllocator};
use crate::common::{BlkAllocHints, BlkAllocStatus, BlkCount, BlkId, BlkIds, BlkNum, ChunkNum};

pub type AllocatorId = ChunkNum;

/// Guard for accessing the underlying bitmap buffer safely.
///
/// This guard ensures that:
/// 1. All pending operations are finalized before access
/// 2. No modifications can happen to disk_bm while the guard is held
/// 3. The caller has exclusive access to the underlying IOBuffer
///
/// During the guard's lifetime, methods like finalize_pending_items() cannot be called
/// since the guard holds a mutable reference to the allocator.
pub struct BitmapBufferGuard<'a> {
    _allocator: &'a mut BitmapBlkAllocator,
    buffer: Option<&'a IOBuffer>,
}

impl<'a> BitmapBufferGuard<'a> {
    /// Get the underlying IOBuffer reference, or None if bitmap is not persistent
    pub fn buffer(&self) -> Option<&IOBuffer> {
        // Extract buffer from allocator's disk_bm
        unsafe {
            // SAFETY: We hold a mutable reference to the allocator (_allocator field),
            // which ensures exclusive access. We extend the lifetime to 'a which is valid
            // because the guard's lifetime is tied to the allocator's borrow.
            let allocator_ptr = self._allocator as *const BitmapBlkAllocator;
            Some((*allocator_ptr).disk_bm.buffer())
        }
    }
}

pub type BlkTemp = u8; // Temperature tracked at segment-level only.
pub type PortionNum = BlkNum;

pub const INVALID_PORTION_NUM: PortionNum = u32::MAX;

/// Portion represents a contiguous range of blocks within a segment, owned by a specific reactor.
/// Each portion is accessed exclusively by its owning reactor for lock-free parallelism.
pub struct Portion {
    reactor_id: u32,
    start_blk: BlkNum,
    end_blk: BlkNum,
    search_hand: BlkNum, // Per-reactor search hand for allocation
}

impl Portion {
    pub fn new(reactor_id: u32, start_blk: BlkNum, end_blk: BlkNum) -> Self {
        Self { reactor_id, start_blk, end_blk, search_hand: start_blk }
    }
    pub fn reactor_id(&self) -> u32 { self.reactor_id }
    pub fn start_blk(&self) -> BlkNum { self.start_blk }
    pub fn end_blk(&self) -> BlkNum { self.end_blk }
    pub fn contains(&self, blk: BlkNum) -> bool { blk >= self.start_blk && blk < self.end_blk }
    pub fn len(&self) -> BlkNum { self.end_blk - self.start_blk }
    pub fn search_hand(&self) -> BlkNum { self.search_hand }
    pub fn set_search_hand(&mut self, hand: BlkNum) { self.search_hand = hand; }
}

/// Segment represents a temperature-based partition of the block space.
/// Each segment contains multiple portions (one per reactor) for parallel allocation.
/// Part of BitmapBlkAllocator's internal structure.
pub struct Segment {
    segment_id: u32,
    temperature: BlkTemp,
    start_blk: BlkNum,
    num_blks: BlkNum,
    portions: ReactorLocal<Portion>, // one per reactor
}

impl Segment {
    pub fn new(
        segment_id: u32, temperature: BlkTemp, start_blk: BlkNum, num_blks: BlkNum, portions: ReactorLocal<Portion>,
    ) -> Self {
        Self { segment_id, temperature, start_blk, num_blks, portions }
    }
    pub fn default_temperature() -> BlkTemp { 1 }
    pub fn temperature(&self) -> BlkTemp { self.temperature }
    pub fn segment_id(&self) -> u32 { self.segment_id }
    pub fn start_blk(&self) -> BlkNum { self.start_blk }
    pub fn num_blks(&self) -> BlkNum { self.num_blks }
    pub fn end_blk(&self) -> BlkNum { self.start_blk + self.num_blks }

    // Get the current reactor's portion (mutable for search_hand updates)
    pub fn portion(&self) -> &mut Portion { self.portions.get() }
}

/// Base class for bitmap-based block allocators
///
/// This provides:
/// - Bitmap for tracking allocations
/// - Portion-based locking for parallelism
/// - Deferred batch processing of reserves/frees via finalize()
///
/// ## Deferred Operations Workflow
///
/// Instead of immediately modifying the bitmap, reserve() and free() queue operations into
/// per-reactor CollectorVec structures. This enables:
/// 1. **Lock-free queueing**: Each reactor appends to its own CollectorVec without contention
/// 2. **Batch processing**: finalize() collects all pending operations across reactors
/// 3. **Correct reactor dispatch**: Operations are grouped by portion ownership and applied on the
///    owning reactor's thread to maintain safety
///
/// ### Usage Pattern:
/// ```rust,ignore
/// // Phase 1: Queue operations (from any reactor)
/// allocator.reserve(&blkid1);
/// allocator.reserve(&blkid2);
/// allocator.free(&blkid3);
///
/// // Phase 2: Batch-apply all pending operations
/// allocator.finalize().await;
/// ```
pub struct BitmapBlkAllocator {
    pub name: String,
    pub blk_size: u32,
    pub align_size: u32,
    pub num_blks: BlkNum,
    pub chunk_id: ChunkNum,
    pub is_persistent: bool,
    pub segments: Vec<Arc<Segment>>,
    pub disk_bm: Arc<Bitset>,
    pub is_disk_bm_dirty: AtomicBool,
    pub alloced_blk_count: AtomicI64,
    pub reactors_count: usize,
    pub segments_count: u32,
    pending_reserves: CollectorVec<BlkId>, // Per-reactor deferred reserve operations (to be batch-applied in finalize)
    pending_frees: CollectorVec<BlkId>,    // Per-reactor deferred free operations (to be batch-applied in finalize)
    rr_next_segment: AtomicU32,            // Next segment index for round-robin temperature=0 selection
    pub on_free_in_portion: Option<fn(&mut Self, &BlkId)>, /* Optional callback invoked when free is called (for
                                                            * derived classes to add custom behavior) */
}

impl BitmapBlkAllocator {
    pub fn new(cfg: &BlkAllocConfig, _is_fresh: bool, id: AllocatorId, num_reactors: u32) -> Self {
        let num_blks = cfg.capacity;

        // Create disk_bm only if persistent, otherwise create dummy
        let disk_bm = if cfg.persistent {
            Arc::new(Bitset::new(num_blks as u64, id as u64))
        } else {
            Arc::new(Bitset::new(0, id as u64)) // Dummy bitmap when not persistent
        };

        let seg_count = cfg.num_segments.max(1);
        let reactors_count = num_reactors.max(1) as usize;
        let mut segments: Vec<Arc<Segment>> = Vec::with_capacity(seg_count as usize);

        // Segment sizing: each segment (except last) should be multiple of 64 blocks
        const WORD_SIZE: BlkNum = 64; // bits per word
        let seg_len = (num_blks / seg_count as BlkNum / WORD_SIZE) * WORD_SIZE; // Round down to multiple of 64

        let mut seg_start: BlkNum = 0;
        for sid in 0..seg_count {
            let remaining = num_blks - seg_start;
            // Last segment gets all remaining blocks (may not be multiple of 64)
            let this_seg_len = if sid == seg_count - 1 { remaining } else { std::cmp::min(seg_len, remaining) };

            // Portion sizing: each portion (except last in segment) should be multiple of 64 blocks
            let portion_len = (this_seg_len / reactors_count as BlkNum / WORD_SIZE) * WORD_SIZE; // Round down to multiple of 64

            // Create ReactorLocal for portions - each reactor gets its own Portion
            let seg_start_copy = seg_start;
            let this_seg_len_copy = this_seg_len;
            let portions = ReactorLocal::new(move || {
                let rid = iomanager().current_reactor_id();
                let portion_start = seg_start_copy + (rid as BlkNum * portion_len);

                // Last reactor in segment gets all remaining blocks
                let portion_end = if rid == reactors_count - 1 {
                    seg_start_copy + this_seg_len_copy
                } else {
                    portion_start + portion_len
                };

                Portion::new(rid as u32, portion_start, portion_end)
            });

            let seg_obj = Segment::new(sid, Segment::default_temperature(), seg_start, this_seg_len, portions);
            seg_start += this_seg_len;
            segments.push(Arc::new(seg_obj));
        }

        Self {
            name: cfg.unique_name.clone(),
            blk_size: cfg.blk_size,
            align_size: cfg.align_size,
            num_blks,
            chunk_id: 1,
            is_persistent: cfg.persistent,
            segments,
            disk_bm,
            is_disk_bm_dirty: AtomicBool::new(false),
            alloced_blk_count: AtomicI64::new(0),
            rr_next_segment: AtomicU32::new(0),
            reactors_count,
            segments_count: seg_count,
            pending_reserves: CollectorVec::new(),
            pending_frees: CollectorVec::new(),
            on_free_in_portion: None,
        }
    }

    /// Load bitmap from persistent storage (called during recovery)
    /// Called when recovery/load is finalized
    async fn load_finalize(&mut self) {
        // Base implementation does nothing
    }

    pub fn total_portions(&self) -> usize { self.segments_count as usize * self.reactors_count }

    #[inline]
    fn debug_assert_portion_ownership(&self, bid: &BlkId) {
        debug_assert_eq!(
            self.blkid_to_portion(bid).reactor_id(),
            iomanager().current_reactor_id() as u32,
            "blk {:?} accessed by non owning reactor",
            bid
        );
    }

    #[inline]
    pub fn blkid_to_portion(&self, bid: &BlkId) -> &Portion {
        for seg in &self.segments {
            if bid.blk_num() < seg.end_blk() {
                // This block belongs to this segment, return current reactor's portion
                return seg.portion();
            }
        }
        // Fallback to last segment's portion
        self.segments.last().unwrap().portion()
    }

    pub fn incr_alloced_blk_count(&self, nblks: BlkCount) {
        self.alloced_blk_count.fetch_add(nblks as i64, Ordering::Relaxed);
    }

    pub fn decr_alloced_blk_count(&self, nblks: BlkCount) {
        self.alloced_blk_count.fetch_sub(nblks as i64, Ordering::Relaxed);
    }

    pub fn get_alloced_blk_count(&self) -> i64 { self.alloced_blk_count.load(Ordering::Acquire) }

    /// Register a callback to be invoked when free_in_portion is called.
    /// Derived classes (like VarsizeBlkAllocator) can use this to add custom behavior.
    pub fn register_free_callback(&mut self, callback: fn(&mut Self, &BlkId)) {
        self.on_free_in_portion = Some(callback);
    }

    /// Map a temperature value to a segment index.
    /// temp = 0 -> round-robin across all segments.
    /// temp in 1..=segments.len() -> direct index (temp-1).
    /// temp > segments.len() -> clamp to last segment.
    pub fn select_segment_idx(&self, temp: BlkTemp) -> usize {
        let seg_len = self.segments.len();
        if seg_len == 0 {
            return 0;
        }
        if temp == 0 {
            let cur = self.rr_next_segment.fetch_add(1, Ordering::Relaxed) % seg_len as u32;
            cur as usize
        } else {
            let idx = (temp as usize).saturating_sub(1);
            if idx >= seg_len {
                seg_len - 1
            } else {
                idx
            }
        }
    }

    pub fn select_segment(&self, temp: BlkTemp) -> Arc<Segment> {
        Arc::clone(&self.segments[self.select_segment_idx(temp)])
    }

    fn do_reserve(&mut self, bid: &BlkId) {
        if !self.is_persistent {
            return;
        }
        self.debug_assert_portion_ownership(bid);
        self.disk_bm.set_bits(bid.blk_num() as u64, bid.blk_count() as u64);
    }

    /// Finalize pending reserves and frees by batch-applying them to disk bitmap. This collects all
    /// per-reactor operations, groups them by reactor ownership, and dispatches batch operations to
    /// each reactor using spawn_on_all_sequential.
    pub async fn finalize_pending_items(&mut self) {
        // Collect all pending reserves and frees from all reactors
        let all_reserves = self.pending_reserves.collect().await;
        let all_frees = self.pending_frees.collect().await;

        // Group reserves and frees by reactor (portion ownership) directly into Vec
        // indexed by reactor_id
        let mut reserves_by_reactor: Vec<Vec<BlkId>> = vec![Vec::new(); self.reactors_count];
        let mut frees_by_reactor: Vec<Vec<BlkId>> = vec![Vec::new(); self.reactors_count];

        for blkid in all_reserves {
            let portion = self.blkid_to_portion(&blkid);
            let reactor_id = portion.reactor_id() as usize;
            reserves_by_reactor[reactor_id].push(blkid);
        }

        for blkid in all_frees {
            let portion = self.blkid_to_portion(&blkid);
            let reactor_id = portion.reactor_id() as usize;
            frees_by_reactor[reactor_id].push(blkid);
        }

        let total_reserves: usize = reserves_by_reactor.iter().map(|v| v.len()).sum();
        let total_frees: usize = frees_by_reactor.iter().map(|v| v.len()).sum();
        log::debug!(
            "Finalizing: {} reserves, {} frees across {} reactors",
            total_reserves,
            total_frees,
            self.reactors_count
        );

        // Check if there's any work to do
        let has_work = total_reserves > 0 || total_frees > 0;

        if has_work {
            let chunk_id = self.chunk_id;

            // Get raw pointer to self as usize - safe because each reactor only modifies
            // its own portion range We use usize instead of pointer type to
            // make it Send-able
            let self_ptr_addr = self as *mut BitmapBlkAllocator as usize;

            // Spawn tasks on each reactor to process its reserves and frees
            // Safety: Each reactor only modifies bits in its own portion range (enforced by
            // debug_assert_portion_ownership)
            for reactor_id in 0..self.reactors_count {
                let reserves = reserves_by_reactor[reactor_id].clone();
                let frees = frees_by_reactor[reactor_id].clone();

                if reserves.is_empty() && frees.is_empty() {
                    continue;
                }

                // Spawn on the specific reactor that owns these portions
                iomanager().spawn_on_reactor(reactor_id, async move {
                    // Safety: We're on the correct reactor and only modifying bits in portions
                    // owned by this reactor
                    unsafe {
                        let allocator = &mut *(self_ptr_addr as *mut BitmapBlkAllocator);

                        if !reserves.is_empty() {
                            for blkid in reserves {
                                allocator.do_reserve(&blkid);
                                log::trace!("Finalized reserve {:?} chunk {}", blkid, chunk_id);
                            }
                        }

                        if !frees.is_empty() {
                            for blkid in frees {
                                allocator.free_in_portion(&blkid);
                                log::trace!("Finalized free {:?} chunk {}", blkid, chunk_id);
                            }
                        }
                    }
                });
            }

            // Note: spawn_on_reactor is fire-and-forget
            // Mark as dirty since we spawned work
            self.is_disk_bm_dirty.store(true, Ordering::SeqCst);
        }

        // Clear pending operations after finalization
        self.pending_reserves.clear();
        self.pending_frees.clear();
    }

    /// Checkpoint flush - persist bitmap to storage
    pub fn cp_flush(&self) {
        if self.is_disk_bm_dirty.load(Ordering::SeqCst) {
            // In real implementation, would serialize and write to meta service
            let set_count = self.disk_bm.get_set_count(0, None);
            log::debug!("CP flush for {}: bitmap has {} set bits", self.name, set_count);

            self.is_disk_bm_dirty.store(false, Ordering::SeqCst);
        }
    }

    /// Acquire safe access to the underlying bitmap buffer.
    ///
    /// This method:
    /// 1. Calls finalize_pending_items() to flush all pending operations
    /// 2. Returns a guard that provides access to the underlying IOBuffer
    /// 3. Prevents modifications to disk_bm while the guard is held (via mutable borrow)
    ///
    /// # Safety
    /// - alloc() is safe during guard lifetime (only called during recovery)
    /// - free() and reserve() only queue operations, don't modify disk_bm
    /// - finalize_pending_items() cannot be called while guard is held (requires &mut self)
    ///
    /// # Returns
    /// A guard that dereferences to Option<&IOBuffer>. Returns None if allocator is not persistent
    /// or if bitmap hasn't been loaded yet.
    ///
    /// # Example
    /// ```ignore
    /// let guard = allocator.acquire_underlying_buffer().await;
    /// if let Some(buffer) = guard.buffer() {
    ///     // Use buffer for checkpoint/serialization
    ///     write_to_disk(buffer);
    /// }
    /// // Guard automatically releases when dropped
    /// ```
    pub async fn acquire_underlying_buffer(&mut self) -> BitmapBufferGuard<'_> {
        // Step 1: Finalize all pending operations before entering critical section
        self.finalize_pending_items().await;

        // Step 2: Return guard - the buffer reference will be extracted from allocator when needed
        // This avoids the double borrow issue by deferring the buffer extraction
        BitmapBufferGuard { _allocator: self, buffer: None }
    }
}

/// Implementation of BlkAllocator trait for BitmapBlkAllocator
///
/// This provides the base implementation for bitmap-based allocators.
/// Derived allocators (like FixedBlkAllocator) should override alloc() and
/// free() with their specific allocation strategies.
#[async_trait]
impl BlkAllocator for BitmapBlkAllocator {
    /// Allocate a single contiguous block
    /// This is an abstract method - derived classes must override
    fn alloc_contiguous(&mut self, bid: &mut BlkId) -> BlkAllocStatus {
        let mut bids = BlkIds::new();
        let status = self.alloc(1, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);
        if status == BlkAllocStatus::Success && !bids.is_empty() {
            *bid = bids[0];
        }
        status
    }

    /// Allocates contiguous blocks on base bitmap for a given temperature and count. It allocates a
    /// block only within its portion. Returns a `BlkId` (invalid/default on failure).
    fn alloc(&mut self, nblks: BlkCount, hints: &BlkAllocHints, out_blkids: &mut BlkIds) -> BlkAllocStatus {
        // If not persistent, return SpaceFull
        if !self.is_persistent {
            return BlkAllocStatus::SpaceFull;
        }

        let temperature = hints.desired_temp as BlkTemp;
        let segment = self.select_segment(temperature);
        let portion = segment.portion();
        let start_bit = portion.start_blk() as u64;
        let end_bit = portion.end_blk() as u64;

        // Use portion's search hand for allocation (avoids contention)
        let hand = portion.search_hand();
        let disk_bm = &mut *self.disk_bm;

        // Try allocation from hand
        let bit_range =
            disk_bm.get_next_contiguous_n_reset_bits_range(hand as u64, Some(end_bit), nblks as u32, nblks as u32);
        let ret_blk_id = if bit_range.start_bit != sisl_rust::NPOS && bit_range.nbits >= nblks as u32 {
            portion.set_search_hand((bit_range.start_bit + bit_range.nbits as u64) as BlkNum);
            BlkId::new(bit_range.start_bit as BlkNum, bit_range.nbits as BlkCount, self.chunk_id)
        } else if hand != start_bit as BlkNum {
            // If failed and hand != start, retry from start
            let bit_range =
                disk_bm.get_next_contiguous_n_reset_bits_range(start_bit, Some(end_bit), nblks as u32, nblks as u32);
            if bit_range.start_bit != sisl_rust::NPOS && bit_range.nbits >= nblks as u32 {
                portion.set_search_hand((bit_range.start_bit + bit_range.nbits as u64) as BlkNum);
                BlkId::new(bit_range.start_bit as BlkNum, bit_range.nbits as BlkCount, self.chunk_id)
            } else {
                return BlkAllocStatus::SpaceFull;
            }
        } else {
            return BlkAllocStatus::SpaceFull;
        };

        disk_bm.set_bits(ret_blk_id.blk_num() as u64, ret_blk_id.blk_count() as u64);
        out_blkids.push(ret_blk_id);
        BlkAllocStatus::Success
    }

    /// Reserve blocks on base bitmap (deferred - collected per reactor)
    /// Call finalize() to batch-apply all pending reserves
    fn reserve(&mut self, bid: &BlkId) -> BlkAllocStatus {
        // Add to per-reactor pending reserves for batch processing
        // TODO: Keep track of the number of pending reserves to prevent memory overusage and so call
        // finalize_pending_items if it exceeds a threshold
        self.pending_reserves.push(bid.clone());
        log::trace!("Queued reserve for {:?} on reactor {}", bid, iomanager().current_reactor_id());

        BlkAllocStatus::Success
    }

    /// Free blocks on base bitmap (deferred - collected per reactor)
    /// Call finalize() to batch-apply all pending frees
    fn free(&mut self, bid: &BlkId) {
        // Add to per-reactor pending frees for batch processing
        // TODO: Keep track of the number of pending frees to prevent memory overusage and if so call
        // finalize_pending_items if it exceeds a threshold
        self.pending_frees.push(bid.clone());
        log::trace!("Queued free for {:?} on reactor {}", bid, iomanager().current_reactor_id());
    }

    /// Internal method to free blocks within a portion (called during finalization)
    /// This is private - derived classes should use on_free_in_portion callback to add custom
    /// behavior
    fn free_in_portion(&mut self, bid: &BlkId) {
        if !self.is_persistent {
            return;
        }
        self.debug_assert_portion_ownership(bid);
        self.disk_bm.reset_bits(bid.blk_num() as u64, bid.blk_count() as u64);

        // Invoke callback if set (for derived classes)
        if let Some(callback) = self.on_free_in_portion {
            callback(self, bid);
        }
    }

    /// Get number of available blocks
    fn available_blks(&self) -> BlkNum { self.num_blks - self.get_used_blks() }

    /// Get number of fragmented blocks (not applicable for bitmap allocator)
    fn get_defrag_nblks(&self) -> BlkNum { 0 }

    /// Get number of used blocks
    fn get_used_blks(&self) -> BlkNum { self.alloced_blk_count.load(Ordering::Relaxed) as BlkNum }

    /// Check if block is allocated
    async fn is_blk_alloced(&self, b: &BlkId, is_thread_safe: bool) -> bool {
        if is_thread_safe {
            // Find the portion that owns this block and run on its reactor
            let portion = self.blkid_to_portion(b);
            let reactor_id = portion.reactor_id() as usize;
            let blk_num = b.blk_num();
            let blk_count = b.blk_count();

            // Use spawn_on_reactor_with_result to run on specific reactor and get result
            let disk_bm_clone = self.disk_bm.clone();
            iomanager()
                .spawn_on_reactor_with_result(reactor_id, async move {
                    disk_bm_clone.is_bits_set(blk_num as u64, blk_count as u64)
                })
                .await
        } else {
            // Direct access (caller ensures thread safety)
            self.disk_bm.is_bits_set(b.blk_num() as u64, b.blk_count() as u64)
        }
    }

    /// Convert to string representation
    fn to_string(&self) -> String {
        format!(
            "BitmapBlkAllocator: name={}, blks={}, used={}, portions={}",
            self.name,
            self.num_blks,
            self.get_used_blks(),
            self.total_portions()
        )
    }

    /// Get alignment size
    fn get_align_size(&self) -> u32 { self.align_size }

    /// Get total blocks
    fn get_total_blks(&self) -> BlkNum { self.num_blks }

    /// Get allocator name
    fn get_name(&self) -> &str { &self.name }

    /// Get block size
    fn get_blk_size(&self) -> u32 { self.blk_size }

    /// Get status as string
    fn get_status(&self, _log_level: i32) -> String {
        format!(
            "{{\"name\":\"{}\",\"total_blks\":{},\"used_blks\":{},\"available_blks\":{}}}",
            self.name,
            self.num_blks,
            self.get_used_blks(),
            self.available_blks()
        )
    }

    /// Load bitmap from persistent storage (called during recovery)
    fn load_start(&mut self, buffer: IOBuffer) -> Result<(), String> {
        let bitset = Bitset::try_from(buffer).map_err(|e| format!("Failed to load bitmap: {}", e))?;

        // TODO: Count set bits in the loaded bitmap
        // let set_count = bitset.count_set_bits();
        // self.alloced_blk_count.store(set_count as i64, Ordering::Relaxed);
        self.disk_bm = Arc::new(bitset);

        Ok(())
    }
}
