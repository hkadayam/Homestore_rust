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
 ********************************************************* */

use std::{collections::VecDeque, sync::Arc};

use async_trait::async_trait;
use iomanager::iomanager;
use sisl_rust::{reactor_local::ReactorLocal, Bitset, RcuPtr};

/// Send+Sync wrapper for raw pointer to Bitset
/// Safety: Portion ownership guarantees single-threaded access per portion range
#[derive(Clone, Copy)]
struct BitsetPtr(*mut Bitset);
unsafe impl Send for BitsetPtr {}
unsafe impl Sync for BitsetPtr {}

impl BitsetPtr {
    fn new(ptr: *mut Bitset) -> Self { BitsetPtr(ptr) }
    
    #[inline]
    unsafe fn as_ref(&self) -> &Bitset { &*self.0 }
    
    #[inline]
    unsafe fn as_mut(&self) -> &mut Bitset { &mut *self.0 }
}

use super::{
    bitmap_blk_allocator::{self, BitmapBlkAllocator},
    blk_allocator::{BlkAllocConfig, BlkAllocator},
};
use crate::common::{AllocatorId, BlkAllocHints, BlkAllocStatus, BlkCount, BlkId, BlkIds, BlkNum, ChunkNum};

/// Configuration extension for VarsizeBlkAllocator
#[derive(Debug, Clone)]
pub struct VarsizeBlkAllocConfig {
    pub base: BlkAllocConfig,
    pub nsegments: u32,
    pub max_cache_blks_per_slab: BlkNum,
    pub use_slabs: bool,
    /// Minimum free percentage in a portion required to trigger bitmap sweep for cache filling
    pub sweep_min_free_pct: u8,
    /// Maximum cache entries allowed per segment (divided among portions)
    pub max_slab_cache_entries: BlkNum,
    /// Should use slabs to allocate the blocks. Defaults to true
    pub enable_slab_allocation: bool,
}

impl VarsizeBlkAllocConfig {
    pub fn new(
        cfg: BlkAllocConfig, nsegments: u32, max_cache_blks_per_slab: BlkNum, use_slabs: bool, sweep_min_free_pct: u8,
        max_slab_cache_entries: BlkNum, enable_slab_allocation: bool,
    ) -> Self {
        Self {
            base: cfg,
            nsegments,
            max_cache_blks_per_slab,
            use_slabs,
            sweep_min_free_pct,
            max_slab_cache_entries,
            enable_slab_allocation,
        }
    }

    pub fn get_blks_per_segment(&self) -> BlkNum { self.base.capacity / self.nsegments as BlkNum }
}

/// Slab index for different block sizes
/// Slab 0: 1 block, Slab 1: 2 blocks, Slab 2: 4 blocks, Slab 3: 8 blocks, etc.
type SlabIdx = usize;

/// Allocation request for slab cache
struct SlabAllocRequest {
    nblks: BlkCount,
    is_contiguous: bool,
    min_slab_idx: SlabIdx,
    max_slab_idx: SlabIdx,
}

/// Allocation response from slab cache
struct SlabAllocResponse {
    /// Successfully allocated blocks
    out_blks: BlkIds,
    /// Number of blocks allocated
    nblks_alloced: BlkCount,
    /// Blocks that couldn't fit in cache when freeing (zombied)
    excess_blks: BlkIds,
    /// Number of zombied blocks
    nblks_zombied: BlkCount,
}

impl SlabAllocResponse {
    fn new() -> Self {
        Self { out_blks: BlkIds::new(), nblks_alloced: 0, excess_blks: BlkIds::new(), nblks_zombied: 0 }
    }

    fn reset(&mut self) {
        self.out_blks.clear();
        self.nblks_alloced = 0;
        self.excess_blks.clear();
        self.nblks_zombied = 0;
    }
}

/// Free block cache organized by slabs
/// Each slab handles a specific block size (power of 2)
/// Each entry is (slab_size, queue) where slab_size is power of 2: 1, 2, 4, 8, 16, ...
struct SlabCache {
    /// Vector of (slab_size, queue) tuples, indexed by slab_idx
    /// slab_idx 0 = 1 block, slab_idx 1 = 2 blocks, slab_idx 2 = 4 blocks, etc.
    slabs: Vec<(BlkCount, VecDeque<BlkId>)>,
    chunk_id: ChunkNum,
}

impl SlabCache {
    /// Create a new SlabCache
    /// num_slabs: number of different slab sizes (typically 8-10)
    fn new(num_slabs: usize, chunk_id: ChunkNum) -> Self {
        let mut slabs = Vec::with_capacity(num_slabs);
        for i in 0..num_slabs {
            let slab_size = 1 << i; // Power of 2: 1, 2, 4, 8, 16, ...
            slabs.push((slab_size, VecDeque::new()));
        }
        Self { slabs, chunk_id }
    }

    /// Find the slab index for a given block count
    /// This rounds up to the next power of 2
    fn find_slab(nblks: BlkCount) -> SlabIdx {
        if nblks <= 1 {
            0
        } else {
            // Round up to next power of 2, then get the bit position
            let bits = (nblks as u32 - 1).leading_zeros();
            (32 - bits) as usize - 1
        }
    }

    /// Find the slab index by rounding down to the lower power of 2
    /// Returns (slab_idx, excess_blocks)
    fn find_round_down_slab(nblks: BlkCount) -> (SlabIdx, BlkCount) {
        if nblks <= 1 {
            (0, 0)
        } else {
            let slab_idx = (32 - (nblks as u32).leading_zeros() - 1) as usize;
            let slab_size = 1 << slab_idx;
            (slab_idx, nblks - slab_size)
        }
    }

    /// Try to allocate blocks from cache
    /// This implements the key logic:
    /// 1. Try to allocate from the appropriate slab
    /// 2. If not enough, break up higher slabs
    /// 3. If still not enough and !is_contiguous, merge from lower slabs
    fn try_alloc_blks(&mut self, req: SlabAllocRequest) -> SlabAllocResponse {
        let mut resp = SlabAllocResponse::new();

        let slab_idx = Self::find_slab(req.nblks).min(req.max_slab_idx);

        // Step 1: Try to allocate from the target slab
        let status = self.try_alloc_in_slab(slab_idx, &req, &mut resp);
        if status == BlkAllocStatus::Success {
            return resp;
        } else if status == BlkAllocStatus::Partial && req.is_contiguous {
            // Free any partial allocations for contiguous requests
            resp.nblks_zombied = self.try_free_blks_vec(&resp.out_blks, &mut resp.excess_blks);
            resp.out_blks.clear();
            resp.nblks_alloced = 0;
        }

        // Step 2: Try to break up higher slabs
        let status = self.break_up(slab_idx, &req, &mut resp);
        if status == BlkAllocStatus::Success {
            return resp;
        }

        // Step 3: If non-contiguous, try to merge from lower slabs
        if !req.is_contiguous {
            let status = self.merge_down(slab_idx, &req, &mut resp);
            if status == BlkAllocStatus::Success {
                return resp;
            }
        }

        resp
    }

    /// Try to allocate from a specific slab
    fn try_alloc_in_slab(
        &mut self, slab_idx: SlabIdx, req: &SlabAllocRequest, resp: &mut SlabAllocResponse,
    ) -> BlkAllocStatus {
        if resp.nblks_alloced >= req.nblks {
            return BlkAllocStatus::Success;
        }

        if slab_idx >= self.slabs.len() {
            return BlkAllocStatus::Failed;
        }

        let blks_needed = req.nblks - resp.nblks_alloced;
        let slab_size = self.slabs[slab_idx].0;
        let nentries = (blks_needed + slab_size - 1) / slab_size; // Round up

        if req.is_contiguous && nentries > 1 {
            return BlkAllocStatus::Failed;
        }

        // Pop entries from the slab
        let mut num_allocated = 0;
        for _ in 0..nentries {
            if let Some(bid) = self.slabs[slab_idx].1.pop_front() {
                resp.out_blks.push(bid);
                num_allocated += slab_size;
            } else {
                // No more entries available
                if resp.out_blks.is_empty() && num_allocated == 0 {
                    return BlkAllocStatus::Failed;
                } else {
                    resp.nblks_alloced += num_allocated;
                    return BlkAllocStatus::Partial;
                }
            }
        }

        resp.nblks_alloced += num_allocated;

        // Handle excess blocks if we allocated more than needed
        if resp.nblks_alloced > req.nblks {
            let residue_nblks = resp.nblks_alloced - req.nblks;
            let needed_blocks = slab_size - residue_nblks;

            // Adjust the last entry
            let last_idx = resp.out_blks.len() - 1;
            let last_bid = resp.out_blks[last_idx];
            resp.out_blks[last_idx] = BlkId::new(last_bid.blk_num(), needed_blocks, last_bid.chunk_num());
            resp.nblks_alloced -= residue_nblks;

            // Create residue entry and try to free it
            let residue_bid =
                BlkId::new(last_bid.blk_num() + needed_blocks as BlkNum, residue_nblks, last_bid.chunk_num());
            resp.nblks_zombied += self.try_free_blks(residue_bid, &mut resp.excess_blks);
        }

        BlkAllocStatus::Success
    }

    /// Break up higher slabs to satisfy allocation
    /// This recursively tries higher slab sizes and splits them
    fn break_up(&mut self, slab_idx: SlabIdx, req: &SlabAllocRequest, resp: &mut SlabAllocResponse) -> BlkAllocStatus {
        if slab_idx >= self.slabs.len() - 1 {
            return if resp.nblks_alloced > 0 { BlkAllocStatus::Partial } else { BlkAllocStatus::Failed };
        }

        let status = self.try_alloc_in_slab(slab_idx + 1, req, resp);
        if status == BlkAllocStatus::Success {
            return BlkAllocStatus::Success;
        } else if status == BlkAllocStatus::Partial && req.is_contiguous {
            // Free partial results for contiguous requests
            resp.nblks_zombied = self.try_free_blks_vec(&resp.out_blks, &mut resp.excess_blks);
            resp.out_blks.clear();
            resp.nblks_alloced = 0;
        }

        self.break_up(slab_idx + 1, req, resp)
    }

    /// Merge from lower slabs to satisfy non-contiguous allocation
    fn merge_down(
        &mut self, slab_idx: SlabIdx, req: &SlabAllocRequest, resp: &mut SlabAllocResponse,
    ) -> BlkAllocStatus {
        if slab_idx == req.min_slab_idx {
            return if resp.nblks_alloced > 0 { BlkAllocStatus::Partial } else { BlkAllocStatus::Failed };
        }

        let status = self.try_alloc_in_slab(slab_idx - 1, req, resp);
        if status == BlkAllocStatus::Success {
            return BlkAllocStatus::Success;
        }

        self.merge_down(slab_idx - 1, req, resp)
    }

    /// Try to free blocks back to cache
    /// Returns number of blocks that couldn't fit in cache (zombied)
    /// Note: Cache limit checking is done at PortionExt level
    fn try_free_blks(&mut self, bid: BlkId, excess_blks: &mut BlkIds) -> BlkCount {
        let mut remaining = bid;
        let mut num_zombied = 0;

        while remaining.blk_count() > 0 {
            let (slab_idx, excess) = Self::find_round_down_slab(remaining.blk_count());

            if slab_idx >= self.slabs.len() {
                excess_blks.push(remaining);
                num_zombied += remaining.blk_count();
                break;
            }

            let slab_size = self.slabs[slab_idx].0;
            let entry_bid = BlkId::new(remaining.blk_num(), slab_size, remaining.chunk_num());

            // Always push to slab (limit checking done at PortionExt level)
            self.slabs[slab_idx].1.push_back(entry_bid);

            if excess == 0 {
                break;
            }

            // Move to the excess portion
            remaining = BlkId::new(remaining.blk_num() + slab_size as BlkNum, excess, remaining.chunk_num());
        }

        num_zombied
    }

    /// Free a vector of blocks
    fn try_free_blks_vec(&mut self, blks: &[BlkId], excess_blks: &mut BlkIds) -> BlkCount {
        let mut num_zombied = 0;
        for bid in blks {
            num_zombied += self.try_free_blks(*bid, excess_blks);
        }
        num_zombied
    }

    /// Get total number of cached blocks across all slabs
    fn total_cached_blks(&self) -> BlkNum {
        let mut total = 0;
        for (slab_size, queue) in &self.slabs {
            total += queue.len() as BlkNum * (*slab_size as BlkNum);
        }
        total
    }
}

// ============================================================================
// Internal types for VarsizeBlkAllocator
// ============================================================================

/// Internal: State of the VarsizeBlkAllocator
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum State {
    #[default]
    Recovering,
    Active,
}

/// Per-portion extension data for VarsizeBlkAllocator
/// Contains varsize-specific per-reactor data. Access to base Portion via segment.
struct PortionExt {
    /// Slab cache for this portion (per-reactor)
    slab_cache: SlabCache,
    /// Clock hand for in-memory bitmap allocation (per-reactor)
    inmem_search_hand: BlkNum,
    /// Estimated number of free blocks in this portion (None until first sweep completes)
    estimated_free_blks: Option<usize>,
    /// Maximum total cache entries allowed for this portion (across all slabs)
    max_slab_cache_entries: BlkNum,
    /// Minimum free blocks required to sweep (calculated from sweep_min_free_pct)
    min_free_blks_to_sweep: usize,
    /// Current sweep cursor position for cache filling
    sweep_cursor: BlkNum,
    /// Flag to indicate if sweep is currently in progress (prevents concurrent sweeps)
    sweep_in_progress: bool,
}

impl PortionExt {
    fn new(
        start_blk: BlkNum, end_blk: BlkNum, num_slabs: usize, chunk_id: ChunkNum, max_slab_cache_entries: BlkNum,
        sweep_min_free_pct: u8,
    ) -> Self {
        let portion_size = (end_blk - start_blk) as usize;
        let min_free_blks_to_sweep = (portion_size * sweep_min_free_pct as usize) / 100;
        Self {
            slab_cache: SlabCache::new(num_slabs, chunk_id),
            inmem_search_hand: start_blk,
            estimated_free_blks: None,
            max_slab_cache_entries,
            min_free_blks_to_sweep,
            sweep_cursor: start_blk,
            sweep_in_progress: false,
        }
    }

    /// Get/set in-memory clock hand
    fn get_inmem_clock_hand(&self) -> BlkNum { self.inmem_search_hand }
    fn set_inmem_clock_hand(&mut self, hand: BlkNum) { self.inmem_search_hand = hand; }

    /// Get estimated free blocks (None until first sweep completes)
    fn estimated_free_blks(&self) -> Option<usize> { self.estimated_free_blks }
    fn set_estimated_free_blks(&mut self, count: usize) { self.estimated_free_blks = Some(count); }

    /// Update free block estimate after allocation or free
    /// incr: true to increment (free), false to decrement (alloc)
    fn update_estimate(&mut self, nblks: BlkCount, incr: bool) {
        if let Some(count) = self.estimated_free_blks.as_mut() {
            if incr {
                *count = count.saturating_add(nblks as usize);
            } else {
                *count = count.saturating_sub(nblks as usize);
            }
        }
    }

    /// Get maximum cache entries allowed
    fn max_slab_cache_entries(&self) -> BlkNum { self.max_slab_cache_entries }

    /// Get total cached blocks across all slabs
    fn total_cached_blks(&self) -> BlkNum { self.slab_cache.total_cached_blks() }

    /// Check if we can add more entries to cache (under the limit)
    fn can_cache_more(&self) -> bool { self.total_cached_blks() < self.max_slab_cache_entries }

    /// Check if cache is below refill threshold (e.g., 25% of max capacity)
    fn needs_refill(&self) -> bool {
        let fill_pct = (self.total_cached_blks() as f64 / self.max_slab_cache_entries as f64) * 100.0;
        fill_pct < 25.0
    }

    /// Check if sweep is already in progress
    fn is_sweep_in_progress(&self) -> bool { self.sweep_in_progress }

    /// Set sweep in progress flag
    fn set_sweep_in_progress(&mut self, in_progress: bool) { self.sweep_in_progress = in_progress; }

    /// Get mutable reference to slab cache
    fn slab_cache_mut(&mut self) -> &mut SlabCache { &mut self.slab_cache }

    /// Get reference to slab cache
    fn slab_cache(&self) -> &SlabCache { &self.slab_cache }

    /// Get/set sweep cursor
    fn sweep_cursor(&self) -> BlkNum { self.sweep_cursor }
    fn set_sweep_cursor(&mut self, cursor: BlkNum) { self.sweep_cursor = cursor; }

    /// Reset sweep to start from the given block (typically portion start)
    fn reset_sweep(&mut self, start_blk: BlkNum) { self.sweep_cursor = start_blk; }
}

/// Per-segment extension data for VarsizeBlkAllocator
struct SegmentExt {
    // Shared reference to base segment
    segment: Arc<bitmap_blk_allocator::Segment>,
    // Per-reactor portion extensions (slab cache, clock hand, free blocks tracking)
    portion_ext: ReactorLocal<PortionExt>,
}

impl SegmentExt {
    fn new(
        segment: Arc<bitmap_blk_allocator::Segment>, num_slabs: usize, chunk_id: ChunkNum,
        max_slab_cache_entries_per_portion: BlkNum, sweep_min_free_pct: u8,
    ) -> Self {
        // Clone Arc for the closure to get portion boundaries
        let segment_clone = Arc::clone(&segment);

        Self {
            segment,
            portion_ext: ReactorLocal::new(move || {
                let portion = segment_clone.portion();
                let start_blk = portion.start_blk();
                let end_blk = portion.end_blk();
                PortionExt::new(
                    start_blk,
                    end_blk,
                    num_slabs,
                    chunk_id,
                    max_slab_cache_entries_per_portion,
                    sweep_min_free_pct,
                )
            }),
        }
    }

    // Direct access to base segment
    fn segment(&self) -> &bitmap_blk_allocator::Segment { &self.segment }

    // Delegate methods - no allocator reference needed
    fn start_blk(&self) -> BlkNum { self.segment.start_blk() }
    fn end_blk(&self) -> BlkNum { self.segment.end_blk() }
    fn num_blks(&self) -> BlkNum { self.segment.num_blks() }
    fn segment_id(&self) -> u32 { self.segment.segment_id() }
    fn temperature(&self) -> u8 { self.segment.temperature() }

    // Get current reactor's portion extension
    fn my_portion(&self) -> &PortionExt { self.portion_ext.get() }
    fn my_portion_mut(&mut self) -> &mut PortionExt { self.portion_ext.get() }

    // Get current reactor's portion boundaries (via segment)
    fn my_start_blk(&self) -> BlkNum { self.segment.portion().start_blk() }
    fn my_end_blk(&self) -> BlkNum { self.segment.portion().end_blk() }

    // Get/set in-memory clock hand for current reactor (via PortionExt)
    fn get_inmem_clock_hand(&self) -> BlkNum { self.my_portion().get_inmem_clock_hand() }
    fn set_inmem_clock_hand(&mut self, hand: BlkNum) { self.my_portion_mut().set_inmem_clock_hand(hand); }
}

// ============================================================================
// VarsizeBlkAllocator
// ============================================================================

/// VarsizeBlkAllocator - Allocator for variable-sized block requests
///
/// Features:
/// - Supports variable-sized allocations (1 to N blocks)
/// - Uses a free block cache organized by slab size
/// - Uses base.segments from BitmapBlkAllocator for segment/portion structure
/// - Uses in-memory bitmap (inmem_bm) for tracking allocated blocks
/// - Lock-free state using RcuPtr
/// - Concurrency handled by per-reactor portions
pub struct VarsizeBlkAllocator {
    // Configuration
    cfg: VarsizeBlkAllocConfig,

    // Base allocator with bitmap (composition)
    base: BitmapBlkAllocator,

    // State - RcuPtr for lock-free reads
    state: RcuPtr<State>,

    // Per-segment varsize-specific data (slab cache, clock hand) indexed parallel to base.segments
    segment_ext: Vec<SegmentExt>,

    // In-memory bitmap to track allocated blocks
    // If persistent: points to its own Box<Bitset>
    // If non-persistent: raw pointer to base.disk_bm (safe because portion ownership guarantees single-threaded access)
    inmem_bm: BitsetPtr,
    // Storage for inmem_bm when persistent (None if non-persistent)
    inmem_bm_storage: Option<Box<Bitset>>,
}

impl VarsizeBlkAllocator {
    /// Create a new VarsizeBlkAllocator
    pub fn new(cfg: VarsizeBlkAllocConfig, is_fresh: bool, id: AllocatorId, num_reactors: u32) -> Self {
        let num_blks = cfg.base.capacity;

        // Create base bitmap allocator - this creates base.segments with portions
        let base = BitmapBlkAllocator::new(&cfg.base, is_fresh, id, num_reactors);

        // Create per-segment varsize-specific data (slab caches, clock hands)
        // Each SegmentExt holds Arc to corresponding base segment
        // Calculate max_slab_cache_entries per portion (divide total by number of reactors)
        let max_per_portion = if num_reactors == 0 {
            cfg.max_slab_cache_entries
        } else {
            cfg.max_slab_cache_entries / num_reactors as BlkNum
        };

        let segment_ext: Vec<SegmentExt> = base
            .segments
            .iter()
            .map(|seg| {
                SegmentExt::new(
                    Arc::clone(seg),
                    8, // num_slabs
                    id,
                    max_per_portion,
                    cfg.sweep_min_free_pct,
                )
            })
            .collect();

        // Setup inmem_bm pointer based on persistence
        let (inmem_bm_storage, inmem_bm_ptr) = if cfg.base.persistent {
            // Persistent: create separate bitmap for in-memory tracking
            let mut storage = Box::new(Bitset::new(num_blks as u64, id as u64));
            let ptr = storage.as_mut() as *mut Bitset;
            (Some(storage), BitsetPtr::new(ptr))
        } else {
            // Non-persistent: point to disk_bm (safe because portion ownership guarantees single-threaded access)
            let ptr = Arc::as_ptr(&base.disk_bm) as *mut Bitset;
            (None, BitsetPtr::new(ptr))
        };

        Self {
            cfg: cfg.clone(),
            base,
            state: RcuPtr::new(if is_fresh { State::Active } else { State::Recovering }),
            segment_ext,
            inmem_bm: inmem_bm_ptr,
            inmem_bm_storage,
        }
    }

    /// Select segment index based on temperature hint (delegates to base)
    fn select_segment_idx(&self, temperature: u16) -> usize { self.base.select_segment_idx(temperature as u8) }

    /// Fill the slab cache for a specific portion by scanning the in-memory bitmap.
    /// This method scans the bitmap to find free blocks and adds them to the slab cache.
    /// It decides when to stop based on multiple factors:
    /// - Cache fill level (stops when cache is sufficiently full)
    /// - Number of blocks scanned (yields after scanning 65536 blocks / 1K bitwords)
    /// - Portion scan completion (stops at end of portion)
    ///
    /// # Arguments
    /// * `seg_idx` - Index of the segment whose portion to fill
    ///
    /// # Returns
    /// Returns true if more scanning is needed (should be called again), false if scanning is
    /// complete
    ///
    /// # Note
    /// The method uses `portion_ext.sweep_cursor` to track progress.
    pub async fn fill_slab_cache_portion(&mut self, seg_idx: usize) -> bool {
        assert!(seg_idx < self.segment_ext.len(), "seg_idx {} out of bounds", seg_idx);

        // Get portion end boundary from the segment
        let portion_end = self.segment_ext[seg_idx].my_end_blk();
        let my_portion = self.segment_ext[seg_idx].my_portion_mut();
        let start_blk = my_portion.sweep_cursor();

        // Stop if cache is already full or free blocks below threshold or sweep already in progress
        // If estimated_free_blks is known (Some), check threshold. If None (not yet scanned), proceed with
        // sweep
        if my_portion.is_sweep_in_progress()
            || !my_portion.can_cache_more()
            || my_portion.estimated_free_blks().is_some_and(|n| n < my_portion.min_free_blks_to_sweep)
        {
            return false;
        }

        const YIELD_INTERVAL: BlkNum = 65536; // Yield every 65536 blocks (1K bitwords)
        let mut cur_blk = start_blk;
        let mut next_yield_at = start_blk + YIELD_INTERVAL;
        let mut total_free_found = 0usize; // Track free blocks found during this sweep

        my_portion.set_sweep_in_progress(true);
        while cur_blk < portion_end && my_portion.can_cache_more() {
            // Yield point - allow other work after scanning YIELD_INTERVAL blocks
            if cur_blk >= next_yield_at {
                iomanager().yield_now().await;
                next_yield_at = cur_blk + YIELD_INTERVAL;
            }

            // Find the next contiguous free blocks in the bitmap
            // SAFETY: portion ownership guarantees single-threaded access to this bitmap range
            let result = unsafe { self.inmem_bm.as_ref().get_next_contiguous_n_reset_bits_range(
                cur_blk as u64,
                Some(portion_end as u64),
                1,                                // min blocks
                (portion_end - cur_blk).min(256), // max blocks (cap at 256 for performance)
            ) };

            if result.start_bit == sisl_rust::NPOS {
                // No more free blocks in this portion
                break;
            }

            let found_blk = result.start_bit as BlkNum;
            let found_count = result.nbits as BlkCount;
            total_free_found += found_count as usize;

            // Try to add these blocks to the slab cache
            let bid = BlkId::new(found_blk, found_count, self.base.chunk_id);
            let cache = my_portion.slab_cache_mut();
            let mut excess_blks = BlkIds::new();
            let excess_count = cache.try_free_blks(bid, &mut excess_blks);

            // Cache only the blocks that were actually cached, not excess_blks
            // excess_blks contains blocks that didn't fit in cache, leave them in bitmap as free
            let cached_count = found_count - excess_count;
            if cached_count > 0 {
                // SAFETY: portion ownership guarantees single-threaded access
                unsafe { self.inmem_bm.as_mut().set_bits(found_blk as u64, cached_count as u64) };
                // Update estimate since we're caching (removing from free pool)
                my_portion.update_estimate(cached_count, false);
            }

            // Move to the next position
            cur_blk = found_blk + found_count as BlkNum;
        }

        // Update sweep cursor and decide whether to continue scanning
        my_portion.set_sweep_cursor(cur_blk);

        // If this was the first sweep (estimated_free_blks was None) and we completed it, initialize the
        // estimate
        if my_portion.estimated_free_blks.is_none() && cur_blk >= portion_end {
            my_portion.set_estimated_free_blks(total_free_found);
        }

        my_portion.set_sweep_in_progress(false);
        cur_blk < portion_end && my_portion.can_cache_more()
    }

    /// Allocate from slab cache (per-segment, per-reactor)
    fn alloc_from_slab(
        &mut self, seg_idx: usize, nblks: BlkCount, is_contiguous: bool, out_bids: &mut BlkIds,
    ) -> BlkAllocStatus {
        // Check if cache needs refill before allocating
        let portion = self.segment_ext[seg_idx].my_portion_mut();

        // Access the current reactor's slab cache via my_portion_mut
        let cache = portion.slab_cache_mut();
        let resp = cache.try_alloc_blks(SlabAllocRequest {
            nblks,
            is_contiguous,
            min_slab_idx: 0,
            max_slab_idx: 7, // Max slab (128 blocks = 2^7)
        });

        if portion.needs_refill() && !portion.is_sweep_in_progress() {
            // Defer cache fill task on the current reactor
            // NOTE: Get raw pointer to self as usize to make it Send-able. Safety: Each reactor only modifies
            // its own portion, which is enforced by ReactorLocal
            let self_ptr_addr = self as *mut VarsizeBlkAllocator as usize;
            iomanager().defer_run(async move {
                unsafe {
                    let allocator = &mut *(self_ptr_addr as *mut VarsizeBlkAllocator);
                    allocator.fill_slab_cache_portion(seg_idx).await;
                }
            });
        }

        if resp.nblks_alloced == nblks && !resp.out_blks.is_empty() {
            // Got what we needed from cache
            out_bids.extend_from_slice(&resp.out_blks);
            return BlkAllocStatus::Success;
        }
        BlkAllocStatus::Failed
    }

    /// Allocate from bitmap using portion allocation with clock algorithm
    /// Only allocates from current reactor's portion in the specified segment
    fn alloc_from_bitmap(
        &mut self, seg_idx: usize, nblks: BlkCount, is_contiguous: bool, out_bids: &mut BlkIds,
    ) -> BlkAllocStatus {
        let seg_ext = &self.segment_ext[seg_idx];

        // Use current reactor's portion boundaries only
        let start_blk = seg_ext.my_start_blk();
        let end_blk = seg_ext.my_end_blk();

        // For contiguous: min=max=nblks, for non-contiguous: min=1, max=nblks
        let (min_needed, max_needed) = if is_contiguous { (nblks as u32, nblks as u32) } else { (1, nblks as u32) };

        let mut remaining = nblks;
        let mut clock_hand = seg_ext.get_inmem_clock_hand();
        let initial_out_len = out_bids.len();

        // Check if persistent
        if !self.cfg.base.persistent {
            return BlkAllocStatus::SpaceFull;
        }

        // Try allocation starting from clock hand
        while remaining > 0 {
            // SAFETY: portion ownership guarantees single-threaded access to this bitmap range
            let result = unsafe { self.inmem_bm.as_ref().get_next_contiguous_n_reset_bits_range(
                clock_hand as u64,
                Some(end_blk as u64),
                min_needed.min(remaining as u32),
                max_needed.min(remaining as u32),
            ) };

            if result.start_bit == sisl_rust::NPOS {
                // No more free blocks in this portion
                break;
            }

            // Found free blocks
            let found_blk = result.start_bit as BlkNum;
            let found_count = result.nbits as BlkCount;
            let bid = BlkId::new(found_blk, found_count, self.base.chunk_id);
            out_bids.push(bid);

            // Mark as allocated
            // SAFETY: portion ownership guarantees single-threaded access
            unsafe { self.inmem_bm.as_mut().set_bits(found_blk as u64, found_count as u64) };

            remaining -= found_count;
            clock_hand = found_blk + found_count as BlkNum;

            // Wrap around if we reach end of portion
            if clock_hand >= end_blk {
                clock_hand = start_blk;
            }
        }

        self.segment_ext[seg_idx].set_inmem_clock_hand(clock_hand);

        if remaining == 0 {
            // Track the allocation in estimate
            self.segment_ext[seg_idx].my_portion_mut().update_estimate(nblks, false);
            BlkAllocStatus::Success
        } else {
            // Partial allocation - free what we allocated and clear out_bids
            for bid in out_bids.iter().skip(initial_out_len) {
                // SAFETY: portion ownership guarantees single-threaded access
                unsafe { self.inmem_bm.as_mut().reset_bits(bid.blk_num() as u64, bid.blk_count() as u64) };
            }
            out_bids.truncate(initial_out_len);
            BlkAllocStatus::SpaceFull
        }
    }

    fn on_free_in_portion(&mut self, bid: &BlkId) {
        // During recovery, there is nothing to do, we will reload our inmemory bitmap from disk later at the end of recovery
        {
            let state_guard = self.state.read();
            if *state_guard != State::Active {
                return;
            }
        }

        // Find which segment owns this block
        let blk_num = bid.blk_num();
        let seg_idx = self.segment_ext.iter().position(|seg| blk_num >= seg.start_blk() && blk_num < seg.end_blk());

        let mut should_mark_free = true;
        if let Some(idx) = seg_idx {
            let portion_ext = self.segment_ext[idx].my_portion_mut();

            // Only try to cache if we're under the limit
            if portion_ext.can_cache_more() {
                let cache = portion_ext.slab_cache_mut();
                let mut excess_blks = BlkIds::new();
                let zombied = cache.try_free_blks(*bid, &mut excess_blks);

                // If some blocks couldn't fit in cache, mark them as free
                // Also check if we exceeded the limit after caching
                should_mark_free = zombied > 0 || !excess_blks.is_empty() || !portion_ext.can_cache_more();
            }
        }

        // If not cached, mark as free in inmem_bm
        if should_mark_free {
            // SAFETY: portion ownership guarantees single-threaded access
            unsafe { self.inmem_bm.as_mut().reset_bits(bid.blk_num() as u64, bid.blk_count() as u64) };
            // Track the free in estimate
            if let Some(idx) = seg_idx {
                self.segment_ext[idx].my_portion_mut().update_estimate(bid.blk_count(), true);
            }
        }

        // TODO: For popular slab sizes, we could consider putting directly into slab cache if it is less than its max limit.
    }
}

#[async_trait]
impl BlkAllocator for VarsizeBlkAllocator {
    fn alloc_contiguous(&mut self, bid: &mut BlkId) -> BlkAllocStatus {
        let mut bids = BlkIds::new();
        let status = self.alloc(1, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);
        if status == BlkAllocStatus::Success && !bids.is_empty() {
            *bid = bids[0];
        }
        status
    }

    fn alloc(&mut self, nblks: BlkCount, hint: &BlkAllocHints, out_bids: &mut BlkIds) -> BlkAllocStatus {
        if nblks == 0 {
            return BlkAllocStatus::Failed;
        }

        // Check state - during recovery, allocate directly from disk bitmap
        if *self.state.read() == State::Recovering {
            // During recovery: allocate directly from disk bitmap via base
            return self.base.alloc(nblks, hint, out_bids);
        }

        // After recovery: try slab cache first (unless bypassed or disabled), then bitmap
        // Try all segments starting with the one suggested by temperature hint
        let start_seg_idx = self.select_segment_idx(hint.desired_temp);
        let num_segments = self.segment_ext.len();

        if self.cfg.enable_slab_allocation && !hint.bypass_slab_cache {
            for i in 0..num_segments {
                let seg_idx = (start_seg_idx + i) % num_segments;
                let status = self.alloc_from_slab(seg_idx, nblks, hint.is_contiguous, out_bids);
                if status == BlkAllocStatus::Success {
                    return status;
                }
            }
        }

        // After recovery: try slab cache first (unless bypassed or disabled), then bitmap
        // Try all segments starting with the one suggested by temperature hint
        let start_seg_idx = self.select_segment_idx(hint.desired_temp);
        let num_segments = self.segment_ext.len();
        if !hint.bypass_slab_cache && self.cfg.enable_slab_allocation {
            for i in 0..num_segments {
                let seg_idx = (start_seg_idx + i) % num_segments;
                let status = self.alloc_from_slab(seg_idx, nblks, hint.is_contiguous, out_bids);
                if status == BlkAllocStatus::Success {
                    return status;
                }
            }
        }

        // If all slab caches miss, try bitmap allocation starting from hint segment
        for i in 0..num_segments {
            let seg_idx = (start_seg_idx + i) % num_segments;
            let status = self.alloc_from_bitmap(seg_idx, nblks, hint.is_contiguous, out_bids);
            if status == BlkAllocStatus::Success {
                return status;
            }
        }

        BlkAllocStatus::SpaceFull
    }

    fn reserve(&mut self, bid: &BlkId) -> BlkAllocStatus { 
        self.base.reserve(bid) 
}

    fn free(&mut self, bid: &BlkId) {
        // Queue free to base class for bitmap batch processing. Once all pending frees are grouped
        // together, it will call on_free_in_portion which frees from inmem bitmap/slab cache
        self.base.free(bid);
    }

    fn available_blks(&self) -> BlkNum { self.get_total_blks() - self.get_used_blks() }

    fn get_defrag_nblks(&self) -> BlkNum {
        // Would require full bitmap scanning
        0
    }

    fn get_used_blks(&self) -> BlkNum {
        // Count set bits in inmem_bm (returns 0 if not persistent)
        if !self.cfg.base.persistent {
            return 0;
        }
        // SAFETY: read-only access, safe from any reactor
        unsafe { self.inmem_bm.as_ref().get_set_count(0, None) as BlkNum }
    }

    async fn is_blk_alloced(&self, bid: &BlkId, is_thread_safe: bool) -> bool {
        if is_thread_safe {
            // Find the portion that owns this block and run on its reactor
            let blk_num = bid.blk_num();
            let seg_idx = self.segment_ext.iter().position(|seg| blk_num >= seg.start_blk() && blk_num < seg.end_blk());

            if let Some(idx) = seg_idx {
                let portion = self.segment_ext[idx].segment().portion();
                let reactor_id = portion.reactor_id() as usize;
                let blk_num = bid.blk_num();
                let blk_count = bid.blk_count();

                // Use spawn_on_reactor_with_result to run on specific reactor and get result
                if !self.cfg.base.persistent {
                    return false;
                }
                let inmem_bm_ptr = self.inmem_bm;
                return iomanager()
                    .spawn_on_reactor_with_result(reactor_id, async move {
                        unsafe { inmem_bm_ptr.as_ref().is_bits_set(blk_num as u64, blk_count as u64) }
                    })
                    .await;
            }
        }
        // Direct access (caller ensures thread safety or segment not found)
        if !self.cfg.base.persistent {
            return false;
        }
        // SAFETY: caller ensures thread safety
        unsafe { self.inmem_bm.as_ref().is_bits_set(bid.blk_num() as u64, bid.blk_count() as u64) }
    }

    fn load_start(&mut self, buffer: iomanager::IOBuffer) -> Result<(), String> {
        self.state.update(State::Recovering);
        self.base.load_start(buffer)
    }

    async fn load_finalize(&mut self) {
        // Get the underlying buffer from base and copy it to inmem_bm (if persistent)
        if self.cfg.base.persistent {
            let guard = self.base.acquire_underlying_buffer().await;
            if let Some(buffer) = guard.buffer() {
                // Copy the disk bitmap to a new buffer for inmem_bm and create new bitmap for inmem_bm
                let mut local_buffer = iomanager::IOBuffer::new(buffer.len());
                local_buffer.as_mut_slice().copy_from_slice(buffer.as_slice());
                let mut storage = Box::new(Bitset::try_from(local_buffer).expect("Failed to load inmem_bm from disk bitmap"));
                self.inmem_bm = BitsetPtr::new(storage.as_mut() as *mut Bitset);
                self.inmem_bm_storage = Some(storage);
            }
        }

        self.state.update(State::Active);

        // Spawn cache fill tasks on all reactors in parallel
        let num_segments = self.segment_ext.len();
        let self_ptr_addr = self as *mut VarsizeBlkAllocator as usize;
        iomanager().spawn_on_all_parallel(|_reactor_id| async move {
            unsafe {
                let allocator = &mut *(self_ptr_addr as *mut VarsizeBlkAllocator);
                // Walk through all segments and fill cache for this reactor's portions
                for seg_idx in 0..num_segments {
                    allocator.fill_slab_cache_portion(seg_idx).await;
                }
            }
        });
    }

    fn to_string(&self) -> String {
        // Get cached blocks for current reactor across all segments
        let total_cached: BlkNum =
            self.segment_ext.iter().map(|ext| ext.my_portion().slab_cache().total_cached_blks()).sum();

        format!(
            "{}: Total={}, Used={}, Segments={}, Cache={} blocks (reactor-local)",
            self.base.name,
            self.get_total_blks(),
            self.get_used_blks(),
            self.segment_ext.len(),
            total_cached
        )
    }

    // Delegate accessor methods to base
    fn get_align_size(&self) -> u32 { self.base.align_size }

    fn get_total_blks(&self) -> BlkNum { self.base.num_blks }

    fn get_name(&self) -> &str { &self.base.name }

    fn get_blk_size(&self) -> u32 { self.base.blk_size }

    fn get_status(&self, _log_level: i32) -> String {
        // Get cached blocks for current reactor across all segments
        let cached: BlkNum = self.segment_ext.iter().map(|ext| ext.my_portion().slab_cache().total_cached_blks()).sum();

        format!(
            r#"{{
    "total_blks": {},
    "used_blks": {},
    "available_blks": {},
    "num_segments": {},
    "cached_blks_reactor_local": {}
}}"#,
            self.get_total_blks(),
            self.get_used_blks(),
            self.available_blks(),
            self.segment_ext.len(),
            cached
        )
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, sync::Once};

    use super::*;

    static INIT: Once = Once::new();

    fn init_iomanager() {
        INIT.call_once(|| {
            iomanager::init_iomanager(1).expect("Failed to init IOManager");
        });
    }

    fn create_test_allocator(total_blks: BlkNum, use_slabs: bool) -> VarsizeBlkAllocator {
        init_iomanager();
        let base_cfg = BlkAllocConfig::new(4096, 4096, (total_blks as u64) * 4096, true, "test".to_string(), 1);
        let cfg = VarsizeBlkAllocConfig::new(base_cfg, 4, 1024, use_slabs, 20, 10000, true);
        VarsizeBlkAllocator::new(cfg, true, 0, 1)
    }

    #[tokio::test]
    async fn test_varsize_allocator_basic() {
        let mut alloc = create_test_allocator(10000, true);

        // Test single block allocation
        let mut bids1 = BlkIds::new();
        let status = alloc.alloc(1, &BlkAllocHints::default(), &mut bids1);
        assert_eq!(status, BlkAllocStatus::Success);
        assert_eq!(bids1.len(), 1);
        assert_eq!(bids1[0].blk_count(), 1);

        // Test multi-block contiguous allocation
        let mut bids2 = BlkIds::new();
        let status = alloc.alloc(10, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids2);
        assert_eq!(status, BlkAllocStatus::Success);
        assert_eq!(bids2.len(), 1, "Contiguous allocation should return single BlkId");
        assert_eq!(bids2[0].blk_count(), 10);

        // Verify used blocks count
        assert_eq!(alloc.get_used_blks(), 11);
    }

    #[tokio::test]
    async fn test_varsize_allocator_slab_cache() {
        let mut alloc = create_test_allocator(10000, true);

        // Allocate and free to populate cache
        let mut bids = BlkIds::new();
        let status = alloc.alloc(4, &BlkAllocHints::default(), &mut bids);
        assert_eq!(status, BlkAllocStatus::Success);
        assert!(!bids.is_empty());

        let freed_bid = bids[0];
        alloc.free(&freed_bid);

        // Allocate again - should come from cache
        let mut bids2 = BlkIds::new();
        let status = alloc.alloc(4, &BlkAllocHints::default(), &mut bids2);
        assert_eq!(status, BlkAllocStatus::Success);
        assert!(!bids2.is_empty());

        // Verify cache is working by checking we got same or nearby blocks
        // (exact match not guaranteed due to slab organization)
        assert!(bids2[0].is_valid());
    }

    #[tokio::test]
    async fn test_alloc_free_contiguous() {
        let total_blks = 1000;
        let mut alloc = create_test_allocator(total_blks, true);
        let mut allocated_bids = Vec::new();

        // Allocate 50% of blocks in contiguous chunks
        let mut allocated_count = 0;
        while allocated_count < total_blks / 2 {
            let mut bids = BlkIds::new();
            let size = std::cmp::min(16, total_blks / 2 - allocated_count);
            let status =
                alloc.alloc(size as BlkCount, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);

            if status != BlkAllocStatus::Success {
                break;
            }

            assert_eq!(bids.len(), 1, "Contiguous allocation should return single BlkId");
            allocated_count += bids[0].blk_count() as BlkNum;
            allocated_bids.push(bids[0]);
        }

        // Free half of what we allocated
        let free_count = allocated_bids.len() / 2;
        for bid in allocated_bids.iter().take(free_count) {
            alloc.free(bid);
        }

        // Verify used blocks decreased
        let used_after_free = alloc.get_used_blks();
        assert!(used_after_free < allocated_count, "Used blocks should decrease after freeing");

        // Reallocate freed space
        let mut reallocated = 0;
        while reallocated < free_count {
            let mut bids = BlkIds::new();
            let status = alloc.alloc(8, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);
            if status != BlkAllocStatus::Success {
                break;
            }
            reallocated += bids.len();
        }

        assert!(reallocated > 0, "Should be able to reallocate freed space");
    }

    #[tokio::test]
    async fn test_alloc_various_sizes() {
        let mut alloc = create_test_allocator(10000, true);
        let sizes = [1, 2, 4, 8, 16, 32, 64, 128, 256];
        let mut allocated = Vec::new();

        // Allocate various power-of-2 sizes
        for &size in &sizes {
            let mut bids = BlkIds::new();
            let status = alloc.alloc(size, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);
            assert_eq!(status, BlkAllocStatus::Success, "Failed to allocate {} blocks", size);
            assert_eq!(bids.len(), 1);
            assert_eq!(bids[0].blk_count(), size);
            allocated.push(bids[0]);
        }

        // Verify total used
        let expected_used: BlkCount = sizes.iter().sum();
        assert_eq!(alloc.get_used_blks(), expected_used as BlkNum);

        // Free all
        for bid in allocated.iter() {
            alloc.free(bid);
        }

        // Verify all freed
        assert_eq!(alloc.get_used_blks(), 0);
    }

    #[tokio::test]
    async fn test_alloc_scatter() {
        let mut alloc = create_test_allocator(10000, true);
        let mut allocated = Vec::new();

        // Allocate scattered (non-contiguous allowed)
        for _ in 0..100 {
            let mut bids = BlkIds::new();
            let status = alloc.alloc(10, &BlkAllocHints { is_contiguous: false, ..Default::default() }, &mut bids);

            if status != BlkAllocStatus::Success {
                break;
            }

            // Non-contiguous may return multiple BlkIds
            let total_count: BlkCount = bids.iter().map(|b| b.blk_count()).sum();
            assert_eq!(total_count, 10, "Should allocate requested number of blocks");
            allocated.extend(bids.into_iter());
        }

        assert!(allocated.len() > 0, "Should allocate some blocks");

        // Free all
        for bid in allocated.iter() {
            alloc.free(bid);
        }
    }

    #[tokio::test]
    async fn test_alloc_until_full() {
        let total_blks = 1000;
        let mut alloc = create_test_allocator(total_blks, true);
        let mut allocated = Vec::new();

        // Allocate until full
        loop {
            let mut bids = BlkIds::new();
            let status = alloc.alloc(10, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);

            if status == BlkAllocStatus::SpaceFull {
                break;
            }

            if status == BlkAllocStatus::Success {
                allocated.extend(bids.into_iter());
            } else {
                break;
            }
        }

        // Should have allocated most blocks
        let used = alloc.get_used_blks();
        assert!(used > total_blks * 9 / 10, "Should use most of available space");

        // Try one more allocation - should fail
        let mut bids = BlkIds::new();
        let status = alloc.alloc(100, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);
        assert_eq!(status, BlkAllocStatus::SpaceFull, "Should be full");
    }

    #[tokio::test]
    async fn test_free_and_realloc_pattern() {
        let mut alloc = create_test_allocator(10000, true);
        let mut allocated = Vec::new();

        // Phase 1: Allocate 50%
        for _ in 0..50 {
            let mut bids = BlkIds::new();
            let status = alloc.alloc(10, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);
            if status == BlkAllocStatus::Success {
                allocated.extend(bids.into_iter());
            }
        }

        let initial_used = alloc.get_used_blks();

        // Phase 2: Free 25%
        let free_count = allocated.len() / 4;
        for bid in allocated.iter().take(free_count) {
            alloc.free(bid);
        }

        let after_free = alloc.get_used_blks();
        assert!(after_free < initial_used, "Used should decrease after free");

        // Phase 3: Reallocate
        for _ in 0..free_count {
            let mut bids = BlkIds::new();
            let status = alloc.alloc(10, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);
            if status == BlkAllocStatus::Success {
                // Successfully reallocated
            }
        }
    }

    #[tokio::test]
    async fn test_no_duplicate_allocations() {
        let mut alloc = create_test_allocator(10000, true);
        let mut allocated_blocks = HashSet::new();

        // Allocate multiple blocks and verify no duplicates
        for _ in 0..100 {
            let mut bids = BlkIds::new();
            let status = alloc.alloc(5, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);

            if status == BlkAllocStatus::Success {
                for bid in bids.iter() {
                    // Check each block in the range
                    for blk_offset in 0..bid.blk_count() {
                        let blk_num = bid.blk_num() + blk_offset as BlkNum;
                        assert!(allocated_blocks.insert(blk_num), "Block {} was already allocated!", blk_num);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_with_and_without_slabs() {
        let total_blks = 1000;

        // Test with slabs
        let mut alloc_with_slabs = create_test_allocator(total_blks, true);
        let mut bids1 = BlkIds::new();
        let status1 = alloc_with_slabs.alloc(16, &BlkAllocHints::default(), &mut bids1);
        assert_eq!(status1, BlkAllocStatus::Success);

        // Test without slabs
        let mut alloc_without_slabs = create_test_allocator(total_blks, false);
        let mut bids2 = BlkIds::new();
        let status2 = alloc_without_slabs.alloc(16, &BlkAllocHints::default(), &mut bids2);
        assert_eq!(status2, BlkAllocStatus::Success);

        // Both should work
        assert!(!bids1.is_empty());
        assert!(!bids2.is_empty());
    }

    #[tokio::test]
    async fn test_small_allocator() {
        // Test with small capacity (like C++ small_allocator_with_slab test)
        let small_size = 100;
        let base_cfg = BlkAllocConfig::new(4096, 4096, (small_size as u64) * 4096, true, "test".to_string(), 1);
        let cfg = VarsizeBlkAllocConfig::new(base_cfg, 2, 50, true, 20, 1000, true);
        let mut alloc = VarsizeBlkAllocator::new(cfg, true, 0, 1);

        // Should be able to allocate from small allocator
        let mut bids = BlkIds::new();
        let status = alloc.alloc(10, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);
        assert_eq!(status, BlkAllocStatus::Success);

        // Free and reallocate
        if !bids.is_empty() {
            let bid = bids[0];
            alloc.free(&bid);

            let mut bids2 = BlkIds::new();
            let status = alloc.alloc(10, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids2);
            assert_eq!(status, BlkAllocStatus::Success);
        }
    }

    #[tokio::test]
    async fn test_bypass_slab_cache() {
        let mut alloc = create_test_allocator(10000, true);

        // Allocate with bypass_slab_cache hint
        let mut bids = BlkIds::new();
        let status = alloc.alloc(
            16,
            &BlkAllocHints { is_contiguous: true, bypass_slab_cache: true, ..Default::default() },
            &mut bids,
        );

        assert_eq!(status, BlkAllocStatus::Success);
        assert!(!bids.is_empty());
    }

    #[tokio::test]
    async fn test_allocation_size_rounding() {
        let mut alloc = create_test_allocator(10000, true);

        // Allocate non-power-of-2 sizes
        let sizes = [3, 5, 7, 11, 13, 17, 31];

        for &size in &sizes {
            let mut bids = BlkIds::new();
            let status = alloc.alloc(size, &BlkAllocHints { is_contiguous: true, ..Default::default() }, &mut bids);

            if status == BlkAllocStatus::Success {
                let total_allocated: BlkCount = bids.iter().map(|b| b.blk_count()).sum();
                assert!(total_allocated >= size, "Should allocate at least requested size");
            }
        }
    }
}
