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
 ************************************************************* */

use async_trait::async_trait;
use iomanager::IOBuffer;

use crate::common::{BlkAllocHints, BlkAllocStatus, BlkCount, BlkId, BlkIds, BlkNum};

/// Configuration for block allocator
#[derive(Debug, Clone)]
pub struct BlkAllocConfig {
    pub blk_size: u32,
    pub align_size: u32,
    pub capacity: BlkNum, // Total number of blocks
    pub persistent: bool,
    pub unique_name: String,
    pub num_segments: u32,
}

impl BlkAllocConfig {
    pub fn new(blk_size: u32, align_size: u32, size: u64, persistent: bool, name: String, num_segments: u32) -> Self {
        let capacity = (size / blk_size as u64) as BlkNum;

        Self { blk_size, align_size, capacity, persistent, unique_name: name, num_segments: num_segments.max(1) }
    }

    pub fn to_string(&self) -> String {
        format!(
            "BlkSize={} TotalBlks={} Segments={} persistent={}",
            self.blk_size, self.capacity, self.num_segments, self.persistent
        )
    }
}

/// State of the block allocator
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlkAllocatorState {
    Init,
    Waiting,
    SweepScheduled,
    Sweeping,
    Exiting,
    Done,
}

impl std::fmt::Display for BlkAllocatorState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BlkAllocatorState::Init => write!(f, "INIT"),
            BlkAllocatorState::Waiting => write!(f, "WAITING"),
            BlkAllocatorState::SweepScheduled => write!(f, "SWEEP_SCHEDULED"),
            BlkAllocatorState::Sweeping => write!(f, "SWEEPING"),
            BlkAllocatorState::Exiting => write!(f, "EXITING"),
            BlkAllocatorState::Done => write!(f, "DONE"),
        }
    }
}

/// Base trait for block allocators
#[async_trait]
pub trait BlkAllocator: Send + Sync {
    /// Allocate a single contiguous block
    fn alloc_contiguous(&mut self, bid: &mut BlkId) -> BlkAllocStatus;

    /// Allocate nblks with hints - returns collection of BlkIds
    fn alloc(&mut self, nblks: BlkCount, hints: &BlkAllocHints, out_blkids: &mut BlkIds) -> BlkAllocStatus;

    /// Reserve blocks on disk (for persistence)
    fn reserve(&mut self, bid: &BlkId) -> BlkAllocStatus;

    /// Free allocated blocks
    fn free(&mut self, id: &BlkId);

    /// Internal method to free blocks within a portion (called during finalization)
    /// Default implementation does nothing - override in derived classes that need special handling
    fn free_in_portion(&mut self, _bid: &BlkId) {}

    /// Get number of available blocks
    fn available_blks(&self) -> BlkNum;

    /// Get number of fragmented blocks
    fn get_defrag_nblks(&self) -> BlkNum;

    /// Get number of used blocks
    fn get_used_blks(&self) -> BlkNum;

    /// Check if block is allocated
    /// If is_thread_safe is true, runs on the appropriate reactor
    async fn is_blk_alloced(&self, b: &BlkId, is_thread_safe: bool) -> bool;

    /// Start loading from persistent storage - called at the beginning of recovery
    ///
    /// This method:
    /// 1. Sets state to Loading/Recovering
    /// 2. Loads the bitmap from the provided buffer into the allocator
    ///
    /// Default implementation returns an error for non-persistent allocators
    fn load_start(&mut self, _buffer: IOBuffer) -> Result<(), String>;

    /// Finalize loading from persistent storage - called at the end of recovery
    ///
    /// This method:
    /// 1. Finalizes any pending operations (reserves/frees)
    /// 2. Reloads allocator-specific state (e.g., free queues, caches)
    /// 3. Moves to Active state
    ///
    /// Default implementation does nothing for non-persistent allocators
    async fn load_finalize(&mut self) {}

    /// Convert to string representation
    fn to_string(&self) -> String;

    /// Get alignment size
    fn get_align_size(&self) -> u32;

    /// Get total blocks
    fn get_total_blks(&self) -> BlkNum;

    /// Get allocator name
    fn get_name(&self) -> &str;

    /// Get block size
    fn get_blk_size(&self) -> u32;

    /// Get status as JSON (we'll use a simple string for now)
    fn get_status(&self, log_level: i32) -> String;
}
