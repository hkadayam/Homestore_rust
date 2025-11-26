/*********************************************************************************
 *
 * Author/Developer(s): Harihara Kadayam
 * 
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed
 * under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
 * CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 *
 *********************************************************************************/

use crc::{Crc, Algorithm};

/// CRC-16 T10 DIF algorithm (polynomial 0x8BB7, also known as CRC-16-T10-DIF)
const CRC16_T10DIF_ALGO: Algorithm<u16> = Algorithm {
    width: 16,
    poly: 0x8bb7,
    init: 0x0000,
    refin: false,
    refout: false,
    xorout: 0x0000,
    check: 0x0000,
    residue: 0x0000,
};

const CRC16_T10DIF: Crc<u16> = Crc::<u16>::new(&CRC16_T10DIF_ALGO);

/// Chunk info structure - stored on disk
#[repr(C, packed)]
#[derive(Debug, Clone, Copy)]
pub struct ChunkInfo {
    pub chunk_start_offset: u64, // Start offset of the chunk within a pdev
    pub chunk_size: u64,          // Chunk size
    pub vdev_id: u32,             // Virtual device id this chunk hosts. u32::MAX if chunk is free
    pub chunk_id: u32,            // ID for this chunk - unique for entire homestore
    pub chunk_ordinal: u32,       // Chunk ordinal within the vdev on this pdev
    pub chunk_allocated: u8,      // Is chunk allocated or free (0x00 = free, 0x01 = allocated)
    pub checksum: u16,            // checksum of this chunk info
    pub padding: [u8; 25],        // Padding to make it 64 bytes
    pub chunk_selector_private: [u8; 64], // Chunk selector private area
    pub user_private: [u8; 128],  // Opaque user of the chunk information
}

impl ChunkInfo {
    pub const SIZE: usize = 512;
    pub const USER_PRIVATE_SIZE: usize = 128;
    pub const SELECTOR_PRIVATE_SIZE: usize = 64;

    pub fn new() -> Self {
        Self {
            chunk_start_offset: 0,
            chunk_size: 0,
            vdev_id: 0,
            chunk_id: 0,
            chunk_ordinal: 0,
            chunk_allocated: 0x00,
            checksum: 0,
            padding: [0; 25],
            chunk_selector_private: [0; 64],
            user_private: [0; 128],
        }
    }

    pub fn is_allocated(&self) -> bool {
        self.chunk_allocated != 0x00
    }

    pub fn set_allocated(&mut self) {
        self.chunk_allocated = 0x01;
    }

    pub fn set_free(&mut self) {
        self.chunk_allocated = 0x00;
    }

    pub fn set_selector_private(&mut self, data: &[u8]) {
        let len = std::cmp::min(data.len(), Self::SELECTOR_PRIVATE_SIZE);
        self.chunk_selector_private[..len].copy_from_slice(&data[..len]);
    }

    pub fn set_user_private(&mut self, data: &[u8]) {
        if !data.is_empty() {
            let len = std::cmp::min(data.len(), Self::USER_PRIVATE_SIZE);
            self.user_private[..len].copy_from_slice(&data[..len]);
        }
    }

    pub fn compute_checksum(&mut self) {
        self.checksum = 0;
        let bytes = unsafe {
            std::slice::from_raw_parts(
                self as *const Self as *const u8,
                std::mem::size_of::<ChunkInfo>(),
            )
        };
        self.checksum = CRC16_T10DIF.checksum(bytes);
    }
}

impl Default for ChunkInfo {
    fn default() -> Self {
        Self::new()
    }
}

/// Chunk represents a contiguous region of storage on a physical device
#[derive(Debug)]
pub struct Chunk {
    pub chunk_info: ChunkInfo,
    pub chunk_slot: u32,
    pub stream_id: u32,
}

impl Chunk {
    pub const MAX_CHUNK_SIZE: u32 = u32::MAX;

    pub fn new(chunk_info: ChunkInfo, chunk_slot: u32, stream_id: u32) -> Self {
        Self {
            chunk_info,
            chunk_slot,
            stream_id,
        }
    }

    pub fn info(&self) -> &ChunkInfo {
        &self.chunk_info
    }

    pub fn slot_number(&self) -> u32 {
        self.chunk_slot
    }

    pub fn chunk_id(&self) -> u32 {
        self.chunk_info.chunk_id
    }

    pub fn stream_id(&self) -> u32 {
        self.stream_id
    }

    pub fn to_string(&self) -> String {
        // Copy packed fields to avoid unaligned references
        let chunk_id = self.chunk_info.chunk_id;
        let chunk_start_offset = self.chunk_info.chunk_start_offset;
        let chunk_size = self.chunk_info.chunk_size;
        
        format!(
            "Chunk[id={}, slot={}, stream={}, offset={}, size={}]",
            chunk_id,
            self.chunk_slot,
            self.stream_id,
            chunk_start_offset,
            chunk_size
        )
    }
}

//
// ================ Chunk Interval Management ================
//

use std::collections::BTreeSet;
use std::ops::Range;

/// Chunk interval type for tracking allocated chunk areas
pub type ChunkInterval = Range<u64>;

/// Set of chunk intervals using BTreeSet for efficient range queries
#[derive(Debug, Clone)]
pub struct ChunkIntervalSet {
    intervals: BTreeSet<(u64, u64)>,
}

impl ChunkIntervalSet {
    pub fn new() -> Self {
        Self {
            intervals: BTreeSet::new(),
        }
    }

    pub fn insert(&mut self, range: ChunkInterval) {
        self.intervals.insert((range.start, range.end));
    }

    pub fn erase(&mut self, range: ChunkInterval) {
        self.intervals.remove(&(range.start, range.end));
    }

    pub fn iter(&self) -> impl Iterator<Item = ChunkInterval> + '_ {
        self.intervals.iter().map(|(start, end)| *start..*end)
    }
}

impl Default for ChunkIntervalSet {
    fn default() -> Self {
        Self::new()
    }
}
