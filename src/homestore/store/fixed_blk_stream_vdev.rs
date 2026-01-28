//! Fixed Block Stream Virtual Device
//!
//! A specialized upper-layer VirtualDev for fixed-size block stream operations.
//! Provides a block-oriented interface optimized for append-heavy workloads with
//! random reads and selective invalidation.
//!
//! ## Key Characteristics
//!
//! ### Write Operations
//! - **Block-aligned appends**: Data must be written in fixed-size blocks
//! - **Buffered writes**: Writes are buffered in WriteUnits until `cp_flush()` is called
//! - **Block allocation**: Uses underlying block allocator (typically VarsizeBlkAllocator)
//! - **Deferred persistence**: Data is committed only on explicit `cp_flush()`
//! - **Multi-segment support**: Supports parallel writes via segment-based WriteUnits
//! - **Auto-expansion**: Automatically allocates new chunks as needed
//!
//! ### Session Management
//! - **Checkpoint-based**: Uses checkpoint cycles for write isolation
//! - **WriteUnit per segment**: Each segment has its own WriteUnit per checkpoint
//! - **Optimistic locking**: Read lock for hot path, write lock for unit creation
//!
//! ### Read Operations
//! - **Runtime reads**: Supports reading committed blocks during normal operation
//! - **Random access**: Can read any committed block by BlkId
//! - **No caching**: Direct read-through to VirtualDev (no read cache)
//!
//! ### Data Lifecycle
//! - **Block invalidation**: Can invalidate (free) individual blocks or ranges
//! - **Checkpoint cleanup**: `cp_cleanup()` resets checkpoint context after flush
//! - **Fast destruction**: Efficient one-shot cleanup via `destroy()`
//!
//! ### Architecture
//! - **Large metadata**: Persists all allocated block bitmap in allocator
//! - **ChunkPool integration**: Reuses freed chunks via `VdevChunkTracker`
//!
//! ## Use Cases
//!
//! Ideal for block-oriented storage where:
//! - Fixed-size block appends are common
//! - Random reads of committed blocks are needed
//! - Selective block invalidation is required
//! - Checkpoint-based persistence is used
//!
//! Examples: Btree Index nodes written during Checkpoint

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use parking_lot::{RwLock, Mutex};
use std::collections::HashSet;

use crate::device::virtual_dev::{VirtualDev, VDevParameters};
use crate::common::{BlkId, BlkAllocHints, BlkAllocStatus};
use iomgr::IOBuffer;


/// Segment ID - identifies a write segment within a stream
pub type SegmentId = u32;

/// Maximum number of segments per stream
pub const MAX_SEGMENTS: usize = 256;

/// Maximum number of concurrent checkpoints in the system
pub const MAX_CPS: usize = 2;

/// Runtime constant: Maximum chunks to keep in pool
const MAX_CHUNKS_IN_POOL: usize = 8;

/// Configuration for FixedBlkStreamVdev
#[derive(Debug, Clone)]
pub struct FixedBlkStreamConfig {
    /// Maximum write unit allocation size (in blocks)
    pub unit_max_size: u32,
    
    /// Minimum write unit allocation size (in blocks)
    pub unit_min_size: u32,
}

impl Default for FixedBlkStreamConfig {
    fn default() -> Self {
        Self {
            unit_max_size: 256,  // 256 blocks = 1MB at 4KB/block
            unit_min_size: 64,   // 64 blocks = 256KB at 4KB/block
        }
    }
}

/// Checkpoint context for managing WriteUnits during a checkpoint cycle
/// 
/// Each checkpoint maintains its own set of WriteUnits to ensure isolation
/// between concurrent checkpoints.
struct FixedBlkCPContext {
    /// All write units created during this checkpoint (historical + active)
    /// Index: SegmentId, Value: List of WriteUnits (ordered by creation)
    all_write_units: Vec<Vec<Arc<WriteUnit>>>,
    
    /// Current active WriteUnit per segment for this checkpoint
    /// Index: SegmentId, Value: Current WriteUnit accepting appends
    active_write_unit: Vec<Option<Arc<WriteUnit>>>,
    
    /// Set of chunk IDs that were modified during this checkpoint
    /// Only these chunks need their allocator bitmaps flushed
    modified_chunks: HashSet<u32>,
}

impl FixedBlkCPContext {
    fn new() -> Self {
        Self {
            all_write_units: vec![Vec::new(); MAX_SEGMENTS],
            active_write_unit: vec![None; MAX_SEGMENTS],
            modified_chunks: HashSet::new(),
        }
    }
    
    fn reset(&mut self) {
        for i in 0..MAX_SEGMENTS {
            self.all_write_units[i].clear();
            self.active_write_unit[i] = None;
        }
        self.modified_chunks.clear();
    }
    
    /// Try to append to the active unit for this segment (read lock path)
    /// 
    /// Returns Ok(blk_id) if append succeeded
    /// Returns Err(()) if unit is None or sealed (caller should take write lock)
    fn try_append(&self, segment_id: SegmentId, buffer: &IOBuffer) -> Result<BlkId, ()> {
        if let Some(unit) = &self.active_write_unit[segment_id as usize] {
            if let Some(blk_id) = unit.append(buffer.clone()) {
                return Ok(blk_id);
            }
        }
        Err(())
    }
    
    /// Handle sealed unit and set new active unit (write lock path)
    /// 
    /// If current active unit is sealed, moves it to all_write_units.
    /// Sets the new_unit as the active unit and tracks the modified chunk.
    fn swap_active_unit(&mut self, segment_id: SegmentId, new_unit: Arc<WriteUnit>) {
        let idx = segment_id as usize;
        
        // Track the chunk this new unit writes to
        let chunk_id = new_unit.chunk_id();
        self.modified_chunks.insert(chunk_id);
        
        // Move current active unit to all_write_units if it exists
        // (it's already sealed by WriteUnit::append() returning None)
        if let Some(old_unit) = self.active_write_unit[idx].take() {
            self.all_write_units[idx].push(old_unit);
        }
        
        self.active_write_unit[idx] = Some(new_unit);
    }
    
    /// Get the set of modified chunk IDs
    fn get_modified_chunks(&self) -> &HashSet<u32> {
        &self.modified_chunks
    }
}

/// Fixed Block Stream Virtual Device
pub struct FixedBlkStreamVdev {
    /// Underlying VirtualDev for I/O and block allocation
    /// VirtualDev manages ChunkPool internally
    vdev: Arc<VirtualDev>,
    
    /// Checkpoint contexts (fixed array of MAX_CPS)
    /// Index by (cp_id % MAX_CPS)
    /// Uses RwLock for optimistic append path
    cp_contexts: [RwLock<FixedBlkCPContext>; MAX_CPS],
    
    /// Per-chunk metadata blocks (for persisting allocator state)
    chunk_metablks: RwLock<std::collections::HashMap<u32, crate::meta::MetaBlkWrapper>>,
    
    /// Meta client for creating metablks
    meta_client: Arc<crate::meta::MetaClient>,
    
    /// Configuration
    config: FixedBlkStreamConfig,
}

impl FixedBlkStreamVdev {
    /// Handle a newly created chunk (initialize allocator, create metablk, persist)
    /// 
    /// This is called for:
    /// - Initial chunks during create()
    /// - New chunks during expand()
    async fn on_chunk_created(
        vdev: &Arc<VirtualDev>,
        chunk: &Arc<crate::device::Chunk>,
        meta_client: &Arc<crate::meta::MetaClient>,
        chunk_metablks: &RwLock<std::collections::HashMap<u32, crate::meta::MetaBlkWrapper>>,
    ) -> io::Result<()> {
        let chunk_id = chunk.chunk_id();
        
        // Initialize allocator for this chunk
        vdev.init_blk_allocator(Some(chunk.clone()))?;
        
        // Create metablk for this chunk
        let metablk = crate::meta::MetaBlkWrapper::create(
            meta_client.clone(),
            &format!("fixed_blk_stream_chunk_{}", chunk_id),
            None,
        ).await?;
        
        // Get allocator buffer and persist (zero-copy)
        if let Some(guard) = vdev.get_allocator_buffer(chunk_id).await? {
            let buffer = guard.buffer();
            metablk.write(buffer.as_slice()).await?;
        }
        
        // Store metablk
        chunk_metablks.write().insert(chunk_id, metablk);
        
        println!("FixedBlkStreamVdev: Initialized chunk {} with metablk", chunk_id);
        Ok(())
    }
    
    /// Create a new FixedBlkStreamVdev
    ///
    /// This will create an underlying VirtualDev using the provided parameters.
    ///
    /// # Arguments
    /// * `vdev_params` - Parameters for creating the underlying VirtualDev
    /// * `meta_client` - MetaClient for creating metablks
    /// * `config` - Configuration for write units
    pub async fn create(
        vdev_params: VDevParameters,
        meta_client: Arc<crate::meta::MetaClient>,
        config: Option<FixedBlkStreamConfig>,
    ) -> io::Result<Self> {
        let config = config.unwrap_or_default();
        
        // Create VirtualDev using DeviceManager
        let device_mgr = crate::common::managers::device_mgr();
        let vdev = device_mgr.create_vdev(vdev_params.clone()).await?;
        let chunk_metablks = RwLock::new(std::collections::HashMap::new());
        
        // Initialize all initial chunks
        let chunks = vdev.get_chunks();
        for chunk in chunks.iter() {
            Self::on_chunk_created(&vdev, chunk, &meta_client, &chunk_metablks).await?;
        }
        
        println!("FixedBlkStreamVdev {}: Created new vdev with {} chunks", vdev.vdev_id(), chunks.len());
        
        Ok(Self {
            vdev,
            cp_contexts: [
                RwLock::new(FixedBlkCPContext::new()),
                RwLock::new(FixedBlkCPContext::new()),
            ],
            chunk_metablks,
            meta_client,
            config,
        })
    }
    
    /// Load an existing FixedBlkStreamVdev
    ///
    /// # Arguments
    /// * `vdev` - Existing VirtualDev (already loaded with chunks by DeviceManager)
    /// * `meta_client` - MetaClient for loading metablks
    /// * `config` - Configuration for write units
    pub async fn load(
        vdev: Arc<VirtualDev>,
        meta_client: Arc<crate::meta::MetaClient>,
        config: Option<FixedBlkStreamConfig>,
    ) -> io::Result<Self> {
        let config = config.unwrap_or_default();
        
        // Load metablks and allocator buffers for each chunk
        let mut chunk_metablks = std::collections::HashMap::new();
        let mut chunk_buffers = std::collections::HashMap::new();
        
        // Walk through all chunks and load their metablks and allocator buffers
        let chunks = vdev.get_chunks();
        for chunk in chunks.iter() {
            let chunk_id = chunk.chunk_id();
            
            // Load existing metablk for this chunk
            let metablk_name = format!("fixed_blk_stream_chunk_{}", chunk_id);
            let meta_blk = meta_client.get_meta_blk(&metablk_name).await
                .ok_or_else(|| io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("Metablk {} not found", metablk_name)
                ))?;
            
            let metablk = crate::meta::MetaBlkWrapper::load(meta_client.clone(), meta_blk);
            
            // Read allocator buffer from metablk (zero-copy)
            let buffer = metablk.read().await?;
            
            chunk_buffers.insert(chunk_id, buffer);
            chunk_metablks.insert(chunk_id, metablk);
        }
        
        // Load block allocators from the buffers
        vdev.load_blk_allocator(Some(chunk_buffers))?;
        
        println!("FixedBlkStreamVdev {}: Loaded vdev with {} chunks and allocators", vdev.vdev_id(), chunks.len());
        
        Ok(Self {
            vdev,
            cp_contexts: [
                RwLock::new(FixedBlkCPContext::new()),
                RwLock::new(FixedBlkCPContext::new()),
            ],
            chunk_metablks: RwLock::new(chunk_metablks),
            meta_client,
            config,
        })
    }
    
    /// Append a buffer to a segment
    /// 
    /// Optimized write path using optimistic locking:
    /// 1. **Hot path (read lock)**: Try to append to existing active unit
    /// 2. **Cold path (write lock)**: If sealed/missing, create new unit and swap atomically
    /// 
    /// # Arguments
    /// * `segment_id` - Segment ID to append to (must be < MAX_SEGMENTS)
    /// * `buffer` - Data buffer to write
    /// 
    /// # Returns
    /// The BlkId where the buffer will be written
    pub async fn append(&self, segment_id: SegmentId, buffer: IOBuffer) -> io::Result<BlkId> {
        assert!((segment_id as usize) < MAX_SEGMENTS, "segment_id {} exceeds MAX_SEGMENTS", segment_id);
        
        let cp_guard = crate::common::managers::cp_mgr().cp_guard();
        let cp_id = cp_guard.id();
        let cp_idx = (cp_id % MAX_CPS as u64) as usize;
        
        let blk_size = ((buffer.len() + self.vdev.block_size() as usize - 1) 
                       / self.vdev.block_size() as usize) as u32;
        
        loop {
            // **OPTIMISTIC PATH**: Try with read lock first (hot path - 99% of appends)
            {
                let context = self.cp_contexts[cp_idx].read();
                match context.try_append(segment_id, &buffer) {
                    Ok(blk_id) => {
                        return Ok(blk_id);
                    }
                    Err(_) => {} // Need write lock
                }
            } // Release read lock
            
            // **PESSIMISTIC PATH**: Take write lock, create unit, swap, append - all atomically
            {
                let mut context = self.cp_contexts[cp_idx].write();
                
                // Double-check: maybe another thread created/swapped while we waited
                match context.try_append(segment_id, &buffer) {
                    Ok(blk_id) => {
                        return Ok(blk_id);
                    }
                    Err(_) => {} // Still need to create unit
                }
                
                // Create new WriteUnit WHILE HOLDING WRITE LOCK (prevents race conditions)
                let new_unit = self.create_write_unit(segment_id, blk_size).await?;
                
                // Swap and track modified chunk (still holding write lock)
                context.swap_active_unit(segment_id, new_unit.clone());
                
                // Try append with new unit
                match new_unit.append(buffer.clone()) {
                    Some(blk_id) => return Ok(blk_id),
                    None => {
                        // Rare: new unit immediately full, loop to create another
                        println!("FixedBlkStreamVdev {}: CP {} new WriteUnit for segment {} immediately full", 
                                 self.vdev_id(), cp_id, segment_id);
                    }
                }
            } // Release write lock
        }
    }
    
    /// Read from a block (written data only)
    pub async fn read(&self, blk_id: &BlkId) -> io::Result<IOBuffer> {
        let size = (blk_id.blk_count() as usize) * (self.vdev.block_size() as usize);
        let buf = IOBuffer::new(size);
        let (res, buf) = self.vdev.read(buf, blk_id).await;
        res?;
        Ok(buf)
    }
    
    /// Invalidate a block (mark as free)
    pub async fn invalidate(&self, blk_ids: &[BlkId]) -> io::Result<()> {
        for blk_id in blk_ids {
            self.vdev.free(blk_id).await;
        }
        Ok(())
    }
    
    /// Flush all WriteUnits for a specific checkpoint
    /// 
    /// This is called during checkpoint flush to:
    /// 1. Persist all buffered writes
    /// 2. Commit allocated blocks
    /// 3. Free excess blocks from WriteUnits
    /// 
    /// # Arguments
    /// * `cp_id` - Checkpoint ID to flush
    pub async fn cp_flush(&self, cp_id: u64) -> io::Result<()> {
        let cp_idx = (cp_id % MAX_CPS as u64) as usize;
        
        println!("FixedBlkStreamVdev {}: CP {} starting flush", self.vdev_id(), cp_id);
        
        // Hold read lock for entire flush - cp_flush is single-threaded per checkpoint
        let context = self.cp_contexts[cp_idx].read();
        
        // Iterate over all segments and flush all write units
        for segment_units in &context.all_write_units {
            for unit in segment_units {
                let (buffers, used_blk_id, excess_blk_id) = unit.finalize();
                
                if !buffers.is_empty() {
                    self.vdev.writev(buffers, &used_blk_id).await?;
                    self.vdev.commit_blk(&used_blk_id);
                }
                
                if let Some(excess) = excess_blk_id {
                    self.vdev.free(&excess).await;
                }
            }
        }
        
        // Flush active_write_unit - they may have data too
        for unit_opt in &context.active_write_unit {
            if let Some(unit) = unit_opt {
                let (buffers, used_blk_id, excess_blk_id) = unit.finalize();
                
                if !buffers.is_empty() {
                    self.vdev.writev(buffers, &used_blk_id).await?;
                    self.vdev.commit_blk(&used_blk_id);
                }
                
                if let Some(excess) = excess_blk_id {
                    self.vdev.free(&excess).await;
                }
            }
        }
        
        println!("FixedBlkStreamVdev {}: CP {} flush complete ({} modified chunks)", 
                 self.vdev_id(), cp_id, context.get_modified_chunks().len());
        Ok(())
    }
    
    /// Cleanup a checkpoint context after successful flush
    /// 
    /// This resets the checkpoint context, clearing all WriteUnits.
    /// Called during cp_cleanup phase.
    /// 
    /// # Arguments
    /// * `cp_id` - Checkpoint ID to cleanup
    pub fn cp_cleanup(&self, cp_id: u64) {
        let cp_idx = (cp_id % MAX_CPS as u64) as usize;
        
        let mut context = self.cp_contexts[cp_idx].write();
        context.reset();
        
        println!("FixedBlkStreamVdev {}: CP {} cleanup completed", self.vdev_id(), cp_id);
    }
    
    /// Destroy this FixedBlkStreamVdev
    ///
    /// This will destroy the underlying VirtualDev (self-sufficient - handles everything).
    pub async fn destroy(self) -> io::Result<()> {
        self.vdev.destroy().await?;
        Ok(())
    }
    
    /// Create a new WriteUnit with automatic expansion
    /// 
    /// Allocation strategy:
    /// 1. Try alloc_contiguous for unit_max_size (max)
    /// 2. If fails, try alloc_contiguous for unit_min_size
    /// 3. If still fails, expand VirtualDev and retry
    async fn create_write_unit(
        &self,
        segment_id: SegmentId,
        blk_size: u32,
    ) -> io::Result<Arc<WriteUnit>>
    {
        let hints = BlkAllocHints::default();
        
        // Try to allocate contiguous blocks - first try max size
        let (status, blk_id_opt) = self.vdev.alloc_contiguous(self.config.unit_max_size, &hints).await;
        
        let base_blk_id = if status == BlkAllocStatus::Success {
            blk_id_opt.ok_or_else(|| io::Error::new(io::ErrorKind::Other, 
                "alloc_contiguous succeeded but returned None"))?
        } else {
            // Max size failed, try min size
            let (status2, blk_id_opt2) = self.vdev.alloc_contiguous(self.config.unit_min_size, &hints).await;
            
            if status2 == BlkAllocStatus::Success {
                blk_id_opt2.ok_or_else(|| io::Error::new(io::ErrorKind::Other, 
                    "alloc_contiguous succeeded but returned None"))?
            } else {
                // Allocation failed - expand and retry
                println!("FixedBlkStreamVdev: Allocation failed, expanding");
                
                // Expand VDev
                let new_chunk = self.vdev.expand(self.vdev.incremental_chunk_size()).await?;
                
                // Initialize new chunk (allocator, metablk, persist)
                Self::on_chunk_created(&self.vdev, &new_chunk, &self.meta_client, &self.chunk_metablks).await?;
                
                // Retry allocation with min size
                let (status3, blk_id_opt3) = self.vdev.alloc_contiguous(self.config.unit_min_size, &hints).await;
                
                if status3 == BlkAllocStatus::Success {
                    blk_id_opt3.ok_or_else(|| 
                        io::Error::new(io::ErrorKind::Other, "alloc_contiguous succeeded but returned None"))?
                } else {
                    return Err(io::Error::new(io::ErrorKind::OutOfMemory, 
                        format!("Failed to allocate blocks even after expansion: {:?}", status3)));
                }
            }
        };
        
        // Create WriteUnit
        let unit = Arc::new(WriteUnit::new(base_blk_id, blk_size));
        
        Ok(unit)
    }
    
    // ===== Accessors =====
    
    pub fn vdev(&self) -> &Arc<VirtualDev> {
        &self.vdev
    }
    
    pub fn vdev_id(&self) -> u32 {
        self.vdev.vdev_id()
    }
}

/// WriteUnit status
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteUnitStatus {
    /// Accepting writes
    Open = 0,
    /// No more writes accepted (sealed)
    Sealed = 1,
}

/// Per-segment write buffer within a checkpoint
/// 
/// Key characteristics:
/// - One per segment (not per chunk!)
/// - Created on first write to segment with allocated base_blk_id
/// - Destroyed at CP flush
/// - Buffers IOBuffer references (zero-copy)
/// - Flat array of IOBuffers for append-only writes
pub struct WriteUnit {
    /// Base block ID for this unit (allocated at creation)
    /// This is the full allocation, may have excess at the end
    base_blk_id: BlkId,
    
    /// Block size (blocks per write)
    blk_size: u32,
    
    /// Inner state protected by mutex for consistency
    inner: Mutex<WriteUnitInner>,
    
    /// Status: Open or Sealed
    status: AtomicU8,  // 0 = Open, 1 = Sealed
}

/// Inner mutable state of WriteUnit
struct WriteUnitInner {
    /// Flat array of IOBuffers (append-only)
    pending_buffers: Vec<IOBuffer>,
    
    /// Next offset in blocks from base_blk_id
    next_offset_blocks: u32,
    
    /// Total buffered size in bytes
    buffered_size: usize,
}

impl WriteUnit {
    /// Create a new WriteUnit with pre-allocated base block ID
    pub fn new(base_blk_id: BlkId, blk_size: u32) -> Self {
        Self {
            base_blk_id,
            blk_size,
            inner: Mutex::new(WriteUnitInner {
                pending_buffers: Vec::new(),
                next_offset_blocks: 0,
                buffered_size: 0,
            }),
            status: AtomicU8::new(WriteUnitStatus::Open as u8),
        }
    }
    
    /// Append a buffer to this unit
    /// Returns the BlkId where this buffer will be written
    /// 
    /// If there's no space, automatically seals the unit and returns None.
    pub fn append(&self, buffer: IOBuffer) -> Option<BlkId> {
        // Quick check if already sealed (without locking)
        if self.status() == WriteUnitStatus::Sealed {
            return None;
        }
        
        // Lock for atomic operation
        let mut inner = self.inner.lock();
        
        // Double-check status after acquiring lock
        if self.status() == WriteUnitStatus::Sealed {
            return None;
        }
        
        // Check if we have space for this buffer
        let space_available = self.base_blk_id.blk_count() as u32 - inner.next_offset_blocks;
        if space_available < self.blk_size {
            // No space - seal and return None
            drop(inner);  // Release lock before sealing
            self.seal();
            return None;
        }
        
        // Calculate BlkId for this buffer
        let blk_id = BlkId::new(
            self.base_blk_id.blk_num() + inner.next_offset_blocks,
            self.blk_size as u16,
            self.base_blk_id.chunk_num()
        );
        
        // Append buffer to vector
        inner.buffered_size += buffer.len();
        inner.pending_buffers.push(buffer);
        
        // Update offset for next append
        inner.next_offset_blocks += self.blk_size;
        
        Some(blk_id)
    }
    
    /// Get chunk ID from base_blk_id
    pub fn chunk_id(&self) -> u32 {
        self.base_blk_id.chunk_num() as u32
    }
    
    /// Get status
    pub fn status(&self) -> WriteUnitStatus {
        match self.status.load(Ordering::Acquire) {
            0 => WriteUnitStatus::Open,
            _ => WriteUnitStatus::Sealed,
        }
    }
    
    /// Seal this unit (no more writes accepted)
    pub fn seal(&self) {
        self.status.store(WriteUnitStatus::Sealed as u8, Ordering::Release);
    }
    
    /// Finalize this WriteUnit for flushing
    /// 
    /// This:
    /// 1. Seals the unit (no more appends)
    /// 2. Takes all pending buffers
    /// 3. Adjusts base_blk_id to only include used blocks
    /// 4. Returns excess blocks for freeing
    /// 
    /// # Returns
    /// - `Vec<IOBuffer>` - Buffers to write (in order)
    /// - `BlkId` - Adjusted base_blk_id (only used blocks)
    /// - `Option<BlkId>` - Excess blocks to free (tail blocks not used)
    pub fn finalize(&self) -> (Vec<IOBuffer>, BlkId, Option<BlkId>) {
        // Seal first
        self.seal();
        
        // Take all pending state
        let mut inner = self.inner.lock();
        let buffers = std::mem::take(&mut inner.pending_buffers);
        let used_blocks = inner.next_offset_blocks;
        
        // Reset state
        inner.next_offset_blocks = 0;
        inner.buffered_size = 0;
        drop(inner);
        
        // Calculate adjusted base_blk_id (only used blocks)
        let adjusted_base_blk_id = BlkId::new(
            self.base_blk_id.blk_num(),
            used_blocks as u16,
            self.base_blk_id.chunk_num()
        );
        
        // Calculate excess blocks (if any)
        let total_allocated = self.base_blk_id.blk_count() as u32;
        let excess_blk_id = if used_blocks < total_allocated {
            let excess_blocks = total_allocated - used_blocks;
            Some(BlkId::new(
                self.base_blk_id.blk_num() + used_blocks,
                excess_blocks as u16,
                self.base_blk_id.chunk_num()
            ))
        } else {
            None
        };
        
        (buffers, adjusted_base_blk_id, excess_blk_id)
    }
}
