//! Stream Base Infrastructure
//!
//! Contains shared implementations for all stream types:
//! - ChunkPool (for chunk reuse across streams with capacity limits)
//! - StreamBase (common chunk management logic)
//! - StreamChunk (encapsulates Arc<Chunk> + Option<MetaBlk>)

use std::io;
use std::sync::Arc;
use std::collections::HashMap;
use arc_swap::ArcSwap;
use parking_lot::Mutex;

use crate::homestore::device::virtual_dev::VirtualDev;
use crate::homestore::meta::meta_blk::MetaBlk;

// Import StreamMetadata from new_blob_dev
use super::new_blob_dev::StreamMetadata;

pub type StreamId = u64;
pub type FlushSessionId = u64;
pub const MAX_FLUSH_SESSIONS: usize = 2;

/// StreamChunk - encapsulates a chunk with optional per-chunk metadata
pub struct StreamChunk {
    /// The underlying chunk (from VDev)
    pub base_chunk: Arc<crate::homestore::device::Chunk>,
    
    /// Optional per-chunk metadata (can be None for append-only chunks)
    pub chunk_meta_blk: Option<MetaBlk>,
}

impl StreamChunk {
    pub fn new(base_chunk: Arc<crate::homestore::device::Chunk>, chunk_meta_blk: Option<MetaBlk>) -> Self {
        Self {
            base_chunk,
            chunk_meta_blk,
        }
    }
    
    pub fn chunk_id(&self) -> u32 {
        self.base_chunk.chunk_id()
    }
}

/// Chunk pool for reusing freed chunks across streams with capacity limits
pub struct ChunkPool {
    /// Available chunks by size (chunk_size -> Vec<chunk_id>)
    pools: Mutex<HashMap<u64, Vec<u32>>>,
    
    /// Maximum chunks to keep per size
    max_chunks_per_size: usize,
    
    /// VirtualDev for returning excess chunks
    vdev: Arc<VirtualDev>,
}

impl ChunkPool {
    pub fn new(vdev: Arc<VirtualDev>, max_chunks_per_size: usize) -> Self {
        Self {
            pools: Mutex::new(HashMap::new()),
            max_chunks_per_size,
            vdev,
        }
    }
    
    /// Return chunks to pool after truncation
    /// If pool exceeds max_chunks_per_size, excess chunks are freed back to VDev
    pub fn return_chunks(&self, chunk_size: u64, chunk_ids: Vec<u32>) -> io::Result<()> {
        let excess_chunks = {
            let mut pools = self.pools.lock();
            let pool = pools.entry(chunk_size).or_insert_with(Vec::new);
            
            let total_count = pool.len() + chunk_ids.len();
            
            if total_count <= self.max_chunks_per_size {
                // All fit in pool
                pool.extend(chunk_ids);
                Vec::new()
            } else {
                // Some chunks exceed limit
                let space_left = self.max_chunks_per_size.saturating_sub(pool.len());
                pool.extend(chunk_ids.iter().take(space_left).copied());
                chunk_ids.into_iter().skip(space_left).collect()
            }
        };
        
        // Free excess chunks back to VDev
        for chunk_id in excess_chunks {
            self.vdev.remove_chunk(chunk_id)?;
        }
        
        Ok(())
    }
    
    /// Try to get a chunk from pool (or None if empty)
    pub fn try_get_chunk(&self, chunk_size: u64) -> Option<u32> {
        let mut pools = self.pools.lock();
        pools.get_mut(&chunk_size)?.pop()
    }
    
    /// Get count of available chunks for a size
    pub fn available_count(&self, chunk_size: u64) -> usize {
        self.pools.lock()
            .get(&chunk_size)
            .map(|v| v.len())
            .unwrap_or(0)
    }
}

/// StreamBase - Common chunk management for all stream types
///
/// Responsibilities:
/// - Manages ordered list of chunks for a stream
/// - Owns its own ChunkPool for chunk reuse (not shared with other streams)
/// - Expands stream by allocating/reusing chunks
/// - Provides RCU-based chunk list updates
/// - Owns all metadata blocks (stream + chunks)
pub struct StreamBase {
    stream_id: StreamId,
    vdev: Arc<VirtualDev>,
    
    /// ChunkPool owned by this stream (not shared)
    chunk_pool: ChunkPool,
    
    /// Stream metadata
    pub metadata: StreamMetadata,
    
    /// Ordered list of chunk IDs (RCU)
    chunks: ArcSwap<Vec<u32>>,
    
    /// Block size
    block_size: u32,
    
    /// Stream-level metadata block
    stream_mblk: MetaBlk,
    
    /// Per-chunk metadata blocks (empty for AppendOnlyStream)
    chunk_metablks: parking_lot::RwLock<Vec<MetaBlk>>,
}

impl StreamBase {
    pub fn new(
        vdev: Arc<VirtualDev>,
        metadata: StreamMetadata,
        stream_mblk: MetaBlk,
    ) -> Self {
        let block_size = vdev.block_size();
        
        // Create ChunkPool for this stream
        let chunk_pool = ChunkPool::new(vdev.clone(), metadata.max_chunks_in_pool);
        
        Self {
            stream_id: metadata.stream_id,
            vdev,
            chunk_pool,
            chunks: ArcSwap::from_pointee(metadata.chunk_list.clone()),
            block_size,
            metadata,
            stream_mblk,
            chunk_metablks: parking_lot::RwLock::new(Vec::new()),
        }
    }
    
    /// Get reference to stream metablk
    pub fn stream_mblk(&self) -> &MetaBlk {
        &self.stream_mblk
    }
    
    /// Add a chunk metablk (for BlkStream)
    pub fn add_chunk_metablk(&self, chunk_metablk: MetaBlk) {
        self.chunk_metablks.write().push(chunk_metablk);
    }
    
    /// Get stream ID
    pub fn stream_id(&self) -> StreamId {
        self.stream_id
    }
    
    /// Get current chunks
    pub fn chunks(&self) -> arc_swap::Guard<Arc<Vec<u32>>> {
        self.chunks.load()
    }
    
    /// Ensure chunk exists (try pool first, then allocate)
    /// 
    /// Note: Metadata persistence happens during flush. If crash occurs between
    /// chunk allocation and metadata write, orphaned chunks are deleted on next boot.
    pub async fn ensure_chunk_exists(&self, chunk_idx: usize) -> io::Result<()> {
        loop {
            let current_chunks = self.chunks.load();
            if chunk_idx < current_chunks.len() {
                return Ok(());
            }
            
            let mut new_chunks = (*current_chunks).clone();
            
            while new_chunks.len() <= chunk_idx {
                // Try to get from pool first
                let chunk_id = if let Some(pooled_chunk) = self.chunk_pool.try_get_chunk(self.metadata.chunk_size) {
                    pooled_chunk
                } else {
                    // Allocate new chunk using singleton device_mgr
                    let device_mgr = crate::homestore::common::managers::device_mgr();
                    let chunk = device_mgr
                        .expand_vdev(&self.vdev, self.stream_id, self.metadata.chunk_size)
                        .await?;
                    chunk.chunk_id()
                };
                
                new_chunks.push(chunk_id);
            }
            
            match self.chunks.compare_and_swap(&current_chunks, Arc::new(new_chunks)) {
                Ok(_) => return Ok(()),
                Err(_) => continue,
            }
        }
    }
    
    /// Return all chunks to pool (for delete)
    pub fn return_all_chunks_to_pool(&self) {
        let chunks = self.chunks.load();
        if !chunks.is_empty() {
            let _ = self.chunk_pool.return_chunks(self.metadata.chunk_size, chunks.to_vec());
        }
    }
    
    /// Return chunks before index to pool (for truncate)
    pub fn return_chunks_before(&self, chunk_idx: usize) {
        let current_chunks = self.chunks.load();
        
        if chunk_idx == 0 || chunk_idx >= current_chunks.len() {
            return;
        }
        
        // Return chunks [0..chunk_idx) to pool
        let chunks_to_return = current_chunks[..chunk_idx].to_vec();
        let _ = self.chunk_pool.return_chunks(self.metadata.chunk_size, chunks_to_return);
        
        // Update chunks list (remove freed chunks)
        let new_chunks = current_chunks[chunk_idx..].to_vec();
        self.chunks.store(Arc::new(new_chunks));
    }
    
    /// Destroy stream base - delete all metadata and remove chunks from VDev
    /// 
    /// Handles complete cleanup:
    /// 1. Deletes stream metadata
    /// 2. Deletes chunk metadata (if any)
    /// 3. Removes all chunks from VDev
    pub async fn destroy(
        &self,
        meta_client: &Arc<crate::homestore::meta::meta_client::MetaClient>,
    ) -> io::Result<()> {
        // 1. Delete stream metadata (remove_meta_blk already calls free)
        meta_client.remove_meta_blk(&self.stream_mblk).await?;
        
        // 2. Delete per-chunk metadata blocks (remove_meta_blk already calls free)
        let chunk_metablks = self.chunk_metablks.read().clone();
        for chunk_metablk in chunk_metablks {
            meta_client.remove_meta_blk(&chunk_metablk).await?;
        }
        
        // 3. Remove all chunks from VDev
        let chunk_ids = self.chunks.load();
        for chunk_id in chunk_ids.iter() {
            self.vdev.remove_chunk(*chunk_id)?;
        }
        
        Ok(())
    }
    
    pub fn vdev(&self) -> &Arc<VirtualDev> {
        &self.vdev
    }
    
    pub fn block_size(&self) -> u32 {
        self.block_size
    }
    
    pub fn chunk_size(&self) -> u64 {
        self.metadata.chunk_size
    }
}
