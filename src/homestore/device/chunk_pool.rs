//! Chunk pooling and session types
//!
//! Provides:
//! - ChunkPool for runtime chunk reuse
//! - FlushSessionId type alias

use std::collections::HashMap;
use std::sync::Arc;
use parking_lot::Mutex;

pub type FlushSessionId = u64;

/// Chunk pool for reusing freed chunks (runtime only)
/// 
/// This is owned by VirtualDev and provides a simple pool of Arc<Chunk>
/// that can be reused without re-creating objects.
pub struct ChunkPool {
    /// Available chunks by size (chunk_size -> Vec<Arc<Chunk>>)
    pools: Mutex<HashMap<u64, Vec<Arc<super::chunk::Chunk>>>>,
}

impl ChunkPool {
    pub fn new() -> Self {
        Self {
            pools: Mutex::new(HashMap::new()),
        }
    }
    
    /// Return a chunk to the pool
    /// 
    /// Caller is responsible for deactivating the chunk before returning it.
    pub fn return_chunk(&self, chunk: Arc<super::chunk::Chunk>) {
        let chunk_size = chunk.info().chunk_size;
        let mut pools = self.pools.lock();
        let pool = pools.entry(chunk_size).or_insert_with(Vec::new);
        pool.push(chunk);
    }
    
    /// Try to get a chunk from pool
    pub fn try_get_chunk(&self, chunk_size: u64) -> Option<Arc<super::chunk::Chunk>> {
        self.pools.lock().get_mut(&chunk_size)?.pop()
    }
    
    /// Get count of available chunks for a size
    pub fn available_count(&self, chunk_size: u64) -> usize {
        self.pools.lock()
            .get(&chunk_size)
            .map(|v| v.len())
            .unwrap_or(0)
    }
}
