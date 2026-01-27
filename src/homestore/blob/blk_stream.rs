/*********************************************************************************
 * Modifications Copyright 2017-2019 eBay Inc.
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

//! BlkStream - Block-level stream
//!
//! A stream that supports:
//! - Individual block read/write/invalidate operations
//! - Append operations (buffered or direct)
//! - Per-chunk metadata
//!
//! In buffered mode:
//! - append() creates WriteUnits, flushed at checkpoint
//! - write() creates per-block WriteUnits (less efficient)
//!
//! In direct mode:
//! - write() is immediate
//! - append() may be unsupported
//!
//! read() and invalidate() always bypass to vdev (no buffering)

use std::io;
use std::sync::Arc;
use serde::{Deserialize, Serialize};

use crate::homestore::device::virtual_dev::VirtualDev;
use crate::homestore::meta::meta_blk::MetaBlk;
use crate::homestore::meta::meta_client::MetaClient;
use crate::homestore::blob::types::BlkId;
use iomgr::IOBuffer;

use super::stream_base::StreamBase;
use super::new_blob_dev::StreamMetadata;

/// BlkStream - supports read/write/invalidate of individual blocks
pub struct BlkStream {
    /// Base stream infrastructure
    stream_base: StreamBase,
    
    /// Meta client for metadata operations
    meta_client: Arc<MetaClient>,
    
    // TODO: Add buffering state for cached mode
    // TODO: Add per-segment write units
}

impl BlkStream {
    /// Create a new BlkStream
    pub async fn create(
        vdev: Arc<VirtualDev>,
        mut metadata: StreamMetadata,
        stream_mblk: MetaBlk,
        meta_client: Arc<MetaClient>,
    ) -> io::Result<Self> {
        // TODO: Initialize stream, potentially modify metadata
        // e.g., allocate initial chunks and update metadata.chunk_list
        
        // Create StreamBase
        let stream_base = StreamBase::new(vdev, metadata.clone());
        
        // Write metadata ONCE after initialization
        let metadata_bytes = bincode::serialize(&metadata)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        stream_mblk.write_data(&metadata_bytes, &meta_client.meta_vdev).await?;
        
        Ok(Self {
            stream_base,
            stream_mblk,
            meta_client,
        })
    }
    
    /// Load an existing BlkStream
    pub async fn load(
        vdev: Arc<VirtualDev>,
        metadata: StreamMetadata,
        stream_mblk: MetaBlk,
        meta_client: Arc<MetaClient>,
    ) -> io::Result<Self> {
        // Create StreamBase with loaded metadata (takes ownership of stream_mblk)
        let stream_base = StreamBase::new(vdev, metadata, stream_mblk);
        
        // TODO: Load any BlkStream-specific state if needed
        Ok(Self {
            stream_base,
            meta_client,
        })
    }
    
    /// Update metadata (e.g., after chunk expansion)
    pub async fn update_metadata(&self) -> io::Result<()> {
        let metadata = StreamMetadata {
            stream_id: self.stream_base.stream_id(),
            stream_type: super::new_blob_dev::StreamType::BlkStream,
            chunk_list: self.stream_base.chunks().to_vec(),
            chunk_size: self.stream_base.chunk_size(),
            max_chunks_in_pool: self.stream_base.metadata.max_chunks_in_pool,
        };
        
        let metadata_bytes = bincode::serialize(&metadata)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        self.stream_base.stream_mblk().write_data(&metadata_bytes, &self.meta_client.meta_vdev).await?;
        
        Ok(())
    }
    
    /// Get current chunk list
    pub fn get_chunk_list(&self) -> Vec<u32> {
        self.stream_base.chunks().to_vec()
    }
    
    /// Read from a block
    pub async fn read(&self, blk_id: &BlkId, buf: &mut [u8]) -> io::Result<usize> {
        self.stream_base.vdev().read(blk_id, buf).await
    }
    
    /// Write to a block (direct or buffered depending on mode)
    pub async fn write(&self, blk_id: &BlkId, data: &IOBuffer) -> io::Result<()> {
        // TODO: Implement buffered vs direct write logic
        self.stream_base.vdev().write(data, blk_id).await
    }
    
    /// Invalidate a block
    pub fn invalidate(&self, blk_id: &BlkId) -> io::Result<()> {
        // TODO: Implement invalidation (remove from cache if cached, free block)
        self.stream_base.vdev().free_blk(&[blk_id.clone()])
    }
    
    /// Append data (creates write unit in buffered mode)
    pub async fn append(&self, _segment_id: u16, _data: IOBuffer) -> io::Result<BlkId> {
        // TODO: Implement append logic
        todo!("BlkStream::append implementation")
    }
    
    /// Destroy stream - delegates to StreamBase for all cleanup
    pub async fn destroy(self) -> io::Result<()> {
        // Delegate everything to StreamBase
        // StreamBase already owns stream_mblk and chunk_metablks
        self.stream_base.destroy(&self.meta_client).await
    }
}
