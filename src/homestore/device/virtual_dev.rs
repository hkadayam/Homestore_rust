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
 ************************************************************************ */

use std::{
    collections::{HashMap, HashSet},
    io,
    sync::{Arc, Mutex},
};

use arc_swap::ArcSwap;
use iomgr::IOBuffer;

use super::{
    chunk::Chunk, 
    chunk_selector::{ChunkSelector, ChunkSelectorType, RoundRobinChunkSelector, MostAvailableSpaceSelector, RandomChunkSelector, OnlyOneChunkSelector},
    device_metadata::*, 
    physical_dev::PhysicalDev
};
use crate::{
    blkalloc::BlkAllocator,
    common::{BlkAllocHints, BlkAllocStatus, BlkId, BlkIds},
};

/// Mutable state of VirtualDev - uses RCU (Read-Copy-Update) for lock-free reads
#[derive(Clone)]
struct VDevMutableState {
    /// Virtual device information
    vdev_info: VDevInfo,
    
    /// Physical devices this vdev uses
    pdevs: HashSet<u32>,
    
    /// All chunks belonging to this vdev (indexed by chunk_id)
    all_chunks: HashMap<u32, Arc<Chunk>>,
    
    /// Stream ID to chunks mapping (only populated for dynamic vdevs with streams)
    stream_chunks: HashMap<u64, Vec<u32>>,
    
    /// Total number of chunks
    total_chunk_num: u64,
}

/// Virtual Device - Provides RAID-like striping across multiple physical devices
/// 
/// This is a simplified initial port. Full block allocation, chunk selection, and
/// advanced I/O features will be added incrementally.
pub struct VirtualDev {
    /// Name of the virtual device
    name: String,
    
    /// Mutex for serializing concurrent expand() calls only
    /// Does NOT protect reads - RCU provides lock-free reads
    expand_mutex: Mutex<()>,
    
    /// Mutable state using RCU pattern (arc-swap)
    /// Reads: ~1-2ns (atomic load), Writes: clone + atomic swap
    mutable_state: ArcSwap<VDevMutableState>,

    /// Chunk selector - storage type depends on VDevSizeType
    /// Static: Direct access, zero overhead
    /// Dynamic: RwLock protected, minimal overhead
    chunk_selector: super::chunk_selector::ChunkSelector,
    
    // ===== Immutable cached fields from vdev_info (avoid atomic loads on hot paths) =====
    /// Virtual device ID (immutable)
    vdev_id: u32,
    
    /// Device type (immutable)
    hs_dev_type: HSDevType,
    
    /// Block size (immutable, accessed frequently)
    blk_size: u32,
    
    /// Multi-pdev choice strategy (immutable)
    multi_pdev_choice: MultiPDevOpts,
    
    /// VDev size type (immutable)
    size_type: VDevSizeType,
    
    /// Block allocator type (immutable)
    allocator_type: BlkAllocatorType,
    
    /// Chunk selector type (immutable)
    chunk_selector_type: ChunkSelectorType,

    /// Use slab allocator (immutable)
    use_slab_allocator: bool,
}

/// Virtual device parameters for creation
#[derive(Debug, Clone)]
pub struct VDevParameters {
    pub vdev_name: String,
    pub vdev_size: u64,
    pub num_chunks: u32,
    pub chunk_size: u64,
    pub blk_size: u32,
    pub dev_type: HSDevType,
    pub num_mirrors: u32,
    pub alloc_type: BlkAllocatorType,
    pub chunk_sel_type: ChunkSelectorType,
    pub multi_pdev_opts: MultiPDevOpts,
    pub size_type: VDevSizeType,
}

/// Multi-physical device options
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultiPDevOpts {
    AllPDevStriped,
    AllPDevMirrored,
    SingleFirstPDev,
    SingleRandomPDev,
}

/// VDev size type
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VDevSizeType {
    Static,
    Dynamic,
}

impl VDevSizeType {
    pub fn to_u8(self) -> u8 {
        match self {
            VDevSizeType::Static => 0,
            VDevSizeType::Dynamic => 1,
        }
    }
}

/// Block allocator type enumeration
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlkAllocatorType {
    None,
    Fixed,
    Varsize,
    Append,
}

impl BlkAllocatorType {
    pub fn from_u8(val: u8) -> Self {
        match val {
            0 => BlkAllocatorType::None,
            1 => BlkAllocatorType::Fixed,
            2 => BlkAllocatorType::Varsize,
            3 => BlkAllocatorType::Append,
            _ => BlkAllocatorType::None,
        }
    }

    pub fn to_u8(self) -> u8 {
        self as u8
    }
}

// Note: ChunkSelectorType moved to chunk_selector.rs
// Note: BlkId, BlkAllocStatus, and BlkAllocHints are now imported from crate::common

impl VirtualDev {
    /// Create a new VirtualDev with chunks allocated across physical devices
    pub async fn create<F>(
        mut vparam: VDevParameters,
        vdev_id: u32,
        pdevs: &[Arc<PhysicalDev>],
        mut allocate_chunk_id: F,
    ) -> io::Result<Self>
    where
        F: FnMut() -> Option<u32>,
    {
        // Validate we have physical devices
        if pdevs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Unable to find any pdevs for given vdev type, can't create vdev",
            ));
        }

        // Validate blk_size is multiple of pdev align_size
        let align_size = pdevs[0].align_size();
        if vparam.blk_size % align_size != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("blk_size {} should be multiple of pdev align_size {}", vparam.blk_size, align_size),
            ));
        }

        // Pick physical devices based on multi_pdev_opts
        // This returns a new Vec containing only the selected pdevs
        let selected_pdevs = Self::pick_pdevs(pdevs, vparam.multi_pdev_opts)?;

        // Early return: Create empty VirtualDev (typically for dynamic expansion)
        if vparam.num_chunks == 0 {
            println!("New Virtual Dev={} with id={} type={:?} (no initial chunks)",
                vparam.vdev_name, vdev_id, vparam.size_type);
            
            let mut vdev_info = VDevInfo {
                vdev_id,
                vdev_size: 0,  // Will grow if dynamic
                num_mirrors: vparam.num_mirrors,
                blk_size: vparam.blk_size,
                num_primary_chunks: 0,
                chunk_size: vparam.chunk_size as u32,
                size_type: vparam.size_type.to_u8(),
                slot_allocated: 0x01,
                failed: 0x00,
                hs_dev_type: vparam.dev_type.to_u8(),
                multi_pdev_choice: vparam.multi_pdev_opts as u8,
                name: [0u8; 64],
                checksum: 0,
                alloc_type: vparam.alloc_type.to_u8(),
                chunk_sel_type: vparam.chunk_sel_type.to_u8(),
                use_slab_allocator: 0,
                padding: [0u8; 154],
                user_private: [0u8; 256],
            };
            vdev_info.set_name(&vparam.vdev_name);
            vdev_info.compute_checksum();

            return Ok(Self {
                name: vdev_info.get_name(),
                vdev_id: vdev_info.vdev_id,
                hs_dev_type: vparam.dev_type,
                blk_size: vdev_info.blk_size,
                multi_pdev_choice: vparam.multi_pdev_opts,
                size_type: vparam.size_type,
                allocator_type: BlkAllocatorType::from_u8(vdev_info.alloc_type),
                chunk_selector_type: ChunkSelectorType::from_u8(vdev_info.chunk_sel_type),
                use_slab_allocator: vdev_info.use_slab_allocator != 0,
                expand_mutex: Mutex::new(()),
                mutable_state: ArcSwap::from_pointee(VDevMutableState {
                    vdev_info,
                    pdevs: HashSet::new(),
                    all_chunks: HashMap::new(),
                    stream_chunks: HashMap::new(),
                    total_chunk_num: 0,
                }),
                chunk_selector: super::chunk_selector::ChunkSelector::new(vparam.size_type),
            });
        }

        // Normal path: Create VirtualDev with initial chunks
        let input_vdev_size = vparam.vdev_size;
        Self::adjust_vdev_params(&mut vparam)?;

        println!("New Virtual Dev={} of size={} with id={} multi_pdev_opts={:?}. \
            Params: VDev_Size={} Num_pdevs={} Total_chunks={} Chunk_Size={}",
            vparam.vdev_name, input_vdev_size, vdev_id, vparam.multi_pdev_opts,
            vparam.vdev_size, selected_pdevs.len(), vparam.num_chunks, vparam.chunk_size);

        // Create VDevInfo (on-disk format)
        let mut vdev_info = VDevInfo {
            vdev_id,
            vdev_size: vparam.vdev_size,
            num_mirrors: vparam.num_mirrors,
            blk_size: vparam.blk_size,
            num_primary_chunks: vparam.num_chunks,
            chunk_size: vparam.chunk_size as u32, // Convert u64 to u32 for on-disk format
            size_type: vparam.size_type.to_u8(),
            slot_allocated: 0x01, // Mark as allocated
            failed: 0x00,
            hs_dev_type: vparam.dev_type.to_u8(),
            multi_pdev_choice: vparam.multi_pdev_opts as u8,
            name: [0u8; 64],
            checksum: 0,
            alloc_type: vparam.alloc_type.to_u8(),
            chunk_sel_type: vparam.chunk_sel_type.to_u8(),
            use_slab_allocator: 0, // TODO: Add to parameters
            padding: [0u8; 154],
            user_private: [0u8; 256],
        };
        vdev_info.set_name(&vparam.vdev_name);
        vdev_info.compute_checksum();

        // Create VirtualDev instance
        let mut vdev = Self {
            name: vdev_info.get_name(),
            vdev_id: vdev_info.vdev_id,
            hs_dev_type: vparam.dev_type,
            blk_size: vdev_info.blk_size,
            multi_pdev_choice: vparam.multi_pdev_opts,
            size_type: vparam.size_type,
            allocator_type: BlkAllocatorType::from_u8(vdev_info.alloc_type),
            chunk_selector_type: ChunkSelectorType::from_u8(vdev_info.chunk_sel_type),
            use_slab_allocator: vdev_info.use_slab_allocator != 0,
            expand_mutex: Mutex::new(()),
            mutable_state: ArcSwap::from_pointee(VDevMutableState {
                vdev_info,
                pdevs: HashSet::new(),
                all_chunks: HashMap::new(),
                stream_chunks: HashMap::new(),
                total_chunk_num: 0,
            }),
            chunk_selector: super::chunk_selector::ChunkSelector::new(vparam.size_type),
        };

        // Calculate total size of all selected pdevs
        let total_type_size: u64 = selected_pdevs.iter().map(|p| p.data_size()).sum();
        println!("Total size of type {:?} is {}", vparam.dev_type, total_type_size);

        let mut total_created_chunks = 0u32;

        // Distribute chunks across pdevs based on their capacity
        for pdev_arc in selected_pdevs.iter() {
            if total_created_chunks >= vparam.num_chunks {
                break;
            }
            let pdev_data_size = pdev_arc.data_size();
            let total_chunk_num_in_pdev =
                (vparam.num_chunks as f64 * (pdev_data_size as f64 / total_type_size as f64)) as u32;

            if vparam.num_chunks < total_chunk_num_in_pdev {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("Chunks in pdev {} is {}, larger than total chunks {}",
                        pdev_arc.get_devname(), total_chunk_num_in_pdev, vparam.num_chunks
                    ),
                ));
            }

            println!("{} chunks created on pdev {} for vdev {}, pdev data size is {}",
                total_chunk_num_in_pdev, pdev_arc.get_devname(), vparam.vdev_name, pdev_data_size);

            // Allocate chunk IDs
            let mut chunk_ids = Vec::new();
            for _ in 0..total_chunk_num_in_pdev {
                match allocate_chunk_id() {
                    Some(id) => chunk_ids.push(id),
                    None => {
                        return Err(io::Error::new(io::ErrorKind::OutOfMemory, 
                            "System has no room for additional chunks"))
                    }
                }
            }

            let chunks: Vec<Arc<Chunk>> = pdev_arc.create_chunks(&chunk_ids, vdev_id, vparam.chunk_size, /*stream_id=*/0).await?;
            for chunk in chunks.into_iter() {
                vdev.add_chunk(chunk)?;
            }

            total_created_chunks += total_chunk_num_in_pdev;
        }

        println!("{} chunks created for vdev {}, expected {}", total_created_chunks, vparam.vdev_name, 
               vparam.num_chunks);

        // Create chunk selector now that all chunks are added
        vdev.create_chunk_selector();

        // Construct block allocators for all chunks (fresh creation). Let the blk allocator allocate the buffer
        let all_chunks = vdev.mutable_state.load().all_chunks.clone();
        for (_chunk_id, chunk) in &all_chunks {
            vdev.construct_blk_allocator(chunk, None)?;
        }

        // Write vdev_info to super block on all pdevs
        // VDevInfo is #[repr(C, packed)] so we can safely cast to bytes
        let vinfo_bytes = unsafe {
            std::slice::from_raw_parts(
                &vdev.vdev_info as *const VDevInfo as *const u8,
                std::mem::size_of::<VDevInfo>(),
            )
        };
        let mut vinfo_buf = IOBuffer::new(VDevInfo::SIZE);
        vinfo_buf.as_mut_slice()[..VDevInfo::SIZE].copy_from_slice(vinfo_bytes);

        let vdev_offset = HsSuperBlk::vdev_sb_offset() + (vdev_id as u64) * (VDevInfo::SIZE as u64);
        for pdev_arc in selected_pdevs.iter() {
            pdev_arc.write_super_block(&vinfo_buf, vdev_offset).await?;
        }

        println!("Virtual Dev={} of size={} successfully created", vparam.vdev_name, vparam.vdev_size);
        Ok(vdev)
    }

    /// Load an existing VirtualDev from disk (recovery)
    /// Chunks should be added via add_chunk() after calling this
    /// Call create_chunk_selector() after all chunks are added
    pub fn load(vdev_info: VDevInfo) -> Self {
        let size_type = if vdev_info.size_type == VDevSizeType::Dynamic.to_u8() {
            VDevSizeType::Dynamic
        } else {
            VDevSizeType::Static
        };
        
        let multi_pdev_choice = match vdev_info.multi_pdev_choice {
            0 => MultiPDevOpts::AllPDevStriped,
            1 => MultiPDevOpts::AllPDevMirrored,
            2 => MultiPDevOpts::SingleFirstPDev,
            3 => MultiPDevOpts::SingleRandomPDev,
            _ => MultiPDevOpts::SingleFirstPDev,
        };
        
        Self {
            name: vdev_info.get_name(),
            vdev_id: vdev_info.vdev_id,
            hs_dev_type: HSDevType::from_u8(vdev_info.hs_dev_type),
            blk_size: vdev_info.blk_size,
            multi_pdev_choice,
            size_type,
            allocator_type: BlkAllocatorType::from_u8(vdev_info.alloc_type),
            chunk_selector_type: ChunkSelectorType::from_u8(vdev_info.chunk_sel_type),
            use_slab_allocator: vdev_info.use_slab_allocator != 0,
            expand_mutex: Mutex::new(()),
            mutable_state: ArcSwap::from_pointee(VDevMutableState {
                vdev_info,
                pdevs: HashSet::new(),
                all_chunks: HashMap::new(),
                stream_chunks: HashMap::new(),
                total_chunk_num: 0,
            }),
            chunk_selector: super::chunk_selector::ChunkSelector::new(size_type),
        }
    }

    //
    // ================ Initialization Helper Internal Methods ================
    //

    /// Create a chunk selector based on the selector type
    /// Must be called after all chunks are added
    ///
    /// Optimization: Automatically uses OnlyOneChunkSelector for single-chunk vdevs,
    /// regardless of requested type. This is the most common case in homestore deployments
    /// and avoids any overhead from random/modulo/indexing operations.
    pub fn create_chunk_selector(&self) {
        let chunks: Vec<Arc<Chunk>> = self.mutable_state.load().all_chunks.values().cloned().collect();
        
        // Optimization: Use OnlyOneChunkSelector for single chunk (most common case)
        if chunks.len() == 1 {
            self.chunk_selector.update(Box::new(OnlyOneChunkSelector::new(chunks)));
            return;
        }
        
        let selector: Box<dyn super::chunk_selector::ChunkSelectorInner> = match self.chunk_selector_type {
            ChunkSelectorType::RoundRobin => {
                Box::new(RoundRobinChunkSelector::new(chunks))
            }
            ChunkSelectorType::Random => {
                Box::new(RandomChunkSelector::new(chunks))
            }
            ChunkSelectorType::MostAvailableSpace => {
                Box::new(MostAvailableSpaceSelector::new(chunks))
            }
            ChunkSelectorType::OnlyOne => {
                Box::new(OnlyOneChunkSelector::new(chunks))
            }
            ChunkSelectorType::Custom => {
                // For now, use MostAvailableSpace for Custom
                // TODO: Allow custom selector registration
                Box::new(MostAvailableSpaceSelector::new(chunks))
            }
        };
        
        self.chunk_selector.update(selector);
    }

    /// Expand VirtualDev by adding a new chunk
    /// 
    /// Returns the newly created chunk so caller can create metablks.
    /// Only works for Dynamic vdevs.
    /// 
    /// # Arguments
    /// * `stream_id` - Stream ID to assign to this chunk (must be non-zero)
    /// * `chunk_size` - Size of chunk to allocate
    /// * `pdevs` - Physical devices to allocate from
    /// * `allocate_chunk_id` - Function to allocate next chunk ID
    pub async fn expand(
        &self,
        stream_id: u64,
        chunk_size: u64,
        pdevs: &[Arc<PhysicalDev>],
        mut allocate_chunk_id: impl FnMut() -> Option<u32>,
    ) -> io::Result<Arc<Chunk>> {
        // Serialize concurrent expand() calls
        let _guard = self.expand_mutex.lock().unwrap();
        
        // RCU Step 1: Load current state (atomic pointer load - fast!)
        let old_state = self.mutable_state.load_full();
        
        // Check that this is a dynamic vdev (using cached field - no atomic load!)
        if self.size_type != VDevSizeType::Dynamic {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "Cannot expand static vdev"));
        }
        
        if stream_id == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput,
                "stream_id cannot be 0 (reserved for unassigned chunks)"));
        }
        
        // Allocate chunk ID
        let chunk_id = allocate_chunk_id().ok_or_else(|| {
            io::Error::new(io::ErrorKind::OutOfMemory, "System has no room for additional chunks")
        })?;
        
        // Pick physical device using multi_pdev_opts strategy (cached field - no atomic load!)
        let selected_pdevs = Self::pick_pdevs(pdevs, self.multi_pdev_choice)?;
        let pdev = selected_pdevs.get(0).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "No physical devices available")
        })?;
        
        // RCU Step 2: Create chunk (async operation, no state held)
        let chunks = pdev.create_chunks(
            &[chunk_id], 
            self.vdev_id,  // Use cached field - no atomic load!
            chunk_size,
            stream_id,
        ).await?;
        
        let chunk = chunks.into_iter().next().ok_or_else(|| {
            io::Error::new(io::ErrorKind::Other, "Failed to create chunk")
        })?;
        
        // Construct block allocator for the new chunk
        self.construct_blk_allocator(&chunk, None)?;
        
        // RCU Step 3: Clone old state and modify
        let mut new_state = (*old_state).clone();
        
        // Add chunk to state
        let pdev_id = chunk.info().vdev_id;
        new_state.pdevs.insert(pdev_id);
        new_state.all_chunks.insert(chunk_id, chunk.clone());
        new_state.total_chunk_num += 1;
        
        // Update stream_chunks mapping
        new_state.stream_chunks
            .entry(stream_id)
            .or_insert_with(Vec::new)
            .push(chunk_id);
        
        // Update VDevInfo
        new_state.vdev_info.num_primary_chunks += 1;
        new_state.vdev_info.vdev_size += chunk_size;
        
        // Update chunk selector
        let chunks_vec: Vec<Arc<Chunk>> = new_state.all_chunks.values().cloned().collect();
        let selector: Box<dyn super::chunk_selector::ChunkSelectorInner> = if chunks_vec.len() == 1 {
            Box::new(OnlyOneChunkSelector::new(chunks_vec))
        } else {
            match self.chunk_selector_type {
                ChunkSelectorType::RoundRobin => Box::new(RoundRobinChunkSelector::new(chunks_vec)),
                ChunkSelectorType::Random => Box::new(RandomChunkSelector::new(chunks_vec)),
                ChunkSelectorType::MostAvailableSpace => Box::new(MostAvailableSpaceSelector::new(chunks_vec)),
                ChunkSelectorType::OnlyOne => Box::new(OnlyOneChunkSelector::new(chunks_vec)),
                ChunkSelectorType::Custom => Box::new(MostAvailableSpaceSelector::new(chunks_vec)),
            }
        };
        self.chunk_selector.update(selector);
        
        // RCU Step 4: Atomic swap (one atomic operation!)
        // RCU Step 4: Atomic swap (one atomic operation!)
        let new_vdev_size = new_state.vdev_info.vdev_size;
        self.mutable_state.store(Arc::new(new_state));
        
        println!("VirtualDev '{}': Expanded with chunk {} (size={}) for stream {} (new vdev_size={})", 
                 self.name, chunk_id, chunk_size, stream_id, new_vdev_size);
        
        Ok(chunk)
    }
    
    /// Get chunks for a specific stream
    pub fn get_stream_chunks(&self, stream_id: u64) -> Option<Vec<u32>> {
        self.mutable_state.load().stream_chunks.get(&stream_id).cloned()
    }
    
    /// Get all streams and their chunks
    pub fn get_all_stream_chunks(&self) -> HashMap<u64, Vec<u32>> {
        self.mutable_state.load().stream_chunks.clone()
    }

    /// Pick physical devices based on multi_pdev_opts
    /// Returns a new Vec containing the selected pdevs
    fn pick_pdevs(
        pdevs: &[Arc<PhysicalDev>],
        multi_pdev_opts: MultiPDevOpts,
    ) -> io::Result<Vec<Arc<PhysicalDev>>> {
        if pdevs.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "No pdevs available"));
        }

        let total_pdevs = pdevs.len();

        // Determine which indices to select
        let indices: Vec<usize> = match multi_pdev_opts {
            MultiPDevOpts::AllPDevStriped => {
                // Use all pdevs for striping
                (0..pdevs.len()).collect()
            }
            MultiPDevOpts::AllPDevMirrored => {
                return Err(io::Error::new(io::ErrorKind::Unsupported, "AllPDevMirrored is not yet supported"));
            }
            MultiPDevOpts::SingleFirstPDev => {
                // Use only the first pdev
                vec![0]
            }
            MultiPDevOpts::SingleRandomPDev => {
                // Pick a random pdev
                use std::time::{SystemTime, UNIX_EPOCH};
                let seed = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64;
                let random_idx = (seed % pdevs.len() as u64) as usize;
                vec![random_idx]
            }
        };

        println!("Selected {} pdev(s) out of {} for multi_pdev_opts={:?}", indices.len(), total_pdevs, multi_pdev_opts);

        // Build the selected pdevs vector by cloning Arc pointers
        let selected: Vec<Arc<PhysicalDev>> = indices
            .iter()
            .map(|&idx| Arc::clone(&pdevs[idx]))
            .collect();

        Ok(selected)
    }

    /// Adjust vdev parameters based on size_type
    fn adjust_vdev_params(vparam: &mut VDevParameters) -> io::Result<()> {
        const MIN_CHUNK_SIZE: u64 = 16 * 1024 * 1024; // 16MB
        const MAX_CHUNKS_IN_SYSTEM: u32 = 65535;

        let max_num_chunks = std::cmp::min((vparam.vdev_size / MIN_CHUNK_SIZE) as u32, MAX_CHUNKS_IN_SYSTEM);

        let input_vdev_size = vparam.vdev_size;

        // Adjust parameters (assuming static size type)
        if vparam.vdev_size == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "Vdev size can't be 0"));
        }

        if vparam.num_chunks != 0 {
            // Calculate chunk_size from num_chunks
            let input_num_chunks = vparam.num_chunks;
            let min_num_chunks = (vparam.vdev_size - 1) / (Chunk::MAX_CHUNK_SIZE as u64) + 1;
            vparam.num_chunks = std::cmp::max(vparam.num_chunks, min_num_chunks as u32);
            vparam.num_chunks = std::cmp::min(vparam.num_chunks, max_num_chunks);

            if input_num_chunks != vparam.num_chunks {
                println!(
                    "{} Virtual device attempted with num_chunks={}, adjusted to {}",
                    vparam.vdev_name, input_num_chunks, vparam.num_chunks
                );
            }

            // Ensure chunk_size % blk_size == 0
            vparam.vdev_size = (vparam.vdev_size / (vparam.num_chunks as u64 * vparam.blk_size as u64))
                * (vparam.num_chunks as u64 * vparam.blk_size as u64);
            if input_vdev_size != vparam.vdev_size {
                println!(
                    "{} Virtual device size adjusted from {} to {}",
                    vparam.vdev_name, input_vdev_size, vparam.vdev_size
                );
            }
            vparam.chunk_size = vparam.vdev_size / vparam.num_chunks as u64;
        } else if vparam.chunk_size != 0 {
            // Calculate num_chunks from chunk_size
            let input_chunk_size = vparam.chunk_size;
            vparam.chunk_size = std::cmp::max(vparam.chunk_size, MIN_CHUNK_SIZE);
            vparam.chunk_size = ((vparam.chunk_size + vparam.blk_size as u64 - 1) / vparam.blk_size as u64)
                * vparam.blk_size as u64;
            if input_chunk_size != vparam.chunk_size {
                println!(
                    "{} Virtual device chunk_size adjusted from {} to {}",
                    vparam.vdev_name, input_chunk_size, vparam.chunk_size
                );
            }

            vparam.vdev_size = (vparam.vdev_size / vparam.chunk_size) * vparam.chunk_size;
            if input_vdev_size != vparam.vdev_size {
                println!(
                    "{} Virtual device size adjusted from {} to {}",
                    vparam.vdev_name, input_vdev_size, vparam.vdev_size
                );
            }

            vparam.num_chunks = (vparam.vdev_size / vparam.chunk_size) as u32;
        } else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Both num_chunks and chunk_size can't be zero for vdev",
            ));
        }

        // Sanity checks
        const MIN_CHUNK_SIZE_CHECK: u64 = 16 * 1024 * 1024; // 16MB
        if vparam.vdev_size % vparam.chunk_size != 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "vdev_size should be multiple of chunk_size"));
        }
        if vparam.chunk_size % vparam.blk_size as u64 != 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "chunk_size should be multiple of blk_size"));
        }
        if vparam.chunk_size < MIN_CHUNK_SIZE_CHECK {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "chunk_size should be >= min_chunk_size"));
        }
        if vparam.num_chunks > max_num_chunks {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "num_chunks should be <= max_num_chunks"));
        }

        Ok(())
    }

    /// Construct a block allocator instance and attach it to the chunk
    fn construct_blk_allocator(&self, chunk: &Arc<Chunk>, buffer: Option<IOBuffer>) -> io::Result<()> {
        use iomgr::iomgr;

        use crate::blkalloc::{
            fixed_blk_allocator::FixedBlkAllocator,
            varsize_blk_allocator::{VarsizeBlkAllocConfig, VarsizeBlkAllocator},
            BlkAllocConfig,
        };

        let chunk_id = chunk.chunk_id();
        let chunk_size = chunk.info().chunk_size;
        let vblock_size = self.block_size();

        // Get physical device properties through chunk
        // TODO: We need to get PhysicalDev from chunk to access optimal_page_size and align_size
        // For now, use hardcoded values as placeholders
        let _ppage_sz = 4096u32; // Placeholder - should be chunk->physical_dev()->optimal_page_size()
        let align_sz = 512u32; // Placeholder - should be chunk->physical_dev()->align_size()

        let num_reactors = iomgr().num_reactors() as u32;       
        // Auto recovery is determined by whether buffer is provided
        let is_auto_recovery = buffer.is_some();

        let allocator: Box<dyn BlkAllocator> = match self.allocator_type {
            BlkAllocatorType::Fixed => {
                let name = format!("fixed_chunk_{}", chunk_id);
                let cfg = BlkAllocConfig::new(
                    vblock_size, align_sz, chunk_size, is_auto_recovery, // persistent
                    name, 1, // num_segments - Fixed allocator uses 1
                );

                let allocator = FixedBlkAllocator::new(&cfg, buffer, chunk_id as u16, num_reactors)
                    .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;

                Box::new(allocator)
            }
            BlkAllocatorType::Varsize => {
                let name = format!("varsize_chunk_{}", chunk_id);

                // Determine if we should use slabs
                // TODO: Add is_data_drive_hdd() check similar to C++ line 71
                let use_slabs = self.use_slab_allocator;

                // Varsize-specific config
                let nsegments = 1u32; // Placeholder - may need to be configurable
                let max_cache_blks_per_slab = 256; // Placeholder
                let sweep_min_free_pct = 10u8; // Placeholder
                let max_slab_cache_entries = 1024; // Placeholder
                let enable_slab_allocation = use_slabs;

                let base_cfg =
                    BlkAllocConfig::new(vblock_size, align_sz, chunk_size, is_auto_recovery, name, nsegments);

                let cfg = VarsizeBlkAllocConfig::new(
                    base_cfg,
                    nsegments,
                    max_cache_blks_per_slab,
                    use_slabs,
                    sweep_min_free_pct,
                    max_slab_cache_entries,
                    enable_slab_allocation,
                );

                let allocator = VarsizeBlkAllocator::new(cfg, buffer, chunk_id as u16, num_reactors)
                    .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;

                Box::new(allocator)
            }
            BlkAllocatorType::Append => {
                // TODO: Implement AppendBlkAllocator
                // For now, return error
                return Err(io::Error::new(io::ErrorKind::Unsupported, "AppendBlkAllocator not yet implemented"));
            }
            BlkAllocatorType::None => {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "Cannot create allocator with type None"));
            }
        };

        // Attach the allocator to the chunk
        chunk.set_block_allocator(allocator);

        Ok(())
    }
      
    //
    // ================ Chunk Management Helper Internal Methods ================
    //
    
    /// Add a chunk to this virtual device (without allocator)
    /// Note: In create() flow, allocators are automatically constructed after all chunks are added
    /// In load() flow, call load_blk_allocator() with recovery buffers after all chunks are added
    pub fn add_chunk(&self, chunk: Arc<Chunk>) -> io::Result<()> {
        let chunk_id = chunk.chunk_id();
        let pdev_id = chunk.info().vdev_id;
        let stream_id = chunk.info().stream_id;
        
        // RCU Step 1: Load current state
        let old_state = self.mutable_state.load_full();
        
        // RCU Step 2: Clone and modify
        let mut new_state = (*old_state).clone();
        
        new_state.pdevs.insert(pdev_id);
        new_state.all_chunks.insert(chunk_id, chunk);
        new_state.total_chunk_num += 1;
        
        // Update stream_chunks mapping for non-zero stream_ids
        if stream_id != 0 {
            new_state.stream_chunks
                .entry(stream_id)
                .or_insert_with(Vec::new)
                .push(chunk_id);
        }
        
        // RCU Step 3: Store new state
        self.mutable_state.store(Arc::new(new_state));

        Ok(())
    }

    /// Attach block allocators to all chunks in this virtual device
    /// This should be called when the upper layer virtual device is loaded
    ///
    /// # Arguments
    /// * `buffer` - Optional IOBuffer containing persisted allocator state for recovery
    ///              None for fresh format (creates new allocators)
    /// Load block allocators from disk for recovery
    /// Takes a map of chunk_id -> IOBuffer with allocator state
    pub fn load_blk_allocator(&self, chunk_buffers: Option<HashMap<u32, IOBuffer>>) -> io::Result<()> {
        // Load current chunks (RCU read - fast!)
        let chunks = self.mutable_state.load().all_chunks.clone();
        
        // Process ALL chunks - use buffer if available, otherwise construct fresh allocator
        let mut buffers = chunk_buffers;
        for chunk in chunks.values() {
            let chunk_id = chunk.chunk_id();
            let buffer = buffers.as_mut().and_then(|b| b.remove(&chunk_id));
            
            // Chunk has data if buffer is Some, otherwise construct fresh allocator
            self.construct_blk_allocator(chunk, buffer)?;
        }
    
        Ok(())
    }
    
    /// Remove a chunk from this virtual device
    pub fn remove_chunk(&self, chunk_id: u32) -> io::Result<()> {
        // RCU Step 1: Load current state
        let old_state = self.mutable_state.load_full();
        
        // Check if chunk exists
        let chunk = old_state.all_chunks.get(&chunk_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, 
                format!("Chunk {} not found", chunk_id)))?;
        
        // RCU Step 2: Clone and modify
        let mut new_state = (*old_state).clone();
        
        new_state.all_chunks.remove(&chunk_id);
        new_state.total_chunk_num -= 1;
        
        // Update VDevInfo
        let chunk_size = chunk.info().chunk_size;
        new_state.vdev_info.num_primary_chunks -= 1;
        new_state.vdev_info.vdev_size -= chunk_size;
        
        // Update stream_chunks mapping if needed
        let stream_id = chunk.info().stream_id;
        if stream_id != 0 {
            if let Some(chunks) = new_state.stream_chunks.get_mut(&stream_id) {
                chunks.retain(|&id| id != chunk_id);
                if chunks.is_empty() {
                    new_state.stream_chunks.remove(&stream_id);
                }
            }
        }
        
        // RCU Step 3: Store new state
        self.mutable_state.store(Arc::new(new_state));
        
        Ok(())
    }

    //
    // ================ I/O Operations ================
    //

    /// Write data to a block ID
    pub async fn write(&self, buf: &IOBuffer, bid: &BlkId) -> io::Result<()> {
        let (dev_offset, chunk) = self.to_dev_offset(bid)?;
        let pdev = chunk.physical_dev();
        
        println!("Writing to device: pdev_id={}, offset={}, size={}", 
            pdev.pdev_id(), dev_offset, buf.len());
        
        pdev.write(buf, dev_offset).await
    }

    /// Read data from a block ID
    pub async fn read(&self, buf: IOBuffer, bid: &BlkId) -> (io::Result<usize>, IOBuffer) {
        match self.to_dev_offset(bid) {
            Ok((dev_offset, chunk)) => {
                let pdev = chunk.physical_dev();
                pdev.read(buf, dev_offset).await
            }
            Err(e) => (Err(e), buf),
        }
    }

    /// Write multiple buffers (vectored I/O) to a block ID
    pub async fn writev(&self, buffers: Vec<IOBuffer>, bid: &BlkId) -> io::Result<()> {
        let (dev_offset, chunk) = self.to_dev_offset(bid)?;
        let pdev = chunk.physical_dev();
        
        let total_size: usize = buffers.iter().map(|b| b.len()).sum();
        println!("Writing vectored to device: pdev_id={}, offset={}, total_size={}", 
            pdev.pdev_id(), dev_offset, total_size);
        
        pdev.writev(buffers, dev_offset).await
    }

    /// Read multiple buffers (vectored I/O) from a block ID
    pub async fn readv(&self, buffers: Vec<IOBuffer>, bid: &BlkId) -> (io::Result<usize>, Vec<IOBuffer>) {
        match self.to_dev_offset(bid) {
            Ok((dev_offset, chunk)) => {
                let pdev = chunk.physical_dev();
                pdev.readv(buffers, dev_offset).await
            }
            Err(e) => (Err(e), buffers),
        }
    }

    /// Format the virtual device asynchronously (placeholder)
    /// Format the virtual device by writing zeros to all chunks
    /// 
    /// This efficiently zeros out all chunks in parallel using the underlying
    /// physical device's write_zero (which may use BLKZEROOUT ioctl for block devices).
    pub async fn format(&self) -> io::Result<()> {
        use futures::future::join_all;
        
        // Load chunks (RCU read - fast!)
        let all_chunks = self.mutable_state.load().all_chunks.clone();
        println!("Formatting VirtualDev {} with {} chunks", self.name, all_chunks.len());
        
        // Collect all write_zero futures
        let mut write_futures = Vec::new();
        
        for (&chunk_id, chunk) in &all_chunks {
            let pdev = chunk.physical_dev().clone();
            let chunk_size = chunk.info().chunk_size;
            let start_offset = chunk.start_offset();
            
            println!("Writing zeros for chunk: {}, size: {}, offset: {}", 
                chunk_id, chunk_size, start_offset);
            
            // Create future for this chunk's write_zero
            write_futures.push(async move {
                pdev.write_zero(chunk_size, start_offset).await
            });
        }
        
        // Wait for all write_zero operations to complete in parallel
        let results = join_all(write_futures).await;
        
        // Check if any failed
        for (idx, result) in results.iter().enumerate() {
            if let Err(e) = result {
                eprintln!("Error formatting chunk {}: {}", idx, e);
                return Err(io::Error::new(
                    io::ErrorKind::Other,
                    format!("Failed to format chunk {}: {}", idx, e)
                ));
            }
        }
        
        println!("VirtualDev {} formatted successfully", self.name);
        Ok(())
    }

    /// Fsync all physical devices used by this virtual device
    ///
    /// This flushes all pending writes to disk for all underlying physical devices.
    /// All pdevs are fsynced in parallel for efficiency.
    pub async fn fsync(&self) -> io::Result<()> {
        use futures::future::join_all;
        use std::collections::HashSet;
        
        // Load chunks (RCU read - fast!)
        let all_chunks = self.mutable_state.load().all_chunks.clone();
        
        // Collect unique physical devices from all chunks
        let mut unique_pdevs: HashSet<u32> = HashSet::new();
        let mut pdev_refs: Vec<Arc<PhysicalDev>> = Vec::new();
        
        for chunk in all_chunks.values() {
            let pdev = chunk.physical_dev();
            let pdev_id = pdev.pdev_id();
            
            if unique_pdevs.insert(pdev_id) {
                // First time seeing this pdev
                pdev_refs.push(pdev.clone());
            }
        }
        
        if pdev_refs.is_empty() {
            return Ok(());
        }
        
        println!("Fsyncing {} physical devices for VirtualDev {}", pdev_refs.len(), self.name);
        
        // Optimize for single pdev case
        if pdev_refs.len() == 1 {
            println!("Flushing pdev {}", pdev_refs[0].get_devname());
            return pdev_refs[0].fsync().await;
        }
        
        // Multiple pdevs: fsync all in parallel
        let mut fsync_futures = Vec::new();
        for pdev in &pdev_refs {
            let pdev_clone = pdev.clone();
            let devname = pdev.get_devname().to_string();
            println!("Flushing pdev {}", devname);
            
            fsync_futures.push(async move {
                pdev_clone.fsync().await
            });
        }
        
        // Wait for all fsync operations to complete
        let results = join_all(fsync_futures).await;
        for (idx, result) in results.iter().enumerate() {
            if let Err(e) = result {
                eprintln!("Error fsyncing pdev {}: {}", pdev_refs[idx].get_devname(), e);
                return Err(io::Error::new(
                    io::ErrorKind::Other,
                    format!("Failed to fsync pdev {}: {}", pdev_refs[idx].get_devname(), e)
                ));
            }
        }
        
        println!("VirtualDev {} fsynced successfully", self.name);
        Ok(())
    }

    /// Helper: Convert BlkId to device offset and get the chunk
    /// Returns (dev_offset, chunk_ref) or error if chunk not found
    fn to_dev_offset(&self, bid: &BlkId) -> io::Result<(u64, Arc<Chunk>)> {
        assert!(!bid.is_multi(), "write/read needs individual pieces of blkid - not MultiBlkid");
        
        let chunk_num = bid.chunk_num();
        let chunk = self.mutable_state.load().all_chunks
            .get(&(chunk_num as u32))
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("Chunk {} not found", chunk_num)))?;
        
        let dev_offset = (bid.blk_num() as u64) * (self.block_size() as u64) + chunk.start_offset();
        Ok((dev_offset, chunk))
    }

    //
    // ================ Block Allocation Operations ================
    //

    /// Select a chunk for allocation with retry support
    ///
    /// On first attempt (last_failed_chunk_id = None), uses the chunk selector's strategy.
    /// On retry (last_failed_chunk_id = Some(id)), gets the next chunk after the failed one.
    /// This allows efficient retry across all chunks without external state tracking.
    ///
    /// Returns a cloned Arc<Chunk> (RCU pattern)
    fn select_chunk(&self, nblks: u32, hints: &BlkAllocHints, last_failed_chunk_id: Option<u32>) -> Option<Arc<Chunk>> {
        // If chunk_id_hint is provided, use that specific chunk (no retries)
        if let Some(chunk_id) = hints.chunk_id_hint {
            return self.mutable_state.load().all_chunks.get(&(chunk_id as u32)).cloned();
        }

        match last_failed_chunk_id {
            None => {
                // First attempt: use chunk selector's strategy
                self.chunk_selector.select_chunk(nblks, hints)
            }
            Some(failed_id) => {
                // Retry: get next chunk after the failed one
                self.chunk_selector.get_chunk_after(failed_id)
            }
        }
    }

    /// Allocate a single contiguous block (returns BlkId)
    pub async fn alloc_contiguous(&self, nblks: u32, hints: &BlkAllocHints) -> (BlkAllocStatus, Option<BlkId>) {
        // Ensure hints specify contiguous allocation
        let mut adjusted_hints = hints.clone();
        adjusted_hints.is_contiguous = true;
        
        let (status, blkids) = self.alloc(nblks, &adjusted_hints).await;
        if status == BlkAllocStatus::Success || (status == BlkAllocStatus::Partial && hints.partial_alloc_ok) {
            assert_eq!(blkids.len(), 1, "alloc_contiguous with is_contiguous=true must return exactly 1 BlkId, got {}", blkids.len());
            (status, blkids.first().copied())
        } else {
            (status, None)
        }
    }

    /// Allocate blocks (returns BlkIds)
    ///
    /// Attempts allocation with retries across chunks:
    /// 1. First attempt: uses chunk selector's strategy (round-robin, most-available, etc.)
    /// 2. On failure: retries with next chunks until all exhausted or success
    /// 3. Respects hints.can_look_for_other_chunk and hints.chunk_id_hint
    pub async fn alloc(&self, nblks: u32, hints: &BlkAllocHints) -> (BlkAllocStatus, BlkIds) {
        let mut last_failed_chunk_id: Option<u32> = None;
        let mut attempt = 0u64;
        let max_attempts = if hints.chunk_id_hint.is_some() { 
            1  // No retries for targeted allocation
        } else {
            self.mutable_state.load().total_chunk_num
        };
        
        loop {
            // Select chunk (first attempt or retry)
            let Some(chunk) = self.select_chunk(nblks, hints, last_failed_chunk_id) else {
                return (BlkAllocStatus::SpaceFull, BlkIds::new());
            };
            
            let chunk_id = chunk.chunk_id();
            let allocator = chunk.blk_allocator();
            
            // Allocate from chunk's allocator (async)
            let (status, blkids) = allocator.alloc(nblks as u16, hints).await;
            if status == BlkAllocStatus::Success 
                || (status == BlkAllocStatus::Partial && hints.partial_alloc_ok) {
                return (status, blkids);
            }
            
            // If we can't look for other chunks, stop
            if !hints.can_look_for_other_chunk || hints.chunk_id_hint.is_some() {
                return (status, blkids);
            }
            
            // Retry with next chunk
            attempt += 1;
            if attempt >= max_attempts {
                eprintln!("nblks={} failed to alloc after trying {} chunks", nblks, attempt);
                return (BlkAllocStatus::SpaceFull, BlkIds::new());
            }

            last_failed_chunk_id = Some(chunk_id);
        }
    }

    /// Free a block (async)
    pub async fn free(&self, bid: &BlkId) {
        let chunk_num = bid.chunk_num();
        if let Some(chunk) = self.mutable_state.load().all_chunks.get(&(chunk_num as u32)).cloned() {
            let allocator = chunk.blk_allocator();
            allocator.free(bid).await;
        } else {
            eprintln!("ERROR: Trying to free block in missing chunk {}", chunk_num);
        }
    }

    /// Free multiple blocks (async)
    /// 
    /// Takes a HashMap of chunk_id -> BlkIds to avoid walking the list multiple times.
    /// The caller groups BlkIds by chunk as they build the free list.
    /// This is critical for performance when freeing huge lists of blocks.
    pub async fn free_blks(&self, chunks_to_free: HashMap<u32, BlkIds>) {
        // Load chunks once (RCU read)
        let all_chunks = self.mutable_state.load();
        
        // Dispatch to each chunk's allocator - zero overhead!
        for (chunk_id, chunk_bids) in chunks_to_free {
            if let Some(chunk) = all_chunks.all_chunks.get(&chunk_id) {
                let allocator = chunk.blk_allocator();
                allocator.free_batch(&chunk_bids).await;
            } else {
                eprintln!("ERROR: Trying to free blocks in missing chunk {}", chunk_id);
            }
        }
    }

    /// Commit a block (for persistent allocators)
    pub fn commit_blk(&self, bid: &BlkId) -> BlkAllocStatus {
        let chunk_num = bid.chunk_num();
        let Some(chunk) = self.mutable_state.load().all_chunks.get(&(chunk_num as u32)).cloned() else {
            eprintln!("ERROR: fail to commit_blk: bid {:?}", bid);
            return BlkAllocStatus::InvalidDev;
        };
        
        let allocator = chunk.blk_allocator();
        allocator.schedule_commit(bid)
    }

    /// Check if a block is allocated
    pub async fn is_blk_alloced(&self, blkid: &BlkId) -> bool {
        let chunk_num = blkid.chunk_num() as u32;
        
        if let Some(chunk) = self.mutable_state.load().all_chunks.get(&chunk_num).cloned() {
            let allocator = chunk.blk_allocator();
            // is_thread_safe=true since we might be checking from a different reactor
            allocator.is_blk_alloced(blkid, /*is_thread_safe=*/true).await
        } else {
            eprintln!("ERROR: Checking allocation for block in missing chunk {}", chunk_num);
            false
        }
    }

    //
    // ================ Getters and Setters ================
    //
    
    /// Get virtual device ID (cached, no atomic load)
    pub fn vdev_id(&self) -> u32 { self.vdev_id }
    
    /// Get virtual device name
    pub fn name(&self) -> &str { &self.name }
    
    /// Get block size (cached, no atomic load)
    pub fn block_size(&self) -> u32 { self.blk_size }
    
    /// Get device type (cached, no atomic load)
    pub fn hs_dev_type(&self) -> HSDevType { self.hs_dev_type }
    
    /// Get size type (cached, no atomic load)
    pub fn size_type(&self) -> VDevSizeType { self.size_type }
    
    /// Get virtual device size (mutable, requires atomic load)
    pub fn size(&self) -> u64 { self.mutable_state.load().vdev_info.vdev_size }
    
    /// Get used size (placeholder)
    pub fn used_size(&self) -> u64 {
        // TODO: Track actual used size
        0
    }
    
    /// Get alignment size
    pub fn align_size(&self) -> u32 {
        512 // Common alignment
    }
    
    /// Get available blocks (placeholder)
    pub fn available_blks(&self) -> u64 {
        // TODO: Calculate from allocator
        self.size() / self.block_size() as u64
    }
    
    /// Get number of chunks
    pub fn num_chunks(&self) -> u64 { self.mutable_state.load().vdev_info.num_primary_chunks as u64 }
    
    /// Get all chunks
    pub fn get_chunks(&self) -> Vec<Arc<Chunk>> { self.mutable_state.load().all_chunks.values().cloned().collect() }
    
    /// Get allocator data (bitmap) for a specific chunk
    /// 
    /// This serializes the allocator's state for persistence in metablk.
    /// 
    /// # Arguments
    /// * `chunk_id` - ID of the chunk
    /// 
    /// # Returns
    /// IOBuffer containing the serialized allocator bitmap
    pub fn get_chunk_allocator_data(&self, chunk_id: u32) -> io::Result<iomgr::IOBuffer> {
        use crate::blkalloc::BlkAllocator;
        
        let chunk = self.mutable_state.load().all_chunks
            .get(&chunk_id)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, 
                format!("Chunk {} not found", chunk_id)))?;
        
        let allocator = chunk.blk_allocator();
        
        // Get the serialized allocator data
        // The allocator should provide a method to serialize its state
        allocator.serialize()
    }
}

impl VDevParameters {
    pub fn new() -> Self {
        Self {
            vdev_name: String::new(),
            vdev_size: 0,
            num_chunks: 0,
            chunk_size: 0,
            blk_size: 4096,
            dev_type: HSDevType::Data,
            num_mirrors: 1,
            alloc_type: BlkAllocatorType::Fixed,
            chunk_sel_type: ChunkSelectorType::RoundRobin,
            multi_pdev_opts: MultiPDevOpts::SingleFirstPDev,
            size_type: VDevSizeType::Static,
        }
    }
}

impl Default for VDevParameters {
    fn default() -> Self { Self::new() }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    #[allow(unaligned_references)]
    fn test_vdev_info() {
        let info = VDevInfo::new();
        // Copy values to avoid unaligned references from packed struct
        let vdev_id = info.vdev_id;
        let blk_size = info.blk_size;
        assert_eq!(vdev_id, 0);
        assert_eq!(blk_size, 0); // Default is 0 in device_metadata
    }
    
    #[test]
    fn test_blk_id() {
        // BlkId::new takes (blk_num, nblks, chunk_num) in common/blk.rs
        let blkid = BlkId::new(100, 10, 1);
        assert_eq!(blkid.chunk_num(), 1);
        assert_eq!(blkid.blk_count(), 10);
        assert_eq!(blkid.blk_num(), 100);
        assert!(!blkid.is_multi());
    }
    
    #[test]
    fn test_virtual_dev_load() {
        let info = VDevInfo::new();
        let vdev = VirtualDev::load(info);
        assert_eq!(vdev.num_chunks(), 0);
        assert_eq!(vdev.block_size(), 4096);
    }

    #[test]
    fn test_vdev_parameters() {
        let params = VDevParameters {
            vdev_name: "test_vdev".to_string(),
            vdev_size: 1024 * 1024 * 1024, // 1GB
            num_chunks: 64,
            chunk_size: 0, // Will be calculated
            blk_size: 4096,
            dev_type: HSDevType::Data,
            num_mirrors: 1,
            alloc_type: BlkAllocatorType::Fixed,
            chunk_sel_type: ChunkSelectorType::RoundRobin,
            multi_pdev_opts: MultiPDevOpts::SingleFirstPDev,
        };
        assert_eq!(params.vdev_name, "test_vdev");
        assert_eq!(params.num_chunks, 64);
    }
}
