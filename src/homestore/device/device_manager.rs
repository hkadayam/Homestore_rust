/*********************************************************************************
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

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};

use super::chunk::Chunk;
use super::device_metadata::*;
use super::physical_dev::PhysicalDev;
use super::virtual_dev::{VirtualDev, VDevParameters};
use sisl_rust::bitset::Bitset;

/// Mutable state of DeviceManager protected by a single mutex
struct DeviceManagerState {
    /// All virtual devices (indexed by vdev_name)
    all_vdevs: HashMap<String, Arc<VirtualDev>>,
    
    /// All chunks organized by chunk_id
    chunks: HashMap<u32, Arc<Chunk>>,
    
    /// Bitmap to track chunk IDs
    chunk_id_bm: Bitset,
    
    /// All physical devices indexed by pdev_id
    all_pdevs: HashMap<u32, Arc<PhysicalDev>>,
    
    /// Physical devices organized by type
    pdevs_by_type: HashMap<HSDevType, Vec<Arc<PhysicalDev>>>,
    
    /// Current physical device ID counter
    cur_pdev_id: u32,
    
    /// First block header
    first_blk_hdr: FirstBlockHeader,
    
    /// Is this the first time boot?
    first_time_boot: bool,
    
    /// Are we booting in degraded mode?
    boot_in_degraded_mode: bool,
}

/// Device Manager - manages physical and virtual devices
/// 
/// All mutable state is consolidated in `state` mutex for thread-safe sharing
pub struct DeviceManager {
    /// Device information list (immutable after construction)
    dev_infos: Vec<DevInfo>,
    
    /// Open flags for HDD devices (immutable)
    hdd_open_flags: i32,
    
    /// Open flags for SSD devices (immutable)
    ssd_open_flags: i32,
    
    /// Mutable state protected by a single mutex
    state: Arc<Mutex<DeviceManagerState>>,
}

impl DeviceManager {
    /// Create a new DeviceManager and register it to the global Managers singleton
    /// 
    /// Returns a static reference to the registered manager for convenience
    pub fn new(devs: Vec<DevInfo>) -> io::Result<&'static Self> {
        let first_time_boot = true;
        let first_blk_hdr = FirstBlockHeader::new();
        
        // Check if any device has a valid superblock
        for _dev in &devs {
            // TODO: Read first block from device
            // For now, assume first time boot
        }
        
        let hdd_open_flags = determine_open_flags(IoFlag::BufferedIo);
        let ssd_open_flags = determine_open_flags(IoFlag::DirectIo);
        
        let mgr = Self {
            dev_infos: devs,
            hdd_open_flags,
            ssd_open_flags,
            state: Arc::new(Mutex::new(DeviceManagerState {
                all_vdevs: HashMap::new(),
                chunks: HashMap::new(),
                chunk_id_bm: Bitset::new(MAX_CHUNKS_IN_SYSTEM as u64, 0),
                all_pdevs: HashMap::new(),
                pdevs_by_type: HashMap::new(),
                cur_pdev_id: 0,
                first_blk_hdr,
                first_time_boot,
                boot_in_degraded_mode: false,
            })),
        };
        
        // Register to global Managers singleton
        crate::common::managers::Managers::init_device_mgr(mgr);
        
        // Return reference from global singleton
        Ok(crate::common::managers::device_mgr())
    }
    
    /// Check if this is the first time boot
    pub fn is_first_time_boot(&self) -> bool {
        self.state.lock().unwrap().first_time_boot
    }
    
    /// Check if booting in degraded mode
    pub fn is_boot_in_degraded_mode(&self) -> bool {
        self.state.lock().unwrap().boot_in_degraded_mode
    }
    
    /// Format all devices
    pub async fn format_devices(&self) -> io::Result<()> {
        {
            let mut state = self.state.lock().unwrap();
            state.first_blk_hdr.gen_number += 1;
            state.first_blk_hdr.version = FirstBlockHeader::CURRENT_SUPERBLOCK_VERSION;
            state.first_blk_hdr.num_pdevs = self.dev_infos.len() as u32;
            state.first_blk_hdr.max_vdevs = MAX_VDEVS_IN_SYSTEM;
            state.first_blk_hdr.max_system_chunks = MAX_CHUNKS_IN_SYSTEM;
            state.first_blk_hdr.set_system_uuid(uuid::Uuid::new_v4());
        }
        
        // Format each physical device
        let dev_infos = self.dev_infos.clone();
        for dinfo in &dev_infos {
            let oflags = self.device_open_flags(&dinfo.dev_name);
            
            let pdev_id = {
                let mut state = self.state.lock().unwrap();
                let id = state.cur_pdev_id;
                state.cur_pdev_id += 1;
                id
            };

            let pdev_arc = PhysicalDev::create(dinfo.clone(), oflags, pdev_id).await?;
            let pdev_id = pdev_arc.pdev_id();
            
            // Add to state
            let mut state = self.state.lock().unwrap();
            state.pdevs_by_type
                .entry(dinfo.dev_type)
                .or_insert_with(Vec::new)
                .push(Arc::clone(&pdev_arc));
            state.all_pdevs.insert(pdev_id, pdev_arc);
        }
        
        Ok(())
    }
    
    /// Load existing devices
    pub async fn load_devices(&self) -> io::Result<()> {
        {
            let mut state = self.state.lock().unwrap();
            let num_pdevs = state.first_blk_hdr.num_pdevs;
            if num_pdevs != self.dev_infos.len() as u32 {
                eprintln!(
                    "WARN: Homestore formatted with {} devices, but restarted with {} devices",
                    num_pdevs,
                    self.dev_infos.len()
                );
                state.boot_in_degraded_mode = true;
            }
        }
        
        // Load all physical devices
        let dev_infos = self.dev_infos.clone();
        for dinfo in &dev_infos {
            let oflags = self.device_open_flags(&dinfo.dev_name);
            
            let pdev_id = {
                let mut state = self.state.lock().unwrap();
                let id = state.cur_pdev_id;
                state.cur_pdev_id += 1;
                id
            };

            let pdev_arc = PhysicalDev::load(dinfo.clone(), oflags, pdev_id).await?;
            let pdev_id = pdev_arc.pdev_id();
            
            // Add to state
            let mut state = self.state.lock().unwrap();
            state.pdevs_by_type
                .entry(dinfo.dev_type)
                .or_insert_with(Vec::new)
                .push(Arc::clone(&pdev_arc));
            state.all_pdevs.insert(pdev_id, pdev_arc);
        }
        
        // Load all virtual devices
        self.load_vdevs().await?;
       
        Ok(())
    }
    
    /// Create a virtual device
    pub async fn create_vdev(&self, params: VDevParameters) -> io::Result<Arc<VirtualDev>> {
        // Get pdevs by device type
        let pdevs = self.get_pdevs_by_dev_type(params.dev_type);
        if pdevs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("No physical devices of type {:?} available", params.dev_type)));
        }
        
        // Lock state once for vdev_id
        let vdev_id = {
            let state = self.state.lock().unwrap();
            state.all_vdevs.len() as u32
        };
        
        // Create chunk ID allocator callback (Arc is Send + Sync)
        let state = Arc::clone(&self.state);
        let allocate_chunk_id = move || {
            let mut guard = state.lock().unwrap();
            let id = guard.chunk_id_bm.get_next_reset_bit(0);
            if id == sisl_rust::bitset::NPOS {
                None
            } else {
                guard.chunk_id_bm.set_bit(id);
                Some(id as u32)
            }
        };
        
        // Create the virtual device
        let vdev = VirtualDev::create(params, vdev_id, &pdevs, allocate_chunk_id).await?;
        let vdev_arc = Arc::new(vdev);
        
        // Store in map
        self.state.lock().unwrap().all_vdevs.insert(vdev_arc.name().to_string(), Arc::clone(&vdev_arc));
        
        println!("Created virtual device '{}' with id {}", vdev_arc.name(), vdev_id);
        Ok(vdev_arc)
    }

    /// Load all virtual devices from super blocks
    async fn load_vdevs(&self) -> io::Result<()> {
        // Get first pdev
        let first_pdev = {
            let state = self.state.lock().unwrap();
            state.all_pdevs.values().next().cloned()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "No physical devices loaded"))?
        };
        
        for vdev_id in 0..HsSuperBlk::MAX_VDEVS_IN_SYSTEM {
            let vdev_info = Self::read_vdev_info(&first_pdev, vdev_id).await?;
            if !vdev_info.is_allocated() {
                continue;
            }
            
            println!("Loading VirtualDev id={} name={}", vdev_id, vdev_info.get_name());
            
            // Load VirtualDev from vdev_info
            let mut vdev = VirtualDev::load(vdev_info);
            
            // Collect all chunks for this vdev from all pdevs
            let all_pdevs = {
                let state = self.state.lock().unwrap();
                state.all_pdevs.values().cloned().collect::<Vec<_>>()
            };
            
            for pdev in &all_pdevs {
                let chunks = pdev.get_chunks_for_vdev(vdev_id).await;
                for chunk in chunks {
                    vdev.add_chunk(chunk)?;
                }
            }
            
            // Initialize chunk selector after all chunks are added
            vdev.create_chunk_selector();
            
            // Store the vdev by name
            let vdev_name = vdev.name().to_string();
            self.state.lock().unwrap().all_vdevs.insert(vdev_name, Arc::new(vdev));
        }
        
        println!("Loaded {} virtual device(s)", self.state.lock().unwrap().all_vdevs.len());
        Ok(())
    }
    
    /// Read VDevInfo from a physical device's super block
    async fn read_vdev_info(pdev: &Arc<PhysicalDev>, vdev_id: u32) -> io::Result<VDevInfo> {
        use iomgr::IOBuffer;
        
        let offset = VDevInfo::vdev_sb_offset(vdev_id);
        let buf = IOBuffer::new(VDevInfo::SIZE);
        let (res, buf) = pdev.read(buf, offset).await;
        res?;
        
        // Deserialize VDevInfo from buffer
        let vdev_info = unsafe {
            std::ptr::read(buf.as_slice().as_ptr() as *const VDevInfo)
        };
        
        Ok(vdev_info)
    }
       
    /// Close all devices
    pub async fn close_devices(&self) {
        let all_pdevs = {
            let state = self.state.lock().unwrap();
            state.all_pdevs.values().cloned().collect::<Vec<_>>()
        };
        for pdev in &all_pdevs {
            pdev.close_device().await;
        }
    }
    
    /// Get physical devices by type
    pub fn get_pdevs_by_dev_type(&self, dtype: HSDevType) -> Vec<Arc<PhysicalDev>> {
        self.state.lock().unwrap().pdevs_by_type.get(&dtype).cloned().unwrap_or_default()
    }
    
    /// Get total capacity
    pub fn total_capacity(&self) -> u64 {
        let state = self.state.lock().unwrap();
        state.all_pdevs
            .values()
            .map(|pdev| pdev.data_size())
            .sum()
    }
    
    /// Get total capacity for a specific device type
    pub fn total_capacity_by_type(&self, dtype: HSDevType) -> u64 {
        let state = self.state.lock().unwrap();
        state.pdevs_by_type
            .get(&dtype)
            .map(|pdevs| {
                pdevs
                    .iter()
                    .map(|pdev| pdev.data_size())
                    .sum()
            })
            .unwrap_or(0)
    }
    
    /// Get atomic page size for a device type
    pub fn atomic_page_size(&self, dtype: HSDevType) -> u32 {
        self.pdevs_by_type_internal(dtype)
            .first()
            .map(|pdev| pdev.atomic_page_size())
            .unwrap_or(512)
    }
    
    /// Get optimal page size for a device type
    pub fn optimal_page_size(&self, dtype: HSDevType) -> u32 {
        self.pdevs_by_type_internal(dtype)
            .first()
            .map(|pdev| pdev.optimal_page_size())
            .unwrap_or(4096)
    }
    
    /// Get align size for a device type
    pub fn align_size(&self, dtype: HSDevType) -> u32 {
        self.pdevs_by_type_internal(dtype)
            .first()
            .map(|pdev| pdev.align_size())
            .unwrap_or(512)
    }
    
    /// Get chunk by ID
    pub fn get_chunk(&self, chunk_id: u32) -> Option<Arc<Chunk>> {
        self.state.lock().unwrap().chunks.get(&chunk_id).cloned()
    }
    
    /// Get virtual device by name
    pub fn get_vdev(&self, vdev_name: &str) -> Option<Arc<VirtualDev>> {
        self.state.lock().unwrap().all_vdevs.get(vdev_name).map(Arc::clone)
    }
    
    /// Expand a virtual device with a new chunk for a stream
    /// 
    /// # Arguments
    /// * `vdev` - Virtual device to expand (must be Dynamic)
    /// * `stream_id` - Stream ID to assign to the new chunk (must be non-zero)
    /// * `chunk_size` - Size of the new chunk
    pub async fn expand_vdev(
        &self,
        vdev: &VirtualDev,
        stream_id: u64,
        chunk_size: u64,
    ) -> io::Result<Arc<Chunk>> {
        // Get dev_type from vdev (cached field - no atomic load!)
        let dev_type = vdev.hs_dev_type();
        
        // Get pdevs for this device type
        let pdevs = self.get_pdevs_by_dev_type(dev_type);
        if pdevs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("No physical devices of type {:?} available", dev_type)));
        }
        
        // Create chunk ID allocator callback
        let state = Arc::clone(&self.state);
        let allocate_chunk_id = move || {
            let mut guard = state.lock().unwrap();
            let id = guard.chunk_id_bm.get_next_reset_bit(0);
            if id == sisl_rust::bitset::NPOS {
                None
            } else {
                guard.chunk_id_bm.set_bit(id);
                Some(id as u32)
            }
        };
        
        // Call VirtualDev's expand
        vdev.expand(stream_id, chunk_size, &pdevs, allocate_chunk_id).await
    }
       
    /// Create physical device info
    /// Get device open flags
    fn device_open_flags(&self, _devname: &str) -> i32 {
        // TODO: Check if HDD or SSD
        self.ssd_open_flags
    }
    
    /// Internal helper to get pdevs by type
    fn pdevs_by_type_internal(&self, dtype: HSDevType) -> Vec<Arc<PhysicalDev>> {
        let state = self.state.lock().unwrap();
        state.pdevs_by_type
            .get(&dtype)
            .or_else(|| state.pdevs_by_type.get(&HSDevType::Data))
            .cloned()
            .unwrap_or_default()
    }
}

/// IO flag enumeration
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoFlag {
    BufferedIo,
    ReadOnly,
    DirectIo,
}

/// Determine open flags based on IO flag
fn determine_open_flags(oflags: IoFlag) -> i32 {
    use libc::{O_CREAT, O_RDONLY, O_RDWR};
    
    match oflags {
        IoFlag::BufferedIo => O_RDWR | O_CREAT,
        IoFlag::ReadOnly => O_RDONLY,
        IoFlag::DirectIo => {
            #[cfg(target_os = "linux")]
            {
                use libc::O_DIRECT;
                O_RDWR | O_CREAT | O_DIRECT
            }
            #[cfg(not(target_os = "linux"))]
            {
                O_RDWR | O_CREAT
            }
        }
    }
}

// Constants for super block calculations
pub const MAX_VDEVS_IN_SYSTEM: u32 = 65536;
pub const MAX_CHUNKS_IN_SYSTEM: u32 = 16777216; // 16M chunks

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_first_block_header() {
        let hdr = FirstBlockHeader::new();
        
        // Copy packed fields to avoid unaligned references
        let version = hdr.version;
        let product_name = hdr.product_name;
        
        assert_eq!(version, FirstBlockHeader::CURRENT_SUPERBLOCK_VERSION);
        
        // Compare product_name byte array with string
        let product_name_str = std::str::from_utf8(&product_name)
            .unwrap()
            .trim_end_matches('\0');
        assert_eq!(product_name_str, "HomeStore4x");
    }
    
    #[test]
    fn test_determine_open_flags() {
        let buffered = determine_open_flags(IoFlag::BufferedIo);
        let readonly = determine_open_flags(IoFlag::ReadOnly);
        let direct = determine_open_flags(IoFlag::DirectIo);
        
        assert_ne!(buffered, 0);
        assert_ne!(readonly, 0);
        assert_ne!(direct, 0);
    }
}
