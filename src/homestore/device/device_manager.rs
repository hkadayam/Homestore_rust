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
use sisl_rust::bitset::Bitset;

/// Device Manager - manages physical and virtual devices
/// 
/// This is a simplified initial port focusing on physical device management.
/// Virtual device support will be added in future iterations.
pub struct DeviceManager {
    /// Device information list
    dev_infos: Vec<DevInfo>,
    
    /// Open flags for HDD devices
    hdd_open_flags: i32,
    
    /// Open flags for SSD devices
    ssd_open_flags: i32,
    
    /// First block header
    first_blk_hdr: FirstBlockHeader,
    
    /// Is this the first time boot?
    first_time_boot: bool,
    
    /// Are we booting in degraded mode?
    boot_in_degraded_mode: bool,
    
    /// All physical devices (sparse vector, indexed by pdev_id)
    all_pdevs: HashMap<u32, Arc<Mutex<PhysicalDev>>>,
    
    /// Physical devices organized by type
    pdevs_by_type: HashMap<HSDevType, Vec<Arc<Mutex<PhysicalDev>>>>,
    
    /// Current physical device ID counter
    cur_pdev_id: u32,
    
    /// All chunks organized by chunk_id
    chunks: HashMap<u32, Arc<Chunk>>,
    
    /// Bitmap to track chunk IDs
    chunk_id_bm: Mutex<Bitset>,
    
    /// Mutex for vdev operations
    vdev_mutex: Mutex<()>,
}

/// First block header structure
#[derive(Debug, Clone)]
pub struct FirstBlockHeader {
    pub gen_number: u64,
    pub version: u32,
    pub product_name: String,
    pub num_pdevs: u32,
    pub max_vdevs: u32,
    pub max_system_chunks: u32,
    pub system_uuid: uuid::Uuid,
}

impl FirstBlockHeader {
    pub const CURRENT_SUPERBLOCK_VERSION: u32 = 1;
    pub const PRODUCT_NAME: &'static str = "HomeStore";
    
    pub fn new() -> Self {
        Self {
            gen_number: 0,
            version: Self::CURRENT_SUPERBLOCK_VERSION,
            product_name: Self::PRODUCT_NAME.to_string(),
            num_pdevs: 0,
            max_vdevs: 0,
            max_system_chunks: 0,
            system_uuid: uuid::Uuid::nil(),
        }
    }
}

impl Default for FirstBlockHeader {
    fn default() -> Self {
        Self::new()
    }
}

/// First block structure (on-disk format)
#[repr(C)]
pub struct FirstBlock {
    pub magic: u64,
    pub checksum: u32,
    pub formatting_done: u8,
    pub hdr: FirstBlockHeader,
    pub this_pdev_hdr: PDevInfoHeader,
}

impl FirstBlock {
    pub const HOMESTORE_MAGIC: u64 = 0x484F4D45535_u64; // "HOMES" shortened to fit u64
    pub const ATOMIC_FB_SIZE: usize = 512;
    
    pub fn is_valid(&self) -> bool {
        self.magic == Self::HOMESTORE_MAGIC && self.formatting_done != 0
    }
}

impl DeviceManager {
    /// Create a new DeviceManager
    pub fn new(devs: Vec<DevInfo>) -> io::Result<Self> {
        let mut first_time_boot = true;
        let mut first_blk_hdr = FirstBlockHeader::new();
        
        // Check if any device has a valid superblock
        for dev in &devs {
            // TODO: Read first block from device
            // For now, assume first time boot
        }
        
        let hdd_open_flags = determine_open_flags(IoFlag::BufferedIo);
        let ssd_open_flags = determine_open_flags(IoFlag::DirectIo);
        
        Ok(Self {
            dev_infos: devs,
            hdd_open_flags,
            ssd_open_flags,
            first_blk_hdr,
            first_time_boot,
            boot_in_degraded_mode: false,
            all_pdevs: HashMap::new(),
            pdevs_by_type: HashMap::new(),
            cur_pdev_id: 0,
            chunks: HashMap::new(),
            chunk_id_bm: Mutex::new(Bitset::new(MAX_CHUNKS_IN_SYSTEM as u64, 0)),
            vdev_mutex: Mutex::new(()),
        })
    }
    
    /// Check if this is the first time boot
    pub fn is_first_time_boot(&self) -> bool {
        self.first_time_boot
    }
    
    /// Check if booting in degraded mode
    pub fn is_boot_in_degraded_mode(&self) -> bool {
        self.boot_in_degraded_mode
    }
    
    /// Format all devices
    pub async fn format_devices(&mut self) -> io::Result<()> {
        self.first_blk_hdr.gen_number += 1;
        self.first_blk_hdr.version = FirstBlockHeader::CURRENT_SUPERBLOCK_VERSION;
        self.first_blk_hdr.num_pdevs = self.dev_infos.len() as u32;
        self.first_blk_hdr.max_vdevs = MAX_VDEVS_IN_SYSTEM;
        self.first_blk_hdr.max_system_chunks = MAX_CHUNKS_IN_SYSTEM;
        self.first_blk_hdr.system_uuid = uuid::Uuid::new_v4();
        
        // Format each physical device
        let dev_infos = self.dev_infos.clone();
        for dinfo in &dev_infos {
            let pdev_info = self.create_pdev_info(dinfo)?;
            let oflags = self.device_open_flags(&dinfo.dev_name);
            
            let pdev = PhysicalDev::new(dinfo.clone(), oflags, pdev_info).await?;
            pdev.format_chunks().await?;
            
            let pdev_id = pdev.pdev_id();
            let pdev_arc = Arc::new(Mutex::new(pdev));
            
            // Add to type map
            self.pdevs_by_type
                .entry(dinfo.dev_type)
                .or_insert_with(Vec::new)
                .push(Arc::clone(&pdev_arc));
            
            // Add to all pdevs
            self.all_pdevs.insert(pdev_id, pdev_arc);
        }
        
        Ok(())
    }
    
    /// Load existing devices
    pub async fn load_devices(&mut self) -> io::Result<()> {
        if self.first_blk_hdr.num_pdevs != self.dev_infos.len() as u32 {
            eprintln!(
                "WARN: Homestore formatted with {} devices, but restarted with {} devices",
                self.first_blk_hdr.num_pdevs,
                self.dev_infos.len()
            );
            self.boot_in_degraded_mode = true;
        }
        
        let dev_infos = self.dev_infos.clone();
        for dinfo in &dev_infos {
            // TODO: Read first block and validate
            let pdev_info = self.create_pdev_info(dinfo)?;
            let oflags = self.device_open_flags(&dinfo.dev_name);
            
            let pdev = PhysicalDev::new(dinfo.clone(), oflags, pdev_info).await?;
            let pdev_id = pdev.pdev_id();
            let pdev_arc = Arc::new(Mutex::new(pdev));
            
            // Add to type map
            self.pdevs_by_type
                .entry(dinfo.dev_type)
                .or_insert_with(Vec::new)
                .push(Arc::clone(&pdev_arc));
            
            // Add to all pdevs
            self.all_pdevs.insert(pdev_id, pdev_arc);
        }
        
        // TODO: Load vdevs
        self.load_chunks().await?;
        
        Ok(())
    }
    
    /// Load chunks from all physical devices
    async fn load_chunks(&mut self) -> io::Result<()> {
        for (_pdev_id, pdev_arc) in &self.all_pdevs {
            let pdev = pdev_arc.lock().unwrap();
            let chunks = pdev.load_chunks_sync()?;
            
            for chunk in chunks {
                let chunk_id = chunk.chunk_id();
                self.chunk_id_bm.lock().unwrap().set_bit(chunk_id as u64);
                self.chunks.insert(chunk_id, chunk);
            }
        }
        
        Ok(())
    }
    
    /// Close all devices
    pub fn close_devices(&self) {
        for (_pdev_id, pdev_arc) in &self.all_pdevs {
            let pdev = pdev_arc.lock().unwrap();
            pdev.close_device();
        }
    }
    
    /// Get physical devices by type
    pub fn get_pdevs_by_dev_type(&self, dtype: HSDevType) -> Vec<Arc<Mutex<PhysicalDev>>> {
        self.pdevs_by_type.get(&dtype).cloned().unwrap_or_default()
    }
    
    /// Get total capacity
    pub fn total_capacity(&self) -> u64 {
        self.all_pdevs
            .values()
            .map(|pdev| pdev.lock().unwrap().data_size())
            .sum()
    }
    
    /// Get total capacity for a specific device type
    pub fn total_capacity_by_type(&self, dtype: HSDevType) -> u64 {
        self.pdevs_by_type
            .get(&dtype)
            .map(|pdevs| {
                pdevs
                    .iter()
                    .map(|pdev| pdev.lock().unwrap().data_size())
                    .sum()
            })
            .unwrap_or(0)
    }
    
    /// Get atomic page size for a device type
    pub fn atomic_page_size(&self, dtype: HSDevType) -> u32 {
        self.pdevs_by_type_internal(dtype)
            .first()
            .map(|pdev| pdev.lock().unwrap().atomic_page_size())
            .unwrap_or(512)
    }
    
    /// Get optimal page size for a device type
    pub fn optimal_page_size(&self, dtype: HSDevType) -> u32 {
        self.pdevs_by_type_internal(dtype)
            .first()
            .map(|pdev| pdev.lock().unwrap().optimal_page_size())
            .unwrap_or(4096)
    }
    
    /// Get align size for a device type
    pub fn align_size(&self, dtype: HSDevType) -> u32 {
        self.pdevs_by_type_internal(dtype)
            .first()
            .map(|pdev| pdev.lock().unwrap().align_size())
            .unwrap_or(512)
    }
    
    /// Get chunk by ID
    pub fn get_chunk(&self, chunk_id: u32) -> Option<Arc<Chunk>> {
        self.chunks.get(&chunk_id).cloned()
    }
    
    /// Create physical device info
    fn create_pdev_info(&mut self, dinfo: &DevInfo) -> io::Result<PDevInfoHeader> {
        let pdev_id = self.cur_pdev_id;
        self.cur_pdev_id += 1;
        
        // Calculate sizes
        let data_offset = 8192; // Placeholder
        let mirror_super_block = false;
        
        let dev_attr = DevAttributes {
            phys_page_size: 512,
            align_size: 512,
            atomic_phys_page_size: 512,
            num_streams: 1,
        };
        
        Ok(PDevInfoHeader {
            pdev_id,
            data_offset,
            mirror_super_block,
            dev_attr,
        })
    }
    
    /// Get device open flags
    fn device_open_flags(&self, _devname: &str) -> i32 {
        // TODO: Check if HDD or SSD
        self.ssd_open_flags
    }
    
    /// Internal helper to get pdevs by type
    fn pdevs_by_type_internal(&self, dtype: HSDevType) -> Vec<Arc<Mutex<PhysicalDev>>> {
        self.pdevs_by_type
            .get(&dtype)
            .or_else(|| self.pdevs_by_type.get(&HSDevType::Data))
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

// Helper to load chunks synchronously (placeholder)
impl PhysicalDev {
    fn load_chunks_sync(&self) -> io::Result<Vec<Arc<Chunk>>> {
        // This is a placeholder - in reality we'd need async support here
        // or refactor to use the existing load_chunks callback pattern
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_first_block_header() {
        let hdr = FirstBlockHeader::new();
        assert_eq!(hdr.version, FirstBlockHeader::CURRENT_SUPERBLOCK_VERSION);
        assert_eq!(hdr.product_name, "HomeStore");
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
