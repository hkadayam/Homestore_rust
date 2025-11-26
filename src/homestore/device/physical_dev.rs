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

use iomanager::AsyncMutex;
use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::Arc;
use std::time::Instant;

use super::chunk::Chunk;
// DriveInterface migrated to external crate `iomanager`.
use super::device_metadata::*;
use iomanager::{DriveInterface, IOBuffer, IoDevice};

// Import Bitset from sisl
use sisl_rust::bitset::{Bitset, NPOS};

/// Cached opened devices - global cache
static CACHED_OPENED_DEVS: once_cell::sync::Lazy<AsyncMutex<HashMap<String, Arc<IoDevice>>>> =
    once_cell::sync::Lazy::new(|| AsyncMutex::new(HashMap::new()));

/// Open and cache a device
pub async fn open_and_cache_dev(devname: &str, oflags: i32) -> io::Result<Arc<IoDevice>> {
    let mut cache = CACHED_OPENED_DEVS.lock().await;

    if let Some(iodev) = cache.get(devname) {
        return Ok(Arc::clone(iodev));
    }

    let iodev = DriveInterface::open_dev(devname, oflags).await?;

    cache.insert(devname.to_string(), Arc::clone(&iodev));
    Ok(iodev)
}

/// Close and uncache a device
pub async fn close_and_uncache_dev(devname: &str, _iodev: Arc<IoDevice>) {
    let mut cache = CACHED_OPENED_DEVS.lock().await;
    cache.remove(devname);
    // Device will be closed automatically when all Arc references are dropped
}

/// Physical Device
/// Internal mutable state protected by a single mutex to avoid taking
/// multiple locks for related chunk metadata structures.
struct ChunkProvisioner {
    chunk_data_area: ChunkIntervalSet,
    chunk_info_slots: Option<Bitset>,
    chunk_start: HashSet<u64>,
}

pub struct PhysicalDev {
    iodev: Arc<IoDevice>,
    drive_iface: DriveInterface,
    metrics: PhysicalDevMetrics,
    devname: String,
    dev_type: HSDevType,
    dev_info: DevInfo,
    pdev_info: PDevInfoHeader,
    devsize: u64,
    super_blk_in_footer: bool,
    streams: Vec<Stream>,
    chunk_provisioner: AsyncMutex<ChunkProvisioner>,
}

impl PhysicalDev {
    /// Read first block from device
    pub async fn read_first_block(devname: &str, oflags: i32) -> io::Result<FirstBlock> {
        let iodev = open_and_cache_dev(devname, oflags).await?;
        let drive_iface = DriveInterface::new();

        let buf = vec![0u8; FirstBlock::IO_FB_SIZE];
        let (res, _buf) = drive_iface.read(&iodev, buf, Self::first_block_offset()).await;
        res?;

        // Parse FirstBlock from buffer (simplified)
        Ok(FirstBlock {
            magic: 0,
            version: 0,
        })
    }

    /// Get device size
    pub async fn get_dev_size(devname: &str) -> io::Result<u64> {
        let iodev = open_and_cache_dev(devname, libc::O_RDWR | libc::O_CREAT).await?;
        DriveInterface::get_size(&iodev).await
    }

    /// Create a new PhysicalDev
    pub async fn new(dinfo: DevInfo, oflags: i32, pinfo: PDevInfoHeader) -> io::Result<Self> {
        let devname = dinfo.dev_name.clone();
        #[cfg(target_os = "linux")]
        let io_mode = if oflags & libc::O_DIRECT != 0 { "DIRECT_IO" } else { "BUFFERED_IO" };
        #[cfg(not(target_os = "linux"))]
        let io_mode = "BUFFERED_IO";
        println!("Opening device {} with {} mode.", devname, io_mode);

        let iodev = open_and_cache_dev(&devname, oflags).await?;
        let drive_iface = DriveInterface::new();

        let dev_size = DriveInterface::get_size(&iodev).await?;
        if dev_size == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("Device {} size={} is too small", devname, dev_size)));
        }
        let actual_dev_size = if dinfo.dev_size == 0 { dev_size } else { std::cmp::min(dev_size, dinfo.dev_size) };
        let devsize = Self::round_down(actual_dev_size, pinfo.dev_attr.phys_page_size as u64);
        if devsize != actual_dev_size {
            println!("device size={} is not the multiple of physical page adjusted size to {}", actual_dev_size, devsize);
        }
        println!("Device {} opened with dev_id={} size={}", devname, iodev.dev_id(), devsize);

        let mut streams = Vec::new();
        for i in 0..pinfo.dev_attr.num_streams { streams.push(Stream::new(i)); }

        let mut dev_info_copy = dinfo.clone();
        dev_info_copy.dev_size = actual_dev_size;

        Ok(Self {
            iodev,
            drive_iface,
            metrics: PhysicalDevMetrics::new(devname.clone()),
            devname,
            dev_type: dinfo.dev_type,
            dev_info: dev_info_copy,
            pdev_info: pinfo.clone(),
            devsize,
            super_blk_in_footer: pinfo.mirror_super_block,
            streams,
            chunk_provisioner: AsyncMutex::new(ChunkProvisioner {
                chunk_data_area: ChunkIntervalSet::new(),
                chunk_info_slots: None,
                chunk_start: HashSet::new(),
            }),
        })
    }

    /// Write super block using an IOBuffer (aligned or heap backed depending on platform).
    pub async fn write_super_block(&self, buf: &IOBuffer, offset: u64) -> io::Result<()> {
        let n = self.drive_iface.write(&self.iodev, buf, offset).await?;
        if n != buf.len() {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "Failed to write complete super block"));
        }
        if self.super_blk_in_footer {
            let t_offset = self.data_end_offset() + offset;
            let n2 = self.drive_iface.write(&self.iodev, buf, t_offset).await?;
            if n2 != buf.len() {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "Failed to write complete super block to footer",
                ));
            }
        }
        Ok(())
    }

    /// Read super block into an IOBuffer returning (Result, IOBuffer).
    pub async fn read_super_block(&self, buf: IOBuffer, offset: u64) -> (io::Result<usize>, IOBuffer) {
        self.drive_iface.read(&self.iodev, buf, offset).await
    }
    

    /// Close device
    pub async fn close_device(&self) {
        close_and_uncache_dev(&self.devname, Arc::clone(&self.iodev)).await;
    }

    /// Write data to device
    pub async fn write(&self, buf: &IOBuffer, offset: u64) -> io::Result<()> {
        let start_time = Instant::now();
        let size = buf.len() as u64;
        self.drive_iface.write(&self.iodev, buf, offset).await?;
        let _elapsed = start_time.elapsed().as_micros() as u64; // placeholder metrics
        Ok(())
    }

    /// Write vectored data to device
    pub async fn writev(&self, buffers: Vec<IOBuffer>, offset: u64) -> io::Result<()> {
        let start_time = Instant::now();
        let _size: u64 = buffers.iter().map(|v| v.len() as u64).sum();
        self.drive_iface.writev(&self.iodev, buffers, offset).await?;
        let _elapsed = start_time.elapsed().as_micros() as u64; // placeholder metrics
        Ok(())
    }

    /// Read data from device
    pub async fn read(&self, buf: IOBuffer, offset: u64) -> (io::Result<usize>, IOBuffer) {
        let start_time = Instant::now();
        let (res, buf) = self.drive_iface.read(&self.iodev, buf, offset).await;
        let _elapsed = start_time.elapsed().as_micros() as u64; // metrics placeholder
        (res, buf)
    }

    /// Read vectored data from device
    pub async fn readv(&self, buffers: Vec<IOBuffer>, offset: u64) -> (io::Result<usize>, Vec<IOBuffer>) {
        let start_time = Instant::now();
        let (res, buffers) = self.drive_iface.readv(&self.iodev, buffers, offset).await;
        let _elapsed = start_time.elapsed().as_micros() as u64; // metrics placeholder
        (res, buffers)
    }

    /// Write zeros to device
    pub async fn write_zero(&self, size: u64, offset: u64) -> io::Result<()> {
        self.drive_iface.write_zero(&self.iodev, size, offset).await?;
        Ok(())
    }

    /// Fsync the device
    pub async fn fsync(&self) -> io::Result<()> {
        self.drive_iface.fsync(&self.iodev).await
    }

    // Helper methods
    fn round_down(value: u64, align: u64) -> u64 {
        (value / align) * align
    }

    fn first_block_offset() -> u64 { 0 }

    pub fn data_start_offset(&self) -> u64 {
        self.pdev_info.data_offset
    }

    pub fn data_end_offset(&self) -> u64 {
        if self.super_blk_in_footer {
            self.devsize - self.pdev_info.data_offset
        } else {
            self.devsize
        }
    }

    pub fn data_size(&self) -> u64 {
        self.data_end_offset() - self.data_start_offset()
    }

    pub fn optimal_page_size(&self) -> u32 {
        self.pdev_info.dev_attr.phys_page_size
    }

    pub fn align_size(&self) -> u32 {
        self.pdev_info.dev_attr.align_size
    }

    pub fn atomic_page_size(&self) -> u32 {
        self.pdev_info.dev_attr.atomic_phys_page_size
    }

    pub fn pdev_id(&self) -> u32 {
        self.pdev_info.pdev_id
    }

    pub fn get_devname(&self) -> &str {
        &self.devname
    }

    pub fn num_streams(&self) -> u32 {
        self.streams.len() as u32
    }

    /// Format chunks - initialize chunk info bitmap
    pub async fn format_chunks(&self) -> io::Result<()> {
        let max_chunks = self.max_chunks_in_pdev();
        let bitset = Bitset::new(std::cmp::max(1, max_chunks) as u64, 0);
        let bitmap_mem = bitset.data();
        let mut sb_buf = IOBuffer::new(bitmap_mem.len());
        sb_buf.as_mut_slice().copy_from_slice(bitmap_mem);

        let bitmap_size = self.chunk_info_bitmap_size();
        if bitmap_mem.len() > bitmap_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Chunk info serialized bitmap mismatch with expected size",
            ));
        }

        self.write_super_block(&sb_buf, self.chunk_sb_offset()).await?;

        let mut prov = self.chunk_provisioner.lock().await;
        prov.chunk_info_slots = Some(bitset);

        Ok(())
    }

    /// Create a single chunk
    pub async fn create_chunk(
        &self,
        chunk_id: u32,
        vdev_id: u32,
        size: u64,
        ordinal: u32,
        user_private: &[u8],
    ) -> io::Result<Arc<Chunk>> {
        let mut prov = self.chunk_provisioner.lock().await;
        let slots = prov
            .chunk_info_slots
            .as_mut()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "Chunk info slots not initialized"))?;

        let cslot = slots.get_next_reset_bit(0);
        if cslot == NPOS {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "System has no room for additional chunk",
            ));
        }
        slots.set_bit(cslot as u64);

        // Populate chunk info
        let mut cinfo = ChunkInfo::new();
        Self::populate_chunk_info_locked(&self, &mut prov, &mut cinfo, vdev_id, size, chunk_id, ordinal, user_private)?;

        // Write chunk info to super block
        let raw = unsafe {
            std::slice::from_raw_parts(
                &cinfo as *const ChunkInfo as *const u8,
                std::mem::size_of::<ChunkInfo>(),
            )
        };
        let mut cinfo_buf = IOBuffer::new(raw.len());
        cinfo_buf.as_mut_slice().copy_from_slice(raw);
        self.write_super_block(&cinfo_buf, self.chunk_info_offset_nth(cslot as u32))
            .await?;

        // Determine stream ID
        let stream_id = self.chunk_to_stream_id(&cinfo);

        // Create chunk
        let chunk = Arc::new(Chunk::new(cinfo, cslot as u32, stream_id));

        // Update bitmap
        let bitmap_mem = slots.data();
        let mut sb_buf2 = IOBuffer::new(bitmap_mem.len());
        sb_buf2.as_mut_slice().copy_from_slice(bitmap_mem);
        self.write_super_block(&sb_buf2, self.chunk_sb_offset()).await?;

        println!("Created chunk {}", chunk.to_string());

        Ok(chunk)
    }

    /// Load chunks from disk
    pub async fn load_chunks<F>(&self, mut chunk_found_cb: F) -> io::Result<()>
    where
        F: FnMut(&Arc<Chunk>) -> bool,
    {
        let mut prov = self.chunk_provisioner.lock().await;

        // Read chunk info bitmap
        let bitmap_size = self.chunk_info_bitmap_size();
        let buf = IOBuffer::new(bitmap_size);
        let (res, buf) = self.read_super_block(buf, self.chunk_sb_offset()).await;
        res?;

        // Deserialize bitset directly from IOBuffer (zero-copy)
        let mut bitset = Bitset::try_from(buf).map_err(|e| {
            io::Error::new(io::ErrorKind::InvalidData, format!("Failed to deserialize bitset: {}", e))
        })?;

        let mut prev_bit = 0u64;
        loop {
            let b = bitset.get_next_set_bit(prev_bit);
            if b == NPOS {
                break;
            }

            // Read chunk info
            let cinfo_buf = IOBuffer::new(ChunkInfo::SIZE);
            let (res, cinfo_buf) =
                self.read_super_block(cinfo_buf, self.chunk_info_offset_nth(b as u32)).await;
            res?;
            let cinfo = unsafe { *(cinfo_buf.as_slice().as_ptr() as *const ChunkInfo) };

            // Verify checksum
            let info_crc = cinfo.checksum;
            let mut cinfo_copy = cinfo;
            cinfo_copy.checksum = 0;
            cinfo_copy.compute_checksum();
            if cinfo_copy.checksum != info_crc {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Checksum mismatch for chunk info in slot {}", b),
                ));
            }

            let stream_id = self.chunk_to_stream_id(&cinfo);
            let chunk = Arc::new(Chunk::new(cinfo, b as u32, stream_id));

            // Add to chunk data area
            prov.chunk_data_area
                .insert(cinfo.chunk_start_offset..cinfo.chunk_start_offset + cinfo.chunk_size);

            if chunk_found_cb(&chunk) {
                // In real impl, add to stream's chunks_map
            }

            prev_bit = b + 1;
        }
        prov.chunk_info_slots = Some(bitset);
        Ok(())
    }

    /// Remove a chunk
    pub async fn remove_chunk(&self, chunk: &Arc<Chunk>) -> io::Result<()> {
        let mut prov = self.chunk_provisioner.lock().await;
        let mut cinfo = *chunk.info();
        Self::free_chunk_info_locked(&mut prov, &mut cinfo);

        // Write the freed chunk info
        let raw = unsafe {
            std::slice::from_raw_parts(
                &cinfo as *const ChunkInfo as *const u8,
                std::mem::size_of::<ChunkInfo>(),
            )
        };
        let mut freed_buf = IOBuffer::new(raw.len());
        freed_buf.as_mut_slice().copy_from_slice(raw);
        self.write_super_block(&freed_buf, self.chunk_info_offset_nth(chunk.slot_number()))
            .await?;

        // Reset the info slot
        if let Some(slots) = prov.chunk_info_slots.as_mut() {
            slots.reset_bit(chunk.slot_number() as u64);

            // Write updated bitmap
            let bitmap_mem = slots.data();
            let mut sb_buf3 = IOBuffer::new(bitmap_mem.len());
            sb_buf3.as_mut_slice().copy_from_slice(bitmap_mem);
            self.write_super_block(&sb_buf3, self.chunk_sb_offset()).await?;
        }

        println!("Removed chunk {}", chunk.to_string());

        Ok(())
    }

    fn populate_chunk_info_locked(
        &self,
        prov: &mut ChunkProvisioner,
        cinfo: &mut ChunkInfo,
        vdev_id: u32,
        size: u64,
        chunk_id: u32,
        ordinal: u32,
        private_data: &[u8],
    ) -> io::Result<()> {
        // Find free area for chunk data using in-memory state
        let ival = Self::find_next_chunk_area_locked(self, &prov.chunk_data_area, size)?;
        prov.chunk_data_area.insert(ival.clone());

        cinfo.chunk_start_offset = ival.start;
        cinfo.chunk_size = size;
        cinfo.vdev_id = vdev_id;
        cinfo.chunk_id = chunk_id;
        cinfo.chunk_ordinal = ordinal;
        cinfo.set_allocated();
        cinfo.set_user_private(private_data);
        cinfo.compute_checksum();

        if !prov.chunk_start.insert(cinfo.chunk_start_offset) {
            let offset = cinfo.chunk_start_offset;
            let id = cinfo.chunk_id;
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("Duplicate start offset {} for chunk {}", offset, id),
            ));
        }
        Ok(())
    }

    fn free_chunk_info_locked(prov: &mut ChunkProvisioner, cinfo: &mut ChunkInfo) {
        let ival = cinfo.chunk_start_offset..cinfo.chunk_start_offset + cinfo.chunk_size;
        prov.chunk_data_area.erase(ival);
        let offset = cinfo.chunk_start_offset;
        prov.chunk_start.remove(&offset);
        cinfo.set_free();
        cinfo.checksum = 0;
        cinfo.compute_checksum();
    }

    fn find_next_chunk_area_locked(
        &self,
        data_area: &ChunkIntervalSet,
        size: u64,
    ) -> io::Result<ChunkInterval> {
        let mut ins_start = self.data_start_offset();
        let mut ins_end = ins_start + size;
        for ival in data_area.iter() {
            if ins_end <= ival.start {
                break;
            }
            ins_start = ival.end;
            ins_end = ins_start + size;
        }
        if ins_end > self.data_end_offset() {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "Physical dev has no room for additional chunk",
            ));
        }
        Ok(ins_start..ins_end)
    }

    fn chunk_to_stream_id(&self, cinfo: &ChunkInfo) -> u32 {
        let stream_id = cinfo.chunk_start_offset / (self.devsize / self.num_streams() as u64);
        assert!(
            (stream_id as usize) < self.streams.len(),
            "Stream ID for chunk creation exceeded num streams"
        );
        stream_id as u32
    }

    pub fn chunk_info_offset_nth(&self, slot: u32) -> u64 {
        self.chunk_sb_offset() + self.chunk_info_bitmap_size() as u64 + (slot as u64 * ChunkInfo::SIZE as u64)
    }

    fn chunk_sb_offset(&self) -> u64 {
        // Placeholder - should come from hs_super_blk
        4096
    }

    fn chunk_info_bitmap_size(&self) -> usize {
        // Placeholder - should calculate based on max chunks
        4096
    }

    fn max_chunks_in_pdev(&self) -> u32 {
        // Placeholder - should calculate based on device size
        1024
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iomanager::IOBuffer;
    use std::fs;
    use tokio;

    fn create_test_file(path: &str, size: u64) -> io::Result<()> {
        let f = fs::File::create(path)?;
        f.set_len(size)?;
        Ok(())
    }
    fn cleanup_test_file(path: &str) {
        let _ = fs::remove_file(path);
    }
    fn create_test_dev_info(devname: &str, dev_size: u64) -> DevInfo {
        DevInfo {
            dev_name: devname.to_string(),
            dev_size,
            dev_type: HSDevType::Data,
        }
    }
    fn create_test_pdev_info() -> PDevInfoHeader {
        PDevInfoHeader {
            pdev_id: 1,
            data_offset: 8192,
            mirror_super_block: false,
            dev_attr: DevAttributes {
                phys_page_size: 4096,
                align_size: 512,
                atomic_phys_page_size: 4096,
                num_streams: 4,
            },
        }
    }
    fn get_direct_io_flags() -> i32 {
        #[cfg(target_os = "linux")]
        {
            libc::O_RDWR | libc::O_DIRECT
        }
        #[cfg(not(target_os = "linux"))]
        {
            libc::O_RDWR
        }
    }

    #[tokio::test]
    async fn test_direct_io_write_variations() {
        let test_file = "/tmp/test_pdev_write_direct.dat";
        let file_size = 10 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let pdev = PhysicalDev::new(
            create_test_dev_info(test_file, file_size),
            get_direct_io_flags(),
            create_test_pdev_info(),
        )
        .await
        .unwrap();
        let write_offset = pdev.data_start_offset();
        let page_size = pdev.optimal_page_size() as usize;
        let mut wbuf = IOBuffer::new(page_size);
        for b in wbuf.as_mut_slice() {
            *b = 0xAB;
        }
        assert!(pdev.write(&wbuf, write_offset).await.is_ok());
        let bufs: Vec<IOBuffer> = [0xCDu8, 0xEFu8, 0x12u8]
            .into_iter()
            .map(|pat| {
                let mut b = IOBuffer::new(page_size);
                for v in b.as_mut_slice() {
                    *v = pat;
                }
                b
            })
            .collect();
        assert!(pdev.writev(bufs, write_offset + page_size as u64).await.is_ok());
        assert!(pdev
            .write_zero((page_size * 2) as u64, write_offset + 4 * page_size as u64)
            .await
            .is_ok());
        pdev.close_device().await;
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_direct_io_read_variations() {
        let test_file = "/tmp/test_pdev_read_direct.dat";
        let file_size = 10 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let pdev = PhysicalDev::new(
            create_test_dev_info(test_file, file_size),
            get_direct_io_flags(),
            create_test_pdev_info(),
        )
        .await
        .unwrap();
        let page_size = pdev.optimal_page_size() as usize;
        let off = pdev.data_start_offset();
        let mut w1 = IOBuffer::new(page_size);
        for b in w1.as_mut_slice() {
            *b = 0x42;
        }
        pdev.write(&w1, off).await.unwrap();
        let mut w2 = IOBuffer::new(page_size);
        for b in w2.as_mut_slice() {
            *b = 0x43;
        }
        pdev.write(&w2, off + page_size as u64).await.unwrap();
        let (rres, rbuf) = pdev.read(IOBuffer::new(page_size), off).await;
        assert!(rres.is_ok());
        assert_eq!(rbuf.as_slice()[0], 0x42);
        let (vres, vbufs) = pdev.readv((0..2).map(|_| IOBuffer::new(page_size)).collect(), off).await;
        assert!(vres.is_ok());
        assert_eq!(vbufs[0].as_slice()[0], 0x42);
        assert_eq!(vbufs[1].as_slice()[0], 0x43);
        pdev.close_device().await;
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_buffered_io_with_fsync() {
        let test_file = "/tmp/test_pdev_buffered_sync.dat";
        let file_size = 10 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let pdev = PhysicalDev::new(
            create_test_dev_info(test_file, file_size),
            libc::O_RDWR,
            create_test_pdev_info(),
        )
        .await
        .unwrap();
        let ps = pdev.optimal_page_size() as usize;
        let off = pdev.data_start_offset();
        let mut w1 = IOBuffer::new(ps);
        for b in w1.as_mut_slice() {
            *b = 0x55;
        }
        assert!(pdev.write(&w1, off).await.is_ok());
        let mut w2 = IOBuffer::new(ps);
        for b in w2.as_mut_slice() {
            *b = 0x66;
        }
        assert!(pdev.write(&w2, off + ps as u64).await.is_ok());
        assert!(pdev.fsync().await.is_ok());
        let (rres, rbuf) = pdev.read(IOBuffer::new(ps), off).await;
        assert!(rres.is_ok());
        assert_eq!(rbuf.as_slice()[0], 0x55);
        pdev.close_device().await;
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_write_close_reopen_read() {
        let test_file = "/tmp/test_pdev_persistence.dat";
        let file_size = 10 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let flags = get_direct_io_flags();
        let info = create_test_dev_info(test_file, file_size);
        let pinfo = create_test_pdev_info();
        {
            let pdev = PhysicalDev::new(info.clone(), flags, pinfo.clone()).await.unwrap();
            let ps = pdev.optimal_page_size() as usize;
            let off = pdev.data_start_offset();
            let mut p1 = IOBuffer::new(ps);
            for b in p1.as_mut_slice() {
                *b = 0xAA;
            }
            pdev.write(&p1, off).await.unwrap();
            let mut p2 = IOBuffer::new(ps);
            for b in p2.as_mut_slice() {
                *b = 0xBB;
            }
            pdev.write(&p2, off + ps as u64).await.unwrap();
            let mut p3 = IOBuffer::new(ps);
            for b in p3.as_mut_slice() {
                *b = 0xCC;
            }
            pdev.write(&p3, off + 2 * ps as u64).await.unwrap();
            pdev.fsync().await.unwrap();
            pdev.close_device().await;
            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        {
            let pdev = PhysicalDev::new(info.clone(), flags, pinfo.clone()).await.unwrap();
            let ps = pdev.optimal_page_size() as usize;
            let off = pdev.data_start_offset();
            let (_, b1) = pdev.read(IOBuffer::new(ps), off).await;
            assert_eq!(b1.as_slice()[0], 0xAA);
            let (_, b2) = pdev.read(IOBuffer::new(ps), off + ps as u64).await;
            assert_eq!(b2.as_slice()[0], 0xBB);
            let (_, b3) = pdev.read(IOBuffer::new(ps), off + 2 * ps as u64).await;
            assert_eq!(b3.as_slice()[0], 0xCC);
            let (vres, vbufs) = pdev.readv((0..3).map(|_| IOBuffer::new(ps)).collect(), off).await;
            assert!(vres.is_ok());
            assert_eq!(vbufs[0].as_slice()[0], 0xAA);
            assert_eq!(vbufs[1].as_slice()[0], 0xBB);
            assert_eq!(vbufs[2].as_slice()[0], 0xCC);
            pdev.close_device();
        }
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_all_io_operations_combined() {
        let test_file = "/tmp/test_pdev_combined.dat";
        let file_size = 20 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let pdev = PhysicalDev::new(
            create_test_dev_info(test_file, file_size),
            get_direct_io_flags(),
            create_test_pdev_info(),
        )
        .await
        .unwrap();
        let ps = pdev.optimal_page_size() as usize;
        let base = pdev.data_start_offset();
        let mut d1 = IOBuffer::new(ps);
        for b in d1.as_mut_slice() {
            *b = 0x11;
        }
        pdev.write(&d1, base).await.unwrap();
        let wv: Vec<IOBuffer> = [0x22u8, 0x33u8]
            .into_iter()
            .map(|pat| {
                let mut b = IOBuffer::new(ps);
                for v in b.as_mut_slice() {
                    *v = pat;
                }
                b
            })
            .collect();
        pdev.writev(wv, base + ps as u64).await.unwrap();
        pdev.write_zero(ps as u64, base + 3 * ps as u64).await.unwrap();
        let (_, rb) = pdev.read(IOBuffer::new(ps), base).await;
        assert_eq!(rb.as_slice()[0], 0x11);
        let (vres, vbufs) = pdev.readv((0..3).map(|_| IOBuffer::new(ps)).collect(), base + ps as u64).await;
        assert!(vres.is_ok());
        assert_eq!(vbufs[0].as_slice()[0], 0x22);
        assert_eq!(vbufs[1].as_slice()[0], 0x33);
        assert_eq!(vbufs[2].as_slice()[0], 0x00);
        pdev.fsync().await.unwrap();
        pdev.close_device().await;
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_alignment_requirements() {
        let test_file = "/tmp/test_pdev_alignment.dat";
        let file_size = 10 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let pdev = PhysicalDev::new(
            create_test_dev_info(test_file, file_size),
            get_direct_io_flags(),
            create_test_pdev_info(),
        )
        .await
        .unwrap();
        assert!(pdev.optimal_page_size() > 0);
        assert!(pdev.align_size() > 0);
        assert!(pdev.optimal_page_size() >= pdev.align_size());
        let ds = pdev.data_start_offset();
        let de = pdev.data_end_offset();
        assert!(ds < de);
        assert!(ds % pdev.optimal_page_size() as u64 == 0);
        pdev.close_device();
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_format_chunks() {
        let test_file = "/tmp/test_pdev_format_chunks.dat";
        let file_size = 50 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let pdev = PhysicalDev::new(
            create_test_dev_info(test_file, file_size),
            get_direct_io_flags(),
            create_test_pdev_info(),
        )
        .await
        .unwrap();
        assert!(pdev.format_chunks().await.is_ok());
        pdev.close_device();
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_create_chunk() {
        let test_file = "/tmp/test_pdev_create_chunk.dat";
        let file_size = 50 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let pdev = PhysicalDev::new(
            create_test_dev_info(test_file, file_size),
            get_direct_io_flags(),
            create_test_pdev_info(),
        )
        .await
        .unwrap();
        pdev.format_chunks().await.unwrap();
        let chunk = pdev
            .create_chunk(1, 100, 1024 * 1024, 0, &[0xAA, 0xBB, 0xCC, 0xDD])
            .await
            .unwrap();
        assert_eq!(chunk.chunk_id(), 1);
        assert!(chunk.stream_id() < pdev.num_streams());
        pdev.close_device();
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_create_multiple_chunks() {
        let test_file = "/tmp/test_pdev_multiple_chunks.dat";
        let file_size = 100 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let pdev = PhysicalDev::new(
            create_test_dev_info(test_file, file_size),
            get_direct_io_flags(),
            create_test_pdev_info(),
        )
        .await
        .unwrap();
        pdev.format_chunks().await.unwrap();
        let mut chunks = Vec::new();
        for i in 0..5 {
            let c = pdev
                .create_chunk(100 + i, 200 + i, 1024 * 1024, i, &[i as u8; 4])
                .await
                .unwrap();
            chunks.push(c);
        }
        assert_eq!(chunks.len(), 5);
        let mut ids: Vec<u32> = chunks.iter().map(|c| c.chunk_id()).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 5);
        pdev.close_device();
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_load_chunks() {
        let test_file = "/tmp/test_pdev_load_chunks.dat";
        let file_size = 100 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        {
            let pdev = PhysicalDev::new(
                create_test_dev_info(test_file, file_size),
                get_direct_io_flags(),
                create_test_pdev_info(),
            )
            .await
            .unwrap();
            pdev.format_chunks().await.unwrap();
            for i in 0..3 {
                pdev.create_chunk(500 + i, 600 + i, 2 * 1024 * 1024, i, &[0x11 * (i as u8 + 1); 4])
                    .await
                    .unwrap();
            }
            pdev.fsync().await.unwrap();
            pdev.close_device().await;
            tokio::time::sleep(tokio::time::Duration::from_millis(40)).await;
        }
        {
            let pdev = PhysicalDev::new(
                create_test_dev_info(test_file, file_size),
                get_direct_io_flags(),
                create_test_pdev_info(),
            )
            .await
            .unwrap();
            let mut loaded = Vec::new();
            pdev.load_chunks(|c| {
                loaded.push(Arc::clone(c));
                true
            })
            .await
            .unwrap();
            assert_eq!(loaded.len(), 3);
            let mut ids: Vec<u32> = loaded.iter().map(|c| c.chunk_id()).collect();
            ids.sort();
            assert_eq!(ids, vec![500, 501, 502]);
            pdev.close_device().await;
        }
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_remove_chunk() {
        let test_file = "/tmp/test_pdev_remove_chunk.dat";
        let file_size = 50 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let pdev = PhysicalDev::new(
            create_test_dev_info(test_file, file_size),
            get_direct_io_flags(),
            create_test_pdev_info(),
        )
        .await
        .unwrap();
        pdev.format_chunks().await.unwrap();
        let chunk = pdev
            .create_chunk(700, 800, 1024 * 1024, 0, &[0xDE, 0xAD, 0xBE, 0xEF])
            .await
            .unwrap();
        assert!(pdev.remove_chunk(&chunk).await.is_ok());
        pdev.close_device().await;
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_chunk_lifecycle() {
        let test_file = "/tmp/test_pdev_chunk_lifecycle.dat";
        let file_size = 100 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        {
            let pdev = PhysicalDev::new(
                create_test_dev_info(test_file, file_size),
                get_direct_io_flags(),
                create_test_pdev_info(),
            )
            .await
            .unwrap();
            pdev.format_chunks().await.unwrap();
            let mut chunks = Vec::new();
            for i in 0..5 {
                chunks.push(
                    pdev.create_chunk(1000 + i, 2000 + i, 1024 * 1024, i, &[i as u8; 4])
                        .await
                        .unwrap(),
                );
            }
            pdev.remove_chunk(&chunks[2]).await.unwrap();
            pdev.remove_chunk(&chunks[4]).await.unwrap();
            pdev.fsync().await.unwrap();
            pdev.close_device().await;
            tokio::time::sleep(tokio::time::Duration::from_millis(40)).await;
        }
        {
            let pdev = PhysicalDev::new(
                create_test_dev_info(test_file, file_size),
                get_direct_io_flags(),
                create_test_pdev_info(),
            )
            .await
            .unwrap();
            let mut loaded = Vec::new();
            pdev.load_chunks(|c| {
                loaded.push(Arc::clone(c));
                true
            })
            .await
            .unwrap();
            assert_eq!(loaded.len(), 3);
            let mut ids: Vec<u32> = loaded.iter().map(|c| c.chunk_id()).collect();
            ids.sort();
            assert_eq!(ids, vec![1000, 1001, 1003]);
            pdev.close_device();
        }
        cleanup_test_file(test_file);
    }

    #[tokio::test]
    async fn test_chunk_space_allocation() {
        let test_file = "/tmp/test_pdev_chunk_space.dat";
        let file_size = 50 * 1024 * 1024;
        create_test_file(test_file, file_size).unwrap();
        let pdev = PhysicalDev::new(
            create_test_dev_info(test_file, file_size),
            get_direct_io_flags(),
            create_test_pdev_info(),
        )
        .await
        .unwrap();
        pdev.format_chunks().await.unwrap();
        let chunk_size = 5 * 1024 * 1024;
        assert!(pdev.create_chunk(1500, 1600, chunk_size, 0, &[0x55; 4]).await.is_ok());
        assert!(pdev.create_chunk(1501, 1601, chunk_size, 1, &[0x66; 4]).await.is_ok());
        pdev.close_device();
        cleanup_test_file(test_file);
    }
}
