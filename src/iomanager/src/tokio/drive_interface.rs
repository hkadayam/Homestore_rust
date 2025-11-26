use std::{io, sync::Arc};

use tokio::fs::File as TokioFile;

/// IOBuffer backed by aligned_vec for tokio.
pub struct IOBuffer(pub aligned_vec::AVec<u8, aligned_vec::RuntimeAlign>);

impl IOBuffer {
    pub fn new(size: usize) -> Self {
        // Allocate with runtime alignment (e.g., page sized) then resize to requested
        // size.
        let mut v = aligned_vec::AVec::<u8, aligned_vec::RuntimeAlign>::new(4096);
        v.resize(size, 0u8);
        Self(v)
    }
    pub fn len(&self) -> usize { self.0.len() }
    pub fn as_slice(&self) -> &[u8] { &self.0 }
    pub fn as_mut_slice(&mut self) -> &mut [u8] { &mut self.0 }
    pub fn alignment(&self) -> usize { self.0.alignment() }
    pub fn resize(&mut self, new_len: usize) {
        if new_len != self.len() {
            self.0.resize(new_len, 0u8);
        }
    }
}

impl std::ops::Deref for IOBuffer {
    type Target = [u8];
    fn deref(&self) -> &Self::Target { self.as_slice() }
}

impl std::ops::DerefMut for IOBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target { self.as_mut_slice() }
}

impl std::fmt::Debug for IOBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IOBuffer").field("len", &self.len()).field("alignment", &self.alignment()).finish()
    }
}

pub struct IoDevice {
    file: Arc<TokioFile>,
    dev_id: u32,
    dev_name: String,
}

impl IoDevice {
    pub fn dev_id(&self) -> u32 { self.dev_id }
    pub fn dev_name(&self) -> &str { &self.dev_name }
    pub fn file(&self) -> &TokioFile { &self.file }
}

pub struct DriveInterface {}

impl DriveInterface {
    pub fn new() -> Self { Self {} }
}

impl Default for DriveInterface {
    fn default() -> Self { Self::new() }
}

impl DriveInterface {
    pub async fn open_dev(devname: &str, oflags: i32) -> io::Result<Arc<IoDevice>> {
        use std::fs::OpenOptions as StdOpenOptions;
        #[cfg(unix)]
        use std::os::unix::fs::OpenOptionsExt;
        #[cfg(unix)]
        let std_file = StdOpenOptions::new().read(true).write(true).custom_flags(oflags).open(devname)?;
        #[cfg(not(unix))]
        let std_file = StdOpenOptions::new().read(true).write(true).open(devname)?;
        let file = TokioFile::from_std(std_file);
        let dev_id = devname.as_bytes().iter().map(|&b| b as u32).sum();
        Ok(Arc::new(IoDevice { file: Arc::new(file), dev_id, dev_name: devname.to_string() }))
    }

    pub async fn get_size(iodev: &IoDevice) -> io::Result<u64> { Ok(iodev.file.metadata().await?.len()) }

    pub fn close_dev(&self, _iodev: Arc<IoDevice>) {}

    pub async fn read(&self, iodev: &IoDevice, mut buf: IOBuffer, offset: u64) -> (io::Result<usize>, IOBuffer) {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let res = async {
            let mut fh = iodev.file.try_clone().await?;
            fh.seek(io::SeekFrom::Start(offset)).await?;
            fh.read_exact(buf.as_mut_slice()).await?;
            Ok(buf.len())
        }
        .await;
        (res, buf)
    }

    pub async fn write(&self, iodev: &IoDevice, buf: &IOBuffer, offset: u64) -> io::Result<usize> {
        use tokio::io::{AsyncSeekExt, AsyncWriteExt};
        let mut fh = iodev.file.try_clone().await?;
        fh.seek(io::SeekFrom::Start(offset)).await?;
        fh.write_all(buf.as_slice()).await?;
        Ok(buf.len())
    }

    pub async fn readv(
        &self, iodev: &IoDevice, mut bufs: Vec<IOBuffer>, mut offset: u64,
    ) -> (io::Result<usize>, Vec<IOBuffer>) {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let mut fh = match iodev.file.try_clone().await {
            Ok(f) => f,
            Err(e) => return (Err(e), bufs),
        };
        let mut total = 0usize;
        for b in bufs.iter_mut() {
            if let Err(e) = fh.seek(io::SeekFrom::Start(offset)).await {
                return (Err(e), bufs);
            }
            if let Err(e) = fh.read_exact(b.as_mut_slice()).await {
                return (Err(e), bufs);
            }
            let n = b.len();
            total += n;
            offset += n as u64;
        }
        (Ok(total), bufs)
    }

    pub async fn writev(&self, iodev: &IoDevice, bufs: Vec<IOBuffer>, mut offset: u64) -> io::Result<usize> {
        use tokio::io::{AsyncSeekExt, AsyncWriteExt};
        let mut fh = iodev.file.try_clone().await?;
        let mut total = 0usize;
        for b in bufs.into_iter() {
            fh.seek(io::SeekFrom::Start(offset)).await?;
            fh.write_all(b.as_slice()).await?;
            let n = b.len();
            total += n;
            offset += n as u64;
        }
        Ok(total)
    }

    pub async fn write_zero(&self, iodev: &IoDevice, size: u64, offset: u64) -> io::Result<usize> {
        let mut buf = IOBuffer::new(size as usize);
        for b in buf.as_mut_slice().iter_mut() {
            *b = 0;
        }
        self.write(iodev, &buf, offset).await
    }

    pub async fn fsync(&self, iodev: &IoDevice) -> io::Result<()> {
        let fh = iodev.file.try_clone().await?;
        fh.sync_all().await
    }
}
