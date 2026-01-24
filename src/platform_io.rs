/// Platform-specific I/O operations.
///
/// On Linux, this uses `pwrite` + `fallocate` by default. If built with the
/// `io_uring` Cargo feature, it will try to use io_uring for async writes and
/// automatically fall back to `pwrite` if io_uring is unavailable.
use anyhow::Result;
use bytes::Bytes;
use std::path::Path;
use std::sync::OnceLock;

static RUNTIME_IO_BACKEND: OnceLock<&'static str> = OnceLock::new();

fn record_runtime_backend(name: &'static str) {
    let _ = RUNTIME_IO_BACKEND.set(name);
}

/// Returns the detected runtime I/O backend, if known.
pub fn runtime_io_backend() -> Option<&'static str> {
    RUNTIME_IO_BACKEND.get().copied()
}

#[cfg(target_os = "linux")]
mod linux_io {
    use super::*;
    use std::fs::OpenOptions;
    use std::os::unix::fs::OpenOptionsExt;
    use std::os::unix::io::{AsRawFd, IntoRawFd};
    use tokio::task;

    enum Backend {
        Pwrite {
            fd: i32,
        },
        #[cfg(feature = "io_uring")]
        IoUring {
            tx: std::sync::mpsc::Sender<UringRequest>,
        },
    }

    pub struct PlatformFile {
        backend: Backend,
    }

    impl PlatformFile {
        pub async fn create<P: AsRef<Path>>(path: P, size: u64) -> Result<Self> {
            let fd = open_and_allocate(path.as_ref(), size, true).await?;
            Self::from_fd(fd)
        }

        pub async fn open<P: AsRef<Path>>(path: P, size: u64) -> Result<Self> {
            let fd = open_and_allocate(path.as_ref(), size, false).await?;
            Self::from_fd(fd)
        }

        fn from_fd(fd: i32) -> Result<Self> {
            #[cfg(feature = "io_uring")]
            {
                if let Some(tx) = try_start_io_uring_worker(fd)? {
                    super::record_runtime_backend("linux-io_uring");
                    return Ok(PlatformFile {
                        backend: Backend::IoUring { tx },
                    });
                }
            }

            super::record_runtime_backend("linux-pwrite");
            Ok(PlatformFile {
                backend: Backend::Pwrite { fd },
            })
        }

        pub async fn write_at(&self, buf: Vec<u8>, offset: u64) -> Result<()> {
            match &self.backend {
                Backend::Pwrite { fd } => {
                    let fd = *fd;
                    task::spawn_blocking(move || -> Result<()> {
                        let ret = unsafe {
                            libc::pwrite(
                                fd,
                                buf.as_ptr() as *const libc::c_void,
                                buf.len(),
                                offset as libc::off_t,
                            )
                        };

                        if ret < 0 {
                            return Err(std::io::Error::last_os_error().into());
                        }

                        if ret as usize != buf.len() {
                            return Err(anyhow::anyhow!(
                                "Short write: expected {} bytes, wrote {}",
                                buf.len(),
                                ret
                            ));
                        }

                        Ok(())
                    })
                    .await?
                }
                #[cfg(feature = "io_uring")]
                Backend::IoUring { tx } => {
                    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
                    tx.send(UringRequest::Write {
                        buf,
                        offset,
                        completion: done_tx,
                    })
                    .map_err(|_| anyhow::anyhow!("io_uring worker stopped"))?;
                    done_rx
                        .await
                        .map_err(|_| anyhow::anyhow!("io_uring worker dropped completion"))?
                }
            }
        }

        pub async fn sync_all(&self) -> Result<()> {
            match &self.backend {
                Backend::Pwrite { fd } => {
                    let fd = *fd;
                    task::spawn_blocking(move || -> Result<()> {
                        let ret = unsafe { libc::fsync(fd) };
                        if ret != 0 {
                            return Err(std::io::Error::last_os_error().into());
                        }
                        Ok(())
                    })
                    .await?
                }
                #[cfg(feature = "io_uring")]
                Backend::IoUring { tx } => {
                    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
                    tx.send(UringRequest::Sync {
                        completion: done_tx,
                    })
                    .map_err(|_| anyhow::anyhow!("io_uring worker stopped"))?;
                    done_rx
                        .await
                        .map_err(|_| anyhow::anyhow!("io_uring worker dropped completion"))?
                }
            }
        }
    }

    impl Drop for PlatformFile {
        fn drop(&mut self) {
            match &self.backend {
                Backend::Pwrite { fd } => unsafe {
                    libc::close(*fd);
                },
                #[cfg(feature = "io_uring")]
                Backend::IoUring { tx } => {
                    let _ = tx.send(UringRequest::Shutdown);
                }
            }
        }
    }

    async fn open_and_allocate(path: &Path, size: u64, truncate: bool) -> Result<i32> {
        let path = path.to_owned();
        task::spawn_blocking(move || -> Result<i32> {
            let file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(truncate)
                .mode(0o644)
                .open(&path)?;

            // Ensure the file is at least the target size (does not wipe existing data).
            file.set_len(size)?;

            // Try to use fallocate for smaller files. For very large files this can
            // take a long time on some filesystems and hurt "time to first bytes".
            let fd = file.as_raw_fd();
            const FALLOCATE_EAGER_MAX_BYTES: u64 = 8 * 1024 * 1024 * 1024; // 8GiB
            if size <= FALLOCATE_EAGER_MAX_BYTES {
                unsafe {
                    let _ = libc::fallocate(fd, 0, 0, size as libc::off_t);
                }
            }

            // Transfer ownership and prevent the file from being closed when dropped.
            Ok(file.into_raw_fd())
        })
        .await?
    }

    #[cfg(feature = "io_uring")]
    enum UringRequest {
        Write {
            buf: Vec<u8>,
            offset: u64,
            completion: tokio::sync::oneshot::Sender<Result<()>>,
        },
        Sync {
            completion: tokio::sync::oneshot::Sender<Result<()>>,
        },
        Shutdown,
    }

    #[cfg(feature = "io_uring")]
    fn try_start_io_uring_worker(fd: i32) -> Result<Option<std::sync::mpsc::Sender<UringRequest>>> {
        let ring = match io_uring::IoUring::new(256) {
            Ok(ring) => ring,
            Err(e) => {
                tracing::debug!("io_uring unavailable ({}); falling back to pwrite", e);
                return Ok(None);
            }
        };

        let (tx, rx) = std::sync::mpsc::channel::<UringRequest>();
        let thread_result = std::thread::Builder::new()
            .name("snap-fetch-io-uring".to_string())
            .spawn(move || uring_worker_loop(ring, fd, rx));

        if let Err(e) = thread_result {
            tracing::debug!(
                "Failed to spawn io_uring worker thread ({}); falling back to pwrite",
                e
            );
            return Ok(None);
        }

        tracing::debug!("Using io_uring for file writes");
        Ok(Some(tx))
    }

    #[cfg(feature = "io_uring")]
    fn uring_worker_loop(
        mut ring: io_uring::IoUring,
        fd: i32,
        rx: std::sync::mpsc::Receiver<UringRequest>,
    ) {
        use io_uring::{opcode, types};

        let mut shutting_down = false;

        while let Ok(req) = rx.recv() {
            match req {
                UringRequest::Write {
                    buf,
                    offset,
                    completion,
                } => {
                    let len = buf.len();
                    let entry = opcode::Write::new(
                        types::Fd(fd),
                        buf.as_ptr(),
                        len.try_into().unwrap_or(u32::MAX),
                    )
                    .offset(offset)
                    .build()
                    .user_data(1);

                    let result = (|| -> Result<()> {
                        unsafe {
                            ring.submission()
                                .push(&entry)
                                .map_err(|_| anyhow::anyhow!("io_uring submission queue full"))?;
                        }
                        ring.submit_and_wait(1)?;

                        let cqe = ring
                            .completion()
                            .next()
                            .ok_or_else(|| anyhow::anyhow!("io_uring missing completion"))?;
                        let res = cqe.result();
                        if res < 0 {
                            return Err(std::io::Error::from_raw_os_error(-res).into());
                        }

                        let wrote = res as usize;
                        if wrote != len {
                            return Err(anyhow::anyhow!(
                                "Short write: expected {} bytes, wrote {}",
                                len,
                                wrote
                            ));
                        }
                        Ok(())
                    })();

                    let _ = completion.send(result);
                }
                UringRequest::Sync { completion } => {
                    let entry = opcode::Fsync::new(types::Fd(fd)).build().user_data(2);
                    let result = (|| -> Result<()> {
                        unsafe {
                            ring.submission()
                                .push(&entry)
                                .map_err(|_| anyhow::anyhow!("io_uring submission queue full"))?;
                        }
                        ring.submit_and_wait(1)?;
                        let cqe = ring
                            .completion()
                            .next()
                            .ok_or_else(|| anyhow::anyhow!("io_uring missing completion"))?;
                        let res = cqe.result();
                        if res < 0 {
                            return Err(std::io::Error::from_raw_os_error(-res).into());
                        }
                        Ok(())
                    })();

                    let _ = completion.send(result);
                }
                UringRequest::Shutdown => {
                    shutting_down = true;
                    break;
                }
            }
        }

        if !shutting_down {
            tracing::debug!("io_uring worker stopped (channel closed)");
        }

        unsafe {
            libc::close(fd);
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod other_io {
    use super::*;
    use std::sync::Arc;
    use tokio::fs::File;
    use tokio::io::{AsyncSeekExt, AsyncWriteExt};
    use tokio::sync::Mutex;

    pub struct PlatformFile {
        file: Arc<Mutex<File>>,
        current_pos: Arc<Mutex<u64>>,
    }

    impl PlatformFile {
        pub async fn create<P: AsRef<Path>>(path: P, size: u64) -> Result<Self> {
            super::record_runtime_backend("tokio");
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(path.as_ref())
                .await?;

            // Pre-allocate the file
            file.set_len(size).await?;

            Ok(PlatformFile {
                file: Arc::new(Mutex::new(file)),
                current_pos: Arc::new(Mutex::new(0)),
            })
        }

        pub async fn open<P: AsRef<Path>>(path: P, size: u64) -> Result<Self> {
            super::record_runtime_backend("tokio");
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(path.as_ref())
                .await?;

            // Ensure the file is at least the target size (does not wipe existing data).
            file.set_len(size).await?;

            Ok(PlatformFile {
                file: Arc::new(Mutex::new(file)),
                current_pos: Arc::new(Mutex::new(0)),
            })
        }

        pub async fn write_at(&self, buf: Vec<u8>, offset: u64) -> Result<()> {
            let mut file = self.file.lock().await;
            let mut current_pos = self.current_pos.lock().await;

            // Only seek if necessary
            if *current_pos != offset {
                file.seek(std::io::SeekFrom::Start(offset)).await?;
            }

            file.write_all(&buf).await?;
            *current_pos = offset + buf.len() as u64;

            Ok(())
        }

        pub async fn sync_all(&self) -> Result<()> {
            let file = self.file.lock().await;
            file.sync_all().await?;
            Ok(())
        }
    }
}

// Re-export the platform-specific implementation
#[cfg(target_os = "linux")]
pub use linux_io::PlatformFile;

#[cfg(not(target_os = "linux"))]
pub use other_io::PlatformFile;

/// Optimized file writer that batches writes and uses platform-specific optimizations
#[allow(dead_code)]
pub struct OptimizedFileWriter {
    file: PlatformFile,
    write_buffer: Vec<u8>,
    buffer_capacity: usize,
    pending_offset: Option<u64>,
}

#[allow(dead_code)]
impl OptimizedFileWriter {
    pub async fn new<P: AsRef<Path>>(path: P, size: u64, buffer_capacity: usize) -> Result<Self> {
        let file = PlatformFile::create(path, size).await?;
        Ok(OptimizedFileWriter {
            file,
            write_buffer: Vec::with_capacity(buffer_capacity),
            buffer_capacity,
            pending_offset: None,
        })
    }

    pub async fn open<P: AsRef<Path>>(path: P, size: u64, buffer_capacity: usize) -> Result<Self> {
        let file = PlatformFile::open(path, size).await?;
        Ok(OptimizedFileWriter {
            file,
            write_buffer: Vec::with_capacity(buffer_capacity),
            buffer_capacity,
            pending_offset: None,
        })
    }

    pub async fn write_chunk(&mut self, offset: u64, data: &Bytes) -> Result<()> {
        // For Linux with direct I/O, we still benefit from some buffering
        // to reduce the number of system calls

        // If we have a pending write at a different offset, flush first
        if let Some(pending) = self.pending_offset {
            if pending + self.write_buffer.len() as u64 != offset {
                self.flush_buffer().await?;
            }
        }

        // Set pending offset if not set
        if self.pending_offset.is_none() {
            self.pending_offset = Some(offset);
        }

        // Add to buffer
        self.write_buffer.extend_from_slice(data);

        // Flush if buffer is getting full
        if self.write_buffer.len() >= self.buffer_capacity {
            self.flush_buffer().await?;
        }

        Ok(())
    }

    pub async fn flush(&mut self) -> Result<()> {
        self.flush_buffer().await
    }

    async fn flush_buffer(&mut self) -> Result<()> {
        if !self.write_buffer.is_empty() {
            if let Some(offset) = self.pending_offset {
                let buf = std::mem::take(&mut self.write_buffer);
                self.file.write_at(buf, offset).await?;
                self.write_buffer = Vec::with_capacity(self.buffer_capacity);
            }
            self.pending_offset = None;
        }
        Ok(())
    }

    pub async fn finish(mut self) -> Result<()> {
        // Flush any remaining buffered data
        self.flush_buffer().await?;
        self.file.sync_all().await?;
        Ok(())
    }
}

/// Get a string describing the I/O backend chosen at build time.
pub fn io_backend_build() -> &'static str {
    #[cfg(all(target_os = "linux", feature = "io_uring"))]
    {
        "linux-io_uring"
    }

    #[cfg(all(target_os = "linux", not(feature = "io_uring")))]
    {
        "linux-pwrite"
    }

    #[cfg(not(target_os = "linux"))]
    {
        "tokio"
    }
}

/// Get a string describing the I/O backend being used (runtime if known).
pub fn io_backend() -> &'static str {
    runtime_io_backend().unwrap_or_else(io_backend_build)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use tempfile::NamedTempFile;

    #[test]
    fn test_io_backend() {
        #[cfg(all(target_os = "linux", feature = "io_uring"))]
        assert_eq!(io_backend_build(), "linux-io_uring");

        #[cfg(all(target_os = "linux", not(feature = "io_uring")))]
        assert_eq!(io_backend_build(), "linux-pwrite");

        #[cfg(not(target_os = "linux"))]
        assert_eq!(io_backend_build(), "tokio");
    }

    #[tokio::test]
    async fn test_optimized_file_writer_new() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path();
        let file_size = 1024 * 1024; // 1MB
        let buffer_capacity = 4096;

        let writer = OptimizedFileWriter::new(path, file_size, buffer_capacity).await;
        assert!(writer.is_ok());

        let writer = writer.unwrap();
        assert_eq!(writer.buffer_capacity, buffer_capacity);
        assert!(writer.write_buffer.is_empty());
        assert!(writer.pending_offset.is_none());

        // Check that file was created with correct size
        let metadata = tokio::fs::metadata(path).await.unwrap();
        assert_eq!(metadata.len(), file_size);
    }

    #[tokio::test]
    async fn test_optimized_file_writer_single_chunk() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path();
        let file_size = 1024;

        let mut writer = OptimizedFileWriter::new(path, file_size, 512)
            .await
            .unwrap();

        let data = Bytes::from(vec![0x42; 256]);
        writer.write_chunk(0, &data).await.unwrap();

        // Should be buffered, not written yet
        assert_eq!(writer.write_buffer.len(), 256);
        assert_eq!(writer.pending_offset, Some(0));

        // Finish should flush the buffer
        writer.finish().await.unwrap();

        // Verify file contents
        let contents = tokio::fs::read(path).await.unwrap();
        assert_eq!(contents.len(), file_size as usize);
        assert_eq!(&contents[0..256], &vec![0x42; 256]);
    }

    #[tokio::test]
    async fn test_optimized_file_writer_multiple_chunks() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path();
        let file_size = 1024;

        let mut writer = OptimizedFileWriter::new(path, file_size, 128)
            .await
            .unwrap();

        // Write sequential chunks
        let chunk1 = Bytes::from(vec![0x01; 100]);
        let chunk2 = Bytes::from(vec![0x02; 100]);
        let chunk3 = Bytes::from(vec![0x03; 100]);

        writer.write_chunk(0, &chunk1).await.unwrap();
        writer.write_chunk(100, &chunk2).await.unwrap();
        // This should trigger a flush due to buffer size
        writer.write_chunk(200, &chunk3).await.unwrap();

        writer.finish().await.unwrap();

        // Verify file contents
        let contents = tokio::fs::read(path).await.unwrap();
        assert_eq!(&contents[0..100], &vec![0x01; 100]);
        assert_eq!(&contents[100..200], &vec![0x02; 100]);
        assert_eq!(&contents[200..300], &vec![0x03; 100]);
    }

    #[tokio::test]
    async fn test_optimized_file_writer_non_sequential() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path();
        let file_size = 1024;

        let mut writer = OptimizedFileWriter::new(path, file_size, 512)
            .await
            .unwrap();

        // Write non-sequential chunks
        let chunk1 = Bytes::from(vec![0xAA; 100]);
        let chunk2 = Bytes::from(vec![0xBB; 100]);

        writer.write_chunk(0, &chunk1).await.unwrap();
        // Non-sequential write should trigger flush
        writer.write_chunk(500, &chunk2).await.unwrap();

        writer.finish().await.unwrap();

        // Verify file contents
        let contents = tokio::fs::read(path).await.unwrap();
        assert_eq!(&contents[0..100], &vec![0xAA; 100]);
        assert_eq!(&contents[500..600], &vec![0xBB; 100]);
    }

    #[tokio::test]
    async fn test_platform_file_create() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path();
        let size = 2048;

        let file = PlatformFile::create(path, size).await;
        assert!(file.is_ok());

        // Verify file was created with correct size
        let metadata = tokio::fs::metadata(path).await.unwrap();
        assert_eq!(metadata.len(), size);
    }

    #[tokio::test]
    async fn test_platform_file_write_at() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path();
        let size = 1024;

        let file = PlatformFile::create(path, size).await.unwrap();

        // Write at different offsets
        let data1 = vec![0x11; 100];
        let data2 = vec![0x22; 100];

        file.write_at(data1.clone(), 0).await.unwrap();
        file.write_at(data2.clone(), 500).await.unwrap();
        file.sync_all().await.unwrap();

        // Verify contents
        let contents = tokio::fs::read(path).await.unwrap();
        assert_eq!(&contents[0..100], &data1);
        assert_eq!(&contents[500..600], &data2);
    }
}
