//! Reading blobs back from Azure with bounded memory.
//!
//! [`BlobReader`] is a `std::io::Read + Seek` over sequential range GETs:
//! `seek` just moves the next range offset, so random access costs one HTTP
//! request per jump and memory stays at one chunk buffer. This is the seekable
//! input `libxcsv` requires — a multipart body can't provide it, but a
//! committed blob can.
//!
//! Reads happen through `Handle::block_on`, so the reader is meant for
//! `spawn_blocking` contexts (the conversion thread, the pump thread).

use std::io::{Read, Seek, SeekFrom};
use std::num::NonZeroUsize;

use bytes::{BufMut, Bytes, BytesMut};
use futures_util::StreamExt;
use tokio::runtime::Handle;

use azure_storage_blob::models::{BlobClientDownloadOptions, BlobClientGetPropertiesResultHeaders};

use super::blob::Blobs;

/// Default range window per GET. One buffer per reader; 256 KiB keeps RSS flat
/// and matches the upload block size.
pub const CHUNK_BYTES: u64 = 256 * 1024;

/// An opened blob: client, length and the read chunk size.
pub struct BlobSource {
    client: azure_storage_blob::clients::BlobClient,
    total: u64,
    chunk_bytes: u64,
}

impl BlobSource {
    /// Fetch the blob's length and take a client for range reads.
    pub async fn open(blobs: &Blobs, path: &str, chunk_bytes: u64) -> laravel::Result<Self> {
        let client = blobs.client_for(path)?;

        let properties = client
            .get_properties(None)
            .await
            .map_err(upstream("failed to get blob properties"))?;
        let total = properties
            .content_length()
            .map_err(upstream("failed to read blob content-length"))?
            .ok_or_else(|| laravel::abort_with(502, "blob content-length is unavailable"))?;

        Ok(Self {
            client,
            total,
            chunk_bytes: chunk_bytes.max(1),
        })
    }

    pub fn total_bytes(&self) -> u64 {
        self.total
    }

    /// The seekable reader. Call from a `spawn_blocking` context (it blocks on
    /// the runtime handle for each range fetch).
    pub fn reader(self, handle: Handle) -> BlobReader {
        BlobReader {
            client: self.client,
            handle,
            total: self.total,
            chunk_bytes: self.chunk_bytes,
            offset: 0,
            buffer: BytesMut::new(),
            buffer_offset: 0,
        }
    }

    pub fn chunk_bytes(&self) -> u64 {
        self.chunk_bytes
    }
}

fn upstream(context: &str) -> impl Fn(azure_core::Error) -> laravel::Error + '_ {
    move |error| laravel::abort_with(502, format!("blob storage error: {context}: {error}"))
}

/// The absolute offset a `Seek` resolves to, clamped into `0..=total`.
fn seek_target(total: u64, current: u64, position: SeekFrom) -> u64 {
    let target = match position {
        SeekFrom::Start(offset) => offset as i64,
        SeekFrom::Current(delta) => current as i64 + delta,
        SeekFrom::End(delta) => total as i64 + delta,
    };
    target.clamp(0, total as i64) as u64
}

/// `Read + Seek` over one blob through range GETs.
pub struct BlobReader {
    client: azure_storage_blob::clients::BlobClient,
    handle: Handle,
    total: u64,
    chunk_bytes: u64,
    /// Next blob offset a read serves from.
    offset: u64,
    /// Downloaded-but-unconsumed bytes.
    buffer: BytesMut,
    /// Blob offset of `buffer[0]`.
    buffer_offset: u64,
}

impl BlobReader {
    /// Fetch the range starting at `self.offset` into the buffer.
    fn fill(&mut self) -> std::io::Result<()> {
        let end = (self.offset + self.chunk_bytes).min(self.total);
        let range = self.offset..end;

        let fetched = self.handle.block_on(async {
            let options = BlobClientDownloadOptions {
                range: Some(range.clone().into()),
                parallel: NonZeroUsize::new(1),
                partition_size: NonZeroUsize::try_from(self.chunk_bytes as usize).ok(),
                ..Default::default()
            };
            let response = self
                .client
                .download(Some(options))
                .await
                .map_err(|error| std::io::Error::other(format!("azure range download failed: {error}")))?;

            let mut body = response.body;
            let mut buffer = BytesMut::new();
            while let Some(chunk) = body.next().await {
                let chunk: Bytes =
                    chunk.map_err(|error| std::io::Error::other(format!("azure blob stream failed: {error}")))?;
                buffer.put(chunk);
            }
            Ok::<_, std::io::Error>(buffer)
        })?;

        if fetched.len() as u64 != end - self.offset {
            return Err(std::io::Error::other(format!(
                "azure range download returned {} of {} bytes",
                fetched.len(),
                end - self.offset
            )));
        }

        self.buffer = fetched;
        self.buffer_offset = self.offset;
        Ok(())
    }
}

impl Read for BlobReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.offset >= self.total {
            return Ok(0);
        }
        if self.buffer_offset != self.offset || self.buffer.is_empty() {
            self.fill()?;
        }

        let count = buf.len().min(self.buffer.len());
        buf[..count].copy_from_slice(&self.buffer[..count]);
        let _ = self.buffer.split_to(count);
        self.buffer_offset += count as u64;
        self.offset += count as u64;
        Ok(count)
    }
}

impl Seek for BlobReader {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.offset = seek_target(self.total, self.offset, position);
        self.buffer.clear();
        self.buffer_offset = self.offset;
        Ok(self.offset)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reader is exercised end-to-end against Azurite in `tests/ingest.rs`;
    /// seek arithmetic is pure and checked here.
    #[test]
    fn seek_positions_clamp_into_bounds() {
        assert_eq!(seek_target(100, 0, SeekFrom::Start(10)), 10);
        assert_eq!(seek_target(100, 10, SeekFrom::Current(-5)), 5);
        assert_eq!(seek_target(100, 10, SeekFrom::End(-1)), 99);
        assert_eq!(seek_target(100, 10, SeekFrom::Start(1_000)), 100);
        assert_eq!(seek_target(100, 10, SeekFrom::Current(-1_000)), 0);
        assert_eq!(seek_target(100, 10, SeekFrom::End(0)), 100);
    }
}
