use futures_io::*;
use futures_util::io::*;
use std::{
    ffi::CStr,
    io,
    ops::Range,
    pin::Pin,
    task::{Context, Poll},
};

use super::binding;
use log::debug;

#[allow(unused)]
const XD3_DEFAULT_WINSIZE: usize = 1 << 23;
const XD3_DEFAULT_SRCWINSZ: usize = 1 << 26;
/// Number of blocks that make up the xdelta3 source window.
const WINDOW_BLOCKS: usize = 64;
/// Number of blocks kept in the source ring.
///
/// One more than the window: xdelta3 can request the block that is exactly
/// `WINDOW_BLOCKS` behind the newest one.
const RING_BLOCKS: usize = WINDOW_BLOCKS + 1;

/// Describes an I/O or xdelta3 failure while streaming a patch.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StreamError {
    /// Reading the primary input failed.
    #[error("failed to read input: {0}")]
    InputRead(#[source] io::Error),
    /// Reading the source file failed.
    #[error("failed to read source: {0}")]
    SourceRead(#[source] io::Error),
    /// Writing decoded or encoded output failed.
    #[error("failed to write output: {0}")]
    OutputWrite(#[source] io::Error),
    /// Flushing output failed.
    #[error("failed to flush output: {0}")]
    OutputFlush(#[source] io::Error),
    /// The source byte count exceeded the platform's addressable range.
    #[error("source size overflow")]
    SourceSizeOverflow,
    /// An xdelta3 operation failed.
    #[error(
        "xdelta3 error {code}: {message}",
        message = .message.as_deref().unwrap_or("no message")
    )]
    XDelta3 { code: i32, message: Option<String> },
}

fn xdelta_error(stream: &binding::xd3_stream, code: i32) -> StreamError {
    let message = if stream.msg.is_null() {
        None
    } else {
        Some(
            unsafe { CStr::from_ptr(stream.msg) }
                .to_string_lossy()
                .into_owned(),
        )
    };

    StreamError::XDelta3 { code, message }
}

async fn read_until_full_or_eof<R>(reader: &mut R, buffer: &mut [u8]) -> io::Result<usize>
where
    R: AsyncRead + Unpin,
{
    let mut bytes_read = 0;
    while bytes_read < buffer.len() {
        let read_size = reader.read(&mut buffer[bytes_read..]).await?;
        if read_size == 0 {
            break;
        }
        bytes_read += read_size;
    }
    Ok(bytes_read)
}

/// A source that may seek to re-read evicted blocks.
///
/// Adapters support both forward-only and seekable streaming sources.
trait Source: AsyncRead + Unpin {
    /// Reposition to an absolute byte offset.
    ///
    /// `Ok(true)` means the source now reads from `pos`; `Ok(false)` means the
    /// adapter does not support seeking. `Err` reports an I/O failure.
    async fn try_seek(&mut self, pos: u64) -> io::Result<bool>;
}

/// Non-seeking [`Source`] adapter: always reports that seek-back is unavailable.
struct NoSeek<R>(R);

/// Seekable [`Source`] adapter: repositions the underlying reader for seek-back.
struct SeekBack<R>(R);

impl<R: AsyncRead + Unpin> AsyncRead for NoSeek<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_read(cx, buffer)
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for SeekBack<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_read(cx, buffer)
    }
}

impl<R: AsyncRead + Unpin> Source for NoSeek<R> {
    async fn try_seek(&mut self, _pos: u64) -> io::Result<bool> {
        Ok(false)
    }
}

impl<R: AsyncRead + AsyncSeek + Unpin> Source for SeekBack<R> {
    async fn try_seek(&mut self, pos: u64) -> io::Result<bool> {
        self.0.seek(futures_io::SeekFrom::Start(pos)).await?;
        Ok(true)
    }
}

/// Source blocks for xdelta3, served from a ring of the most recent blocks.
///
/// After any error the source position and the ring contents are unspecified,
/// so the buffer must be discarded.
struct SrcBuffer<S> {
    src: binding::xd3_source,
    read: S,
    read_len: usize,
    eof_known: bool,

    block_count: usize,
    block_offset: usize,
    buf: Box<[u8]>,
    scratch: Box<[u8]>,
}

impl<S: Source> SrcBuffer<S> {
    async fn with_source(mut read: S) -> std::result::Result<Self, StreamError> {
        let max_winsize = XD3_DEFAULT_SRCWINSZ;
        let blksize = max_winsize / WINDOW_BLOCKS;
        let ring_size = RING_BLOCKS * blksize;

        let mut src: binding::xd3_source = unsafe { std::mem::zeroed() };
        src.blksize = blksize as u32;
        src.max_winsize = max_winsize as u64;

        let mut buf = Vec::with_capacity(ring_size);
        buf.resize(ring_size, 0u8);

        let read_len = read_until_full_or_eof(&mut read, &mut buf[..max_winsize])
            .await
            .map_err(StreamError::SourceRead)?;
        debug!("SrcBuffer::with_source read_len={}", read_len);

        let scratch = vec![0u8; blksize].into_boxed_slice();

        Ok(Self {
            src,
            read,
            read_len,
            eof_known: read_len != max_winsize,

            block_count: RING_BLOCKS,
            block_offset: 0,
            buf: buf.into_boxed_slice(),
            scratch,
        })
    }

    /// Number of blocks read from the source so far.
    ///
    /// Only meaningful while EOF is unknown: the initial read and every
    /// later fetch fill whole blocks until the first short read, so
    /// `read_len` is block-aligned.
    fn loaded_blocks(&self) -> usize {
        let block_size = self.src.blksize as usize;
        if !self.eof_known {
            debug_assert_eq!(
                self.read_len % block_size,
                0,
                "read frontier must be block-aligned before EOF"
            );
        }
        self.read_len / block_size
    }

    async fn fetch(&mut self) -> std::result::Result<bool, StreamError> {
        let block_size = self.src.blksize as usize;
        let idx = self.loaded_blocks();
        let start = block_size * (idx % self.block_count);
        let r = start..start + block_size;
        let block = &mut self.buf[r.clone()];
        let block_len = block.len();
        let read_len = read_until_full_or_eof(&mut self.read, block)
            .await
            .map_err(StreamError::SourceRead)?;
        block[read_len..].fill(0);
        debug!(
            "range={:?}, block_len={}, read_len={}",
            r, block_len, read_len,
        );

        if idx >= self.block_count {
            self.block_offset = self
                .block_offset
                .checked_add(1)
                .ok_or(StreamError::SourceSizeOverflow)?;
        }
        self.read_len = self
            .read_len
            .checked_add(read_len)
            .ok_or(StreamError::SourceSizeOverflow)?;

        Ok(read_len != block_len)
    }

    async fn prepare(&mut self, idx: usize) -> std::result::Result<(), StreamError> {
        while !self.eof_known && idx >= self.loaded_blocks() {
            debug!(
                "prepare idx={}, block_offset={}, block_count={}",
                idx, self.block_offset, self.block_count
            );
            let eof = self.fetch().await?;
            if eof {
                debug!("eof");
                self.eof_known = true;
                break;
            }
        }
        Ok(())
    }

    fn block_range(&self, idx: usize) -> Range<usize> {
        debug!("idx={}, offset={}", idx, self.block_offset);
        debug_assert!(
            idx >= self.block_offset && idx < self.block_offset + self.block_count,
            "block_range called for an out-of-ring block; getblk must classify first"
        );

        let ring_index = idx % self.block_count;
        let block_size = self.src.blksize as usize;
        let source_offset = idx.saturating_mul(block_size);
        let block_len = self.read_len.saturating_sub(source_offset).min(block_size);
        let start = block_size * ring_index;

        start..start + block_len
    }

    /// Re-read an evicted block into [`SrcBuffer::scratch`].
    ///
    /// Returns `Ok(None)` if the adapter cannot seek. Otherwise, reads the
    /// block and, on success, attempts to restore the source position to
    /// `read_len`. The source position is unspecified after an error.
    ///
    /// # Errors
    /// Returns [`StreamError::SourceSizeOverflow`] if the block offset does not
    /// fit in a `u64`. Returns [`StreamError::SourceRead`] if a seek or read
    /// fails, with kind [`io::ErrorKind::UnexpectedEof`] if the source ends
    /// before the whole block is reread.
    async fn read_evicted_block(
        &mut self,
        blkno: usize,
    ) -> std::result::Result<Option<usize>, StreamError> {
        let block_size = self.src.blksize as usize;
        let start = (blkno as u64)
            .checked_mul(block_size as u64)
            .ok_or(StreamError::SourceSizeOverflow)?;

        if !self
            .read
            .try_seek(start)
            .await
            .map_err(StreamError::SourceRead)?
        {
            return Ok(None);
        }

        let want = if self.eof_known {
            let remaining = (self.read_len as u64).saturating_sub(start);
            (block_size as u64).min(remaining) as usize
        } else {
            block_size
        };

        let (scratch, read) = (&mut self.scratch, &mut self.read);
        let len = read_until_full_or_eof(read, &mut scratch[..want])
            .await
            .map_err(StreamError::SourceRead)?;
        if len < want {
            return Err(StreamError::SourceRead(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "source ended before an evicted block was fully reread",
            )));
        }

        let frontier = self.read_len as u64;
        self.read
            .try_seek(frontier)
            .await
            .map_err(StreamError::SourceRead)?;

        Ok(Some(len))
    }

    async fn getblk(&mut self) -> std::result::Result<(), StreamError> {
        debug!(
            "getsrcblk: curblkno={}, getblkno={}",
            self.src.curblkno, self.src.getblkno,
        );

        let blkno = self.src.getblkno as usize;
        self.prepare(blkno).await?;

        // Evicted blocks must be reread before they are sent to xdelta3.
        let data: &[u8] =
            if blkno >= self.block_offset && blkno < self.block_offset + self.block_count {
                let range = self.block_range(blkno);
                &self.buf[range]
            } else if blkno < self.block_offset {
                match self.read_evicted_block(blkno).await? {
                    Some(len) => &self.scratch[..len],
                    None => {
                        return Err(StreamError::SourceRead(io::Error::new(
                            io::ErrorKind::Unsupported,
                            "source cannot reread an evicted block",
                        )));
                    }
                }
            } else {
                // The source ended before this block entered the ring. Return an error:
                // xdelta3 offsets the block pointer before checking its length.
                return Err(StreamError::SourceRead(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "source block requested past end of source",
                )));
            };

        let src = &mut self.src;

        src.curblkno = src.getblkno;
        src.curblk = data.as_ptr();
        src.onblk = data.len() as u32;

        src.eof_known = self.eof_known as i32;
        if !self.eof_known {
            src.max_blkno = src.curblkno;
            src.onlastblk = src.onblk;
        } else {
            let last_byte = self.read_len.saturating_sub(1);
            let block_size = src.blksize as usize;
            src.max_blkno = (last_byte / block_size) as u64;
            src.onlastblk = if self.read_len == 0 {
                0
            } else {
                (last_byte % block_size + 1) as u32
            };
        }

        Ok(())
    }
}

#[cfg(test)]
impl<R: AsyncRead + Unpin> SrcBuffer<NoSeek<R>> {
    async fn new(read: R) -> std::result::Result<Self, StreamError> {
        Self::with_source(NoSeek(read)).await
    }
}

struct Xd3Stream {
    inner: binding::xd3_stream,
}
impl Xd3Stream {
    fn new() -> Self {
        let inner: binding::xd3_stream = unsafe { std::mem::zeroed() };
        return Self { inner };
    }
}
impl Drop for Xd3Stream {
    fn drop(&mut self) {
        unsafe {
            binding::xd3_free_stream(&mut self.inner as *mut _);
        }
    }
}

/// Decodes a VCDIFF input, returning `None` on failure without the error details.
///
/// Use [`try_decode_async`] to receive the specific I/O or xdelta3 error.
#[deprecated(note = "use try_decode_async to preserve error details")]
pub async fn decode_async<R1, R2, W>(input: R1, src: R2, out: W) -> Option<()>
where
    R1: AsyncRead + Unpin,
    R2: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    try_decode_async(input, src, out).await.ok()
}

/// Decodes a VCDIFF input against a source and streams the result to `out`.
///
/// # Errors
/// Returns [`StreamError`] if reading either input, writing or flushing output,
/// or an xdelta3 operation fails. If an evicted source block is requested,
/// returns [`StreamError::SourceRead`] with [`io::ErrorKind::Unsupported`].
pub async fn try_decode_async<R1, R2, W>(
    input: R1,
    src: R2,
    out: W,
) -> std::result::Result<(), StreamError>
where
    R1: AsyncRead + Unpin,
    R2: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    process_async(Mode::Decode, input, NoSeek(src), out).await
}

/// Decodes a VCDIFF input against a seekable source and streams the result to
/// `out`.
///
/// Unlike [`try_decode_async`], this can seek to read source blocks that have
/// left the in-memory ring.
///
/// # Errors
/// Returns [`StreamError`] if reading either input, writing or flushing output,
/// or an xdelta3 operation fails.
pub async fn try_decode_async_seekable<R1, R2, W>(
    input: R1,
    src: R2,
    out: W,
) -> std::result::Result<(), StreamError>
where
    R1: AsyncRead + Unpin,
    R2: AsyncRead + AsyncSeek + Unpin,
    W: AsyncWrite + Unpin,
{
    process_async(Mode::Decode, input, SeekBack(src), out).await
}

/// Encodes `input` against `src`, returning `None` on failure without the error details.
///
/// Use [`try_encode_async`] to receive the specific I/O or xdelta3 error.
#[deprecated(note = "use try_encode_async to preserve error details")]
pub async fn encode_async<R1, R2, W>(input: R1, src: R2, out: W) -> Option<()>
where
    R1: AsyncRead + Unpin,
    R2: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    try_encode_async(input, src, out).await.ok()
}

/// Encodes `input` against `src` and streams the VCDIFF patch to `out`.
///
/// # Errors
/// Returns [`StreamError`] if reading either input, writing or flushing output,
/// or an xdelta3 operation fails. If an evicted source block is requested,
/// returns [`StreamError::SourceRead`] with [`io::ErrorKind::Unsupported`].
pub async fn try_encode_async<R1, R2, W>(
    input: R1,
    src: R2,
    out: W,
) -> std::result::Result<(), StreamError>
where
    R1: AsyncRead + Unpin,
    R2: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    process_async(Mode::Encode, input, NoSeek(src), out).await
}

/// Encodes `input` against a seekable `src` and streams the VCDIFF patch to
/// `out`.
///
/// Unlike [`try_encode_async`], this can seek to read source blocks that have
/// left the in-memory ring, allowing the encoder to use those matches.
///
/// # Errors
/// Returns [`StreamError`] if reading either input, writing or flushing output,
/// or an xdelta3 operation fails.
pub async fn try_encode_async_seekable<R1, R2, W>(
    input: R1,
    src: R2,
    out: W,
) -> std::result::Result<(), StreamError>
where
    R1: AsyncRead + Unpin,
    R2: AsyncRead + AsyncSeek + Unpin,
    W: AsyncWrite + Unpin,
{
    process_async(Mode::Encode, input, SeekBack(src), out).await
}

enum Mode {
    Encode,
    Decode,
}

async fn process_async<R1, S, W>(
    mode: Mode,
    mut input: R1,
    src: S,
    mut out: W,
) -> std::result::Result<(), StreamError>
where
    R1: AsyncRead + Unpin,
    S: Source,
    W: AsyncWrite + Unpin,
{
    let mut stream = Xd3Stream::new();
    let stream = &mut stream.inner;
    let mut cfg: binding::xd3_config = unsafe { std::mem::zeroed() };
    cfg.winsize = XD3_DEFAULT_WINSIZE as u32;

    let mut src_buf = SrcBuffer::with_source(src).await?;

    let ret = unsafe { binding::xd3_config_stream(stream, &mut cfg) };
    if ret != 0 {
        return Err(xdelta_error(stream, ret));
    }

    let ret = unsafe { binding::xd3_set_source(stream, &mut src_buf.src) };
    if ret != 0 {
        return Err(xdelta_error(stream, ret));
    }

    let input_buf_size = stream.winsize as usize;
    debug!("stream.winsize={}", input_buf_size);
    let mut input_buf = Vec::with_capacity(input_buf_size);
    input_buf.resize(input_buf_size, 0u8);
    let mut eof = false;

    'outer: while !eof {
        let read_size = input
            .read(&mut input_buf)
            .await
            .map_err(StreamError::InputRead)?;
        debug!("read_size={}", read_size);
        if read_size == 0 {
            // xd3_set_flags
            stream.flags = binding::xd3_flags::XD3_FLUSH as i32;
            eof = true;
        }

        // xd3_avail_input
        stream.next_in = input_buf.as_ptr();
        stream.avail_in = read_size as u32;

        loop {
            let ret: binding::xd3_rvalues = unsafe {
                std::mem::transmute(match mode {
                    Mode::Encode => binding::xd3_encode_input(stream),
                    Mode::Decode => binding::xd3_decode_input(stream),
                })
            };

            if stream.msg != std::ptr::null() {
                debug!("ret={:?}, msg={:?}", ret, unsafe {
                    std::ffi::CStr::from_ptr(stream.msg)
                },);
            } else {
                debug!("ret={:?}", ret,);
            }

            use binding::xd3_rvalues::*;
            match ret {
                XD3_INPUT => {
                    continue 'outer;
                    //
                }
                XD3_OUTPUT => {
                    let mut out_data = unsafe {
                        std::slice::from_raw_parts(stream.next_out, stream.avail_out as usize)
                    };
                    while !out_data.is_empty() {
                        let n = out
                            .write(out_data)
                            .await
                            .map_err(StreamError::OutputWrite)?;
                        if n == 0 {
                            return Err(StreamError::OutputWrite(io::Error::new(
                                io::ErrorKind::WriteZero,
                                "output writer made no progress",
                            )));
                        }
                        out_data = &out_data[n..];
                    }

                    // xd3_consume_output
                    stream.avail_out = 0;
                }
                XD3_GETSRCBLK => {
                    src_buf.getblk().await?;
                }
                XD3_GOTHEADER | XD3_WINSTART | XD3_WINFINISH => {
                    // do nothing
                }
                XD3_TOOFARBACK | XD3_INTERNAL | XD3_INVALID | XD3_INVALID_INPUT | XD3_NOSECOND
                | XD3_UNIMPLEMENTED => {
                    return Err(xdelta_error(stream, ret as i32));
                }
            }
        }
    }

    if let Mode::Decode = mode {
        let ret = unsafe { binding::xd3_close_stream(stream) };
        if ret != 0 {
            return Err(xdelta_error(stream, ret));
        }
    }

    out.flush().await.map_err(StreamError::OutputFlush)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io,
        pin::Pin,
        task::{Context, Poll},
    };

    struct ShortReader<'a> {
        bytes: &'a [u8],
        max_read: usize,
    }

    impl AsyncRead for ShortReader<'_> {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            let reader = self.get_mut();
            let read_size = buffer.len().min(reader.max_read).min(reader.bytes.len());
            buffer[..read_size].copy_from_slice(&reader.bytes[..read_size]);
            reader.bytes = &reader.bytes[read_size..];
            Poll::Ready(Ok(read_size))
        }
    }

    /// Bytes of the block most recently published to xdelta3.
    fn served_block<S: Source>(buffer: &SrcBuffer<S>) -> &[u8] {
        assert!(!buffer.src.curblk.is_null());
        assert!(buffer.src.onblk <= buffer.src.blksize);
        // SAFETY: `curblk` is non-null and addresses `onblk <= blksize` bytes of the ring or
        // `scratch`, both owned by `buffer`, which the returned slice borrows.
        unsafe { std::slice::from_raw_parts(buffer.src.curblk, buffer.src.onblk as usize) }
    }

    /// Creates a byte source with `blocks` 1 MiB chunks, each filled with its 1-based index.
    fn numbered_blocks(blocks: usize) -> Vec<u8> {
        const BLOCK_SIZE: usize = 1024 * 1024;
        let mut source = Vec::with_capacity(blocks * BLOCK_SIZE);
        for block in 0..blocks {
            source.resize(source.len() + BLOCK_SIZE, block as u8 + 1);
        }
        source
    }

    struct SeekableReader {
        bytes: Vec<u8>,
        pos: u64,
    }

    impl AsyncRead for SeekableReader {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            let reader = self.get_mut();
            let start = reader.pos as usize;
            let end = start.saturating_add(buffer.len()).min(reader.bytes.len());
            let read_size = end - start;
            buffer[..read_size].copy_from_slice(&reader.bytes[start..end]);
            reader.pos = end as u64;
            Poll::Ready(Ok(read_size))
        }
    }

    impl AsyncSeek for SeekableReader {
        fn poll_seek(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            from: futures_io::SeekFrom,
        ) -> Poll<io::Result<u64>> {
            let reader = self.get_mut();
            let len = reader.bytes.len() as i64;
            let next = match from {
                futures_io::SeekFrom::Start(pos) => pos as i64,
                futures_io::SeekFrom::End(delta) => len + delta,
                futures_io::SeekFrom::Current(delta) => reader.pos as i64 + delta,
            };
            if next < 0 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cannot seek before start",
                )));
            }
            reader.pos = next as u64;
            Poll::Ready(Ok(reader.pos))
        }
    }

    #[test]
    fn source_buffer_fills_initial_window_across_short_reads() {
        let source = vec![0x5a; 1024 * 1024];
        let reader = ShortReader {
            bytes: &source,
            max_read: 4096,
        };

        let source_buffer = futures::executor::block_on(SrcBuffer::new(reader))
            .expect("source reads should succeed");

        assert!(source_buffer.eof_known);
        assert_eq!(source_buffer.read_len, source.len());
        assert_eq!(source_buffer.block_range(0).len(), source.len());
        assert_eq!(source_buffer.block_range(1).len(), 0);
    }

    #[test]
    fn source_buffer_fills_wrapped_block_and_tracks_partial_eof() {
        const BLOCK_SIZE: usize = 1024 * 1024;
        const PARTIAL_BLOCK_SIZE: usize = BLOCK_SIZE / 2;
        const RING_SIZE: usize = RING_BLOCKS * BLOCK_SIZE;

        let source = vec![0x5a; RING_SIZE + PARTIAL_BLOCK_SIZE];
        let reader = ShortReader {
            bytes: &source,
            max_read: 4096,
        };
        let mut source_buffer = futures::executor::block_on(SrcBuffer::new(reader))
            .expect("initial source reads should succeed");

        assert!(!source_buffer.eof_known);
        assert_eq!(source_buffer.read_len, XD3_DEFAULT_SRCWINSZ);

        source_buffer.src.getblkno = source_buffer.block_count as u64;
        futures::executor::block_on(source_buffer.getblk())
            .expect("wrapped source reads should succeed");

        assert!(source_buffer.eof_known);
        assert_eq!(source_buffer.read_len, source.len());
        assert_eq!(
            source_buffer.block_range(RING_BLOCKS).len(),
            PARTIAL_BLOCK_SIZE
        );
        assert_eq!(source_buffer.src.onblk, PARTIAL_BLOCK_SIZE as u32);
        assert_eq!(source_buffer.src.max_blkno, RING_BLOCKS as u64);
        assert_eq!(source_buffer.src.onlastblk, PARTIAL_BLOCK_SIZE as u32);
        assert!(source_buffer.buf[PARTIAL_BLOCK_SIZE..BLOCK_SIZE]
            .iter()
            .all(|byte| *byte == 0));
    }

    #[test]
    fn source_buffer_seek_back_serves_evicted_block_and_restores_frontier() {
        const BLOCK_SIZE: usize = 1024 * 1024;
        let source: Vec<u8> = (0..(3 * BLOCK_SIZE)).map(|i| (i % 251) as u8).collect();
        let reader = SeekableReader {
            bytes: source.clone(),
            pos: 0,
        };

        let mut source_buffer =
            futures::executor::block_on(SrcBuffer::with_source(SeekBack(reader)))
                .expect("seekable source should initialize");
        assert!(source_buffer.eof_known);
        assert_eq!(source_buffer.read_len, source.len());

        // Pretend block 0 has already left the ring, then request it.
        source_buffer.block_offset = 1;
        source_buffer.src.getblkno = 0;
        futures::executor::block_on(source_buffer.getblk()).expect("seek-back read should succeed");

        assert_eq!(source_buffer.src.onblk as usize, BLOCK_SIZE);
        let served = unsafe {
            std::slice::from_raw_parts(source_buffer.src.curblk, source_buffer.src.onblk as usize)
        };
        assert_eq!(served, &source[..BLOCK_SIZE]);
        // The forward frontier must be restored for the next sequential fetch.
        assert_eq!(source_buffer.read.0.pos, source.len() as u64);
    }

    #[test]
    fn source_buffer_seek_back_with_unknown_eof_keeps_forward_reads_aligned() {
        const BLOCK_SIZE: usize = 1024 * 1024;
        // Two blocks past the ring, ensures the end of the source is not known yet.
        let source = numbered_blocks(RING_BLOCKS + 2);
        let reader = SeekableReader {
            bytes: source,
            pos: 0,
        };

        let mut source_buffer =
            futures::executor::block_on(SrcBuffer::with_source(SeekBack(reader)))
                .expect("seekable source should initialize");
        assert!(!source_buffer.eof_known);

        // Requesting the first block past the ring evicts block 0.
        source_buffer.src.getblkno = RING_BLOCKS as u64;
        futures::executor::block_on(source_buffer.getblk()).expect("forward read should succeed");
        assert!(!source_buffer.eof_known);

        source_buffer.src.getblkno = 0;
        futures::executor::block_on(source_buffer.getblk()).expect("seek-back read should succeed");
        assert_eq!(source_buffer.src.eof_known, 0);
        let served = served_block(&source_buffer);
        assert_eq!(served.len(), BLOCK_SIZE);
        assert!(served.iter().all(|byte| *byte == 1));

        // The next forward fetch must continue after the last block read, not after block 0.
        source_buffer.src.getblkno = RING_BLOCKS as u64 + 1;
        futures::executor::block_on(source_buffer.getblk()).expect("forward read should succeed");
        let served = served_block(&source_buffer);
        assert_eq!(served.len(), BLOCK_SIZE);
        assert!(served.iter().all(|byte| *byte == RING_BLOCKS as u8 + 2));
    }

    #[test]
    fn source_buffer_keeps_oldest_block_while_window_block_is_requested() {
        // One block past the ring, so the end of the source is not known yet.
        let reader = SeekableReader {
            bytes: numbered_blocks(RING_BLOCKS + 1),
            pos: 0,
        };
        let mut source_buffer = futures::executor::block_on(SrcBuffer::with_source(NoSeek(reader)))
            .expect("source should initialize");
        assert!(!source_buffer.eof_known);
        assert_eq!(source_buffer.read_len, XD3_DEFAULT_SRCWINSZ);

        // The window reaches from block 0 to block `WINDOW_BLOCKS` inclusive.
        source_buffer.src.getblkno = WINDOW_BLOCKS as u64;
        futures::executor::block_on(source_buffer.getblk()).expect("window block should be served");
        assert_eq!(served_block(&source_buffer).len(), 1024 * 1024);
        assert!(served_block(&source_buffer)
            .iter()
            .all(|byte| *byte == WINDOW_BLOCKS as u8 + 1));
        source_buffer.src.getblkno = 0;
        futures::executor::block_on(source_buffer.getblk()).expect("block 0 should still be held");
        assert!(served_block(&source_buffer).iter().all(|byte| *byte == 1));

        // Reading the first block past the ring finally evicts block 0.
        source_buffer.src.getblkno = RING_BLOCKS as u64;
        futures::executor::block_on(source_buffer.getblk()).expect("forward read should succeed");
        source_buffer.src.getblkno = 0;
        let result = futures::executor::block_on(source_buffer.getblk());
        assert!(matches!(
            result,
            Err(StreamError::SourceRead(ref error)) if error.kind() == io::ErrorKind::Unsupported
        ));
    }

    #[test]
    fn source_buffer_loads_partial_extra_block_without_evicting_first() {
        const BLOCK_SIZE: usize = 1024 * 1024;
        let source = vec![0x5a; XD3_DEFAULT_SRCWINSZ + BLOCK_SIZE / 2];
        let mut source_buffer = futures::executor::block_on(SrcBuffer::new(source.as_slice()))
            .expect("source should initialize");

        assert!(!source_buffer.eof_known);
        source_buffer.src.getblkno = WINDOW_BLOCKS as u64;
        futures::executor::block_on(source_buffer.getblk())
            .expect("partial block should be served");
        assert!(source_buffer.eof_known);
        assert_eq!(source_buffer.src.onblk as usize, BLOCK_SIZE / 2);
        assert_eq!(
            served_block(&source_buffer),
            &source[XD3_DEFAULT_SRCWINSZ..]
        );
        assert_eq!(source_buffer.src.max_blkno, WINDOW_BLOCKS as u64);
        assert_eq!(source_buffer.src.onlastblk as usize, BLOCK_SIZE / 2);

        source_buffer.src.getblkno = 0;
        futures::executor::block_on(source_buffer.getblk()).expect("block 0 should still be held");
        assert_eq!(served_block(&source_buffer), &source[..BLOCK_SIZE]);
    }

    #[test]
    fn source_buffer_discovers_eof_at_window_boundary_without_eviction() {
        const BLOCK_SIZE: usize = 1024 * 1024;
        let source = vec![0x5a; XD3_DEFAULT_SRCWINSZ];
        let mut source_buffer = futures::executor::block_on(SrcBuffer::new(source.as_slice()))
            .expect("source should initialize");

        assert!(!source_buffer.eof_known);
        source_buffer.src.getblkno = WINDOW_BLOCKS as u64;
        futures::executor::block_on(source_buffer.getblk()).expect("empty block should be served");
        assert!(source_buffer.eof_known);
        assert_eq!(source_buffer.src.onblk, 0);
        assert_eq!(source_buffer.src.max_blkno, WINDOW_BLOCKS as u64 - 1);
        assert_eq!(source_buffer.src.onlastblk as usize, BLOCK_SIZE);

        source_buffer.src.getblkno = 0;
        futures::executor::block_on(source_buffer.getblk()).expect("block 0 should still be held");
        assert_eq!(served_block(&source_buffer), &source[..BLOCK_SIZE]);
    }

    #[test]
    fn source_buffer_rejects_short_reread_of_evicted_block() {
        const BLOCK_SIZE: usize = 1024 * 1024;
        let reader = SeekableReader {
            bytes: vec![0x5au8; 3 * BLOCK_SIZE],
            pos: 0,
        };

        let mut source_buffer =
            futures::executor::block_on(SrcBuffer::with_source(SeekBack(reader)))
                .expect("seekable source should initialize");

        // The source loses most of its data after the forward pass measured it.
        source_buffer.read.0.bytes.truncate(BLOCK_SIZE / 2);
        source_buffer.block_offset = 1;
        source_buffer.src.getblkno = 0;
        let result = futures::executor::block_on(source_buffer.getblk());

        assert!(matches!(
            result,
            Err(StreamError::SourceRead(ref error)) if error.kind() == io::ErrorKind::UnexpectedEof
        ));
        assert!(source_buffer.src.curblk.is_null());
    }

    #[test]
    fn source_buffer_rejects_evicted_block_when_unseekable() {
        const BLOCK_SIZE: usize = 1024 * 1024;
        let source = vec![0x5au8; 3 * BLOCK_SIZE];
        let reader = SeekableReader {
            bytes: source,
            pos: 0,
        };

        let mut source_buffer = futures::executor::block_on(SrcBuffer::with_source(NoSeek(reader)))
            .expect("source should initialize");

        // Request a block that is behind the ring from a non-seekable source.
        source_buffer.block_offset = 1;
        source_buffer.src.getblkno = 0;
        let result = futures::executor::block_on(source_buffer.getblk());

        assert!(matches!(
            result,
            Err(StreamError::SourceRead(ref error)) if error.kind() == io::ErrorKind::Unsupported
        ));
        assert!(source_buffer.src.curblk.is_null());
    }

    #[test]
    fn decode_reports_unavailable_block_and_seekable_decode_succeeds() {
        const SEGMENT_SIZE: usize = 16 * 1024;
        const RING_SIZE: usize = RING_BLOCKS * 1024 * 1024;
        let mut source = vec![0; RING_SIZE + SEGMENT_SIZE];
        let (first, last) = source.split_at_mut(RING_SIZE);
        let mut state = 0x9e37_79b9_u32;
        for byte in first[..SEGMENT_SIZE].iter_mut().chain(last.iter_mut()) {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            *byte = (state >> 16) as u8;
        }

        let mut target = Vec::with_capacity(2 * SEGMENT_SIZE);
        target.extend_from_slice(&source[RING_SIZE..]);
        target.extend_from_slice(&source[..SEGMENT_SIZE]);
        let patch = crate::encode(&target, &source).expect("patch encoding should succeed");

        let mut output = futures::io::Cursor::new(Vec::new());
        let result = futures::executor::block_on(try_decode_async(
            futures::io::Cursor::new(&patch),
            futures::io::Cursor::new(&source),
            &mut output,
        ));
        assert!(matches!(
            result,
            Err(StreamError::SourceRead(ref error)) if error.kind() == io::ErrorKind::Unsupported
        ));

        let mut output = futures::io::Cursor::new(Vec::new());
        futures::executor::block_on(try_decode_async_seekable(
            futures::io::Cursor::new(&patch),
            futures::io::Cursor::new(&source),
            &mut output,
        ))
        .expect("seekable decode should succeed");
        assert_eq!(output.into_inner(), target);
    }
}
