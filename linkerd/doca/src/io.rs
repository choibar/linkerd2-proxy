//! [`DmeshIo`]: a connection's `AsyncRead + AsyncWrite` over DMA memory, which
//! the outbound stack uses as it would a TCP socket.
//!
//! The driver holds the other end, a [`DmeshIoHandle`]. Received bytes stay where
//! the DMA put them: the driver hands over segments of the receive staging, and
//! `poll_read` copies from there into the caller's buffer. Written bytes are
//! copied once, into the transmit memory, which the driver publishes from there.
//! Writes between two passes of the driver go out together.

use std::{
    collections::VecDeque,
    fmt, io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

use linkerd_io::{Peek, PeerAddr};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::qdelay;

/// How many empty chunks a connection to another node holds for its next writes.
const TX_CHUNKS: usize = 8;

/// Registered memory for one frame to another node.
struct TxChunk {
    token: u32,
    base: usize,
    capacity: usize,
    written: usize,
    /// The driver built the frame's header: nothing may be appended.
    sealed: bool,
}

/// Where written bytes wait for the driver.
enum TxMemory {
    /// None yet: writers wait.
    Pending,
    /// A ring. Byte `n` of the stream lies at `n % len`.
    Ring { base: usize, len: usize },
    /// Chunks of the worker's peer arena, one frame each.
    Chunks(VecDeque<TxChunk>),
}

struct Inner {
    /// The receive staging, and its unread segments as (offset, length).
    rx_base: usize,
    rx_len: usize,
    rx_segments: VecDeque<(u32, u32)>,
    /// How much of the first segment was read.
    rx_read: usize,
    /// The end of the last segment read to its end, until the driver takes it.
    rx_consumed: Option<u32>,
    rx_closed: bool,
    rx_waker: Option<Waker>,

    /// Stream positions: written >= published >= completed. The bytes between
    /// completed and written still belong to the transmit memory.
    tx: TxMemory,
    tx_written: u64,
    tx_published: u64,
    tx_completed: u64,
    tx_chunk_wanted: bool,
    tx_closed: bool,
    tx_waker: Option<Waker>,
    /// The driver took the end of stream.
    fin_taken: bool,

    /// The memory of both directions is gone.
    detached: bool,
    driver_waker: Option<Waker>,

    /// With `qdelay`: when each segment not yet read was delivered, and when the
    /// oldest unpublished byte was written.
    delays: Option<Box<qdelay::Delays>>,
    rx_delivered_ns: VecDeque<u64>,
    tx_written_ns: Option<u64>,
}

fn wake(waker: &mut Option<Waker>) {
    if let Some(waker) = waker.take() {
        waker.wake();
    }
}

impl Inner {
    fn delays(&mut self) -> &mut qdelay::Delays {
        self.delays.get_or_insert_with(Default::default)
    }

    fn fin_ready(&self) -> bool {
        self.tx_closed && !self.fin_taken && self.tx_completed == self.tx_written
    }

    /// Copies what fits of `data` into the transmit memory.
    fn write(&mut self, data: &[u8]) -> usize {
        match &mut self.tx {
            TxMemory::Pending => 0,
            TxMemory::Ring { base, len } => {
                let room = *len - (self.tx_written - self.tx_completed) as usize;
                let count = data.len().min(room);
                let offset = (self.tx_written % *len as u64) as usize;
                let (head, tail) = data[..count].split_at(count.min(*len - offset));
                let base = *base as *mut u8;
                // SAFETY: the ring stays mapped until `detach`, which takes this
                // lock, and no copy reads its bytes from `written` up to
                // `completed + len`.
                unsafe {
                    std::ptr::copy_nonoverlapping(head.as_ptr(), base.add(offset), head.len());
                    std::ptr::copy_nonoverlapping(tail.as_ptr(), base, tail.len());
                }
                count
            }
            TxMemory::Chunks(chunks) => {
                let mut open = chunks.iter_mut();
                let Some(chunk) = open.find(|c| !c.sealed && c.written < c.capacity) else {
                    self.tx_chunk_wanted = true;
                    wake(&mut self.driver_waker);
                    return 0;
                };
                let count = data.len().min(chunk.capacity - chunk.written);
                // SAFETY: the chunk is this connection's until it is published or
                // detached, both under this lock.
                unsafe {
                    let end = (chunk.base as *mut u8).add(chunk.written);
                    std::ptr::copy_nonoverlapping(data.as_ptr(), end, count);
                }
                chunk.written += count;
                count
            }
        }
    }
}

/// The connection's end.
pub struct DmeshIo {
    inner: Arc<Mutex<Inner>>,
    peer: SocketAddr,
}

/// The driver's end.
pub struct DmeshIoHandle {
    inner: Arc<Mutex<Inner>>,
}

/// `peer` is the flow's source, which the connection reports as its peer.
pub fn dmesh_io_pair(peer: SocketAddr) -> (DmeshIo, DmeshIoHandle) {
    let inner = Arc::new(Mutex::new(Inner {
        rx_base: 0,
        rx_len: 0,
        rx_segments: VecDeque::new(),
        rx_read: 0,
        rx_consumed: None,
        rx_closed: false,
        rx_waker: None,
        tx: TxMemory::Pending,
        tx_written: 0,
        tx_published: 0,
        tx_completed: 0,
        tx_chunk_wanted: false,
        tx_closed: false,
        tx_waker: None,
        fin_taken: false,
        detached: false,
        driver_waker: None,
        delays: None,
        rx_delivered_ns: VecDeque::new(),
        tx_written_ns: None,
    }));
    let handle = DmeshIoHandle {
        inner: inner.clone(),
    };
    (DmeshIo { inner, peer }, handle)
}

impl fmt::Debug for DmeshIo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DmeshIo").field("peer", &self.peer).finish()
    }
}

impl AsyncRead for DmeshIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let mut inner = self.inner.lock().unwrap();
        let Some(&(offset, len)) = inner.rx_segments.front() else {
            if inner.rx_closed {
                return Poll::Ready(Ok(())); // end of stream
            }
            inner.rx_waker = Some(cx.waker().clone());
            return Poll::Pending;
        };
        if inner.rx_read == 0 {
            if let Some(delivered) = inner.rx_delivered_ns.pop_front() {
                let waited = qdelay::now_ns().saturating_sub(delivered);
                inner.delays().rx.record(waited);
            }
        }
        let start = offset as usize + inner.rx_read;
        let count = buf.remaining().min(len as usize - inner.rx_read);
        debug_assert!(start + count <= inner.rx_len);
        // SAFETY: the segment lies in the staging, which stays mapped until
        // `detach`, which takes this lock; the DMA does not write a segment again
        // before `rx_consumed` passed it.
        buf.put_slice(unsafe {
            std::slice::from_raw_parts((inner.rx_base as *const u8).add(start), count)
        });
        inner.rx_read += count;
        if inner.rx_read == len as usize {
            inner.rx_segments.pop_front();
            inner.rx_read = 0;
            inner.rx_consumed = Some(offset + len);
            wake(&mut inner.driver_waker);
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for DmeshIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut inner = self.inner.lock().unwrap();
        if inner.tx_closed || inner.detached {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let count = inner.write(data);
        if count == 0 {
            inner.tx_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        inner.tx_written += count as u64;
        if qdelay::on() && inner.tx_written_ns.is_none() {
            inner.tx_written_ns = Some(qdelay::now_ns());
        }
        wake(&mut inner.driver_waker);
        Poll::Ready(Ok(count))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.close_tx();
        Poll::Ready(Ok(()))
    }
}

impl DmeshIo {
    fn close_tx(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.tx_closed = true;
        wake(&mut inner.driver_waker);
    }
}

impl Drop for DmeshIo {
    fn drop(&mut self) {
        self.close_tx();
    }
}

#[async_trait::async_trait]
impl Peek for DmeshIo {
    /// There is no peeking; with 0 bytes, protocol detection reads and replays.
    async fn peek(&self, _: &mut [u8]) -> io::Result<usize> {
        Ok(0)
    }
}

impl PeerAddr for DmeshIo {
    fn peer_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.peer)
    }
}

impl DmeshIoHandle {
    /// Where the segments lie. Comes before the first of them.
    pub(crate) fn set_rx_staging(&self, base: usize, len: usize) {
        let mut inner = self.inner.lock().unwrap();
        inner.rx_base = base;
        inner.rx_len = len;
    }

    /// Writes go into this ring.
    pub(crate) fn set_tx_staging(&self, base: usize, len: usize) {
        let mut inner = self.inner.lock().unwrap();
        inner.tx = TxMemory::Ring { base, len };
        wake(&mut inner.tx_waker);
    }

    /// Writes go into chunks from `add_tx_chunk`.
    pub(crate) fn use_tx_chunks(&self) {
        self.inner.lock().unwrap().tx = TxMemory::Chunks(VecDeque::new());
    }

    pub(crate) fn wants_tx_chunk(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        !inner.tx_closed
            && matches!(&inner.tx, TxMemory::Chunks(chunks) if chunks.len() < TX_CHUNKS)
    }

    pub(crate) fn add_tx_chunk(&self, token: u32, base: usize, capacity: usize) {
        let mut inner = self.inner.lock().unwrap();
        // The connection may have closed since `wants_tx_chunk`. The chunk stays
        // the peer connection's, which reclaims it when it is detached.
        if inner.tx_closed {
            return;
        }
        let TxMemory::Chunks(chunks) = &mut inner.tx else {
            return;
        };
        chunks.push_back(TxChunk {
            token,
            base,
            capacity,
            written: 0,
            sealed: false,
        });
        inner.tx_chunk_wanted = false;
        wake(&mut inner.tx_waker);
    }

    /// The memory of both directions is about to go. When this returns no read or
    /// write touches it any more: reads return end of stream, writes fail.
    pub(crate) fn detach(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.detached = true;
        inner.rx_closed = true;
        inner.rx_segments.clear();
        inner.rx_delivered_ns.clear();
        inner.rx_read = 0;
        inner.tx = TxMemory::Pending;
        wake(&mut inner.rx_waker);
        wake(&mut inner.tx_waker);
    }

    /// The bytes at `offset` arrived.
    pub(crate) fn push_segment(&self, offset: u32, len: u32) {
        let mut inner = self.inner.lock().unwrap();
        inner.rx_segments.push_back((offset, len));
        if qdelay::on() {
            inner.rx_delivered_ns.push_back(qdelay::now_ns());
        }
        wake(&mut inner.rx_waker);
    }

    /// Nothing follows the segments pushed so far.
    pub(crate) fn close_rx(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.rx_closed = true;
        wake(&mut inner.rx_waker);
    }

    /// The staging offset up to which everything was read, when it moved.
    pub(crate) fn take_rx_consumed(&self) -> Option<u32> {
        self.inner.lock().unwrap().rx_consumed.take()
    }

    /// The next bytes to publish: (ring offset, length), up to the ring's end, or
    /// (chunk token, length). `advance_published` tells how many were.
    pub(crate) fn staged(&self) -> Option<(u32, u32)> {
        let mut inner = self.inner.lock().unwrap();
        let (written, published) = (inner.tx_written, inner.tx_published);
        match &mut inner.tx {
            TxMemory::Pending => None,
            TxMemory::Ring { len, .. } => {
                let offset = (published % *len as u64) as usize;
                let count = ((written - published) as usize).min(*len - offset);
                (count > 0).then_some((offset as u32, count as u32))
            }
            TxMemory::Chunks(chunks) => {
                let chunk = chunks.front_mut().filter(|chunk| chunk.written > 0)?;
                // The frame's length is fixed now, also when the driver has to try
                // again later.
                chunk.sealed = true;
                Some((chunk.token, chunk.written as u32))
            }
        }
    }

    /// The transport took `count` of the staged bytes, of a chunk all or none.
    /// Their memory is still in use.
    pub(crate) fn advance_published(&self, count: u32) {
        if count == 0 {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        if let TxMemory::Chunks(chunks) = &mut inner.tx {
            let chunk = chunks.pop_front().expect("published chunk");
            assert!(chunk.sealed && count as usize == chunk.written);
        }
        inner.tx_published += u64::from(count);
        debug_assert!(inner.tx_published <= inner.tx_written);
        if inner.tx_published == inner.tx_written {
            if let Some(written) = inner.tx_written_ns.take() {
                let waited = qdelay::now_ns().saturating_sub(written);
                inner.delays().tx.record(waited);
            }
        }
    }

    /// The first `end` bytes of the stream arrived: a ring's room is free again.
    pub(crate) fn advance_completed(&self, end: u64) -> io::Result<()> {
        let mut inner = self.inner.lock().unwrap();
        if inner.detached || end == inner.tx_completed {
            return Ok(());
        }
        if end < inner.tx_completed || end > inner.tx_published {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "completion outside the published bytes",
            ));
        }
        inner.tx_completed = end;
        wake(&mut inner.tx_waker);
        if inner.tx_closed {
            wake(&mut inner.driver_waker);
        }
        Ok(())
    }

    /// True once, when the connection writes no more and all it wrote arrived.
    pub(crate) fn take_fin(&self) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let ready = inner.fin_ready();
        inner.fin_taken |= ready;
        ready
    }

    /// Ready while the connection left the driver something to do.
    pub(crate) fn poll_driver_ready(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut inner = self.inner.lock().unwrap();
        if std::mem::take(&mut inner.tx_chunk_wanted)
            || inner.rx_consumed.is_some()
            || inner.tx_written > inner.tx_published
            || inner.fin_ready()
        {
            return Poll::Ready(());
        }
        inner.driver_waker = Some(cx.waker().clone());
        Poll::Pending
    }

    /// The delays recorded since the last call.
    pub(crate) fn take_qdelay(&self) -> Option<Box<qdelay::Delays>> {
        self.inner.lock().unwrap().delays.take()
    }

    /// Delivers `bytes` from memory of their own.
    #[cfg(test)]
    pub(crate) fn push_bytes(&self, bytes: &[u8]) {
        let staging: &'static [u8] = Box::leak(bytes.to_vec().into_boxed_slice());
        self.set_rx_staging(staging.as_ptr() as usize, staging.len());
        self.push_segment(0, staging.len() as u32);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn pair() -> (DmeshIo, DmeshIoHandle) {
        dmesh_io_pair("127.0.0.1:40000".parse().unwrap())
    }

    #[test]
    fn peer_chunks_keep_headers_and_sealed_payloads_immutable() {
        let (mut io, handle) = pair();
        handle.use_tx_chunks();
        let mut first = vec![0x7b; 68];
        let mut second = vec![0x7c; 68];
        handle.add_tx_chunk(10, first.as_mut_ptr() as usize + 64, 4);
        handle.add_tx_chunk(11, second.as_mut_ptr() as usize + 64, 4);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut io).poll_write(&mut cx, b"ab"),
            Poll::Ready(Ok(2))
        ));
        assert_eq!(handle.staged(), Some((10, 2)));
        // A pressured/retried frame is sealed. Later H2 writes use the next
        // chunk rather than changing the published length or its header bytes.
        assert!(matches!(
            Pin::new(&mut io).poll_write(&mut cx, b"cdefg"),
            Poll::Ready(Ok(4))
        ));
        assert_eq!(handle.staged(), Some((10, 2)));
        assert_eq!(&first[64..66], b"ab");
        assert!(first[..64].iter().all(|b| *b == 0x7b));
        assert_eq!(&second[64..], b"cdef");
        assert!(second[..64].iter().all(|b| *b == 0x7c));
        handle.advance_published(2);
        assert_eq!(handle.staged(), Some((11, 4)));
        handle.advance_published(4);
        handle.advance_completed(6).unwrap();
        // An ACK does not hand old chunk pointers back to the writer. Only a
        // new C arena lease (after NIC completion) can make memory writable.
        assert!(Pin::new(&mut io).poll_write(&mut cx, b"g").is_pending());
        assert!(handle.poll_driver_ready(&mut cx).is_ready());
        assert_eq!(&first[64..66], b"ab");
        assert_eq!(&second[64..], b"cdef");
        assert!(Pin::new(&mut io).poll_shutdown(&mut cx).is_ready());
        assert!(handle.take_fin());
        handle.detach();
    }

    #[test]
    fn peer_chunks_wait_for_lease_and_detach_fences_writes() {
        let (mut io, handle) = pair();
        handle.use_tx_chunks();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut io).poll_write(&mut cx, b"abc").is_pending());
        let mut data = vec![0u8; 8];
        handle.add_tx_chunk(1, data.as_mut_ptr() as usize, data.len());
        assert!(matches!(
            Pin::new(&mut io).poll_write(&mut cx, b"abc"),
            Poll::Ready(Ok(3))
        ));
        assert_eq!(handle.staged(), Some((1, 3)));
        handle.advance_published(3);
        assert!(Pin::new(&mut io).poll_shutdown(&mut cx).is_ready());
        assert!(!handle.take_fin());
        handle.advance_completed(3).unwrap();
        assert!(handle.take_fin());
        handle.detach();
        handle.add_tx_chunk(2, data.as_mut_ptr() as usize, data.len());
        assert_eq!(handle.staged(), None);
        assert!(matches!(
            Pin::new(&mut io).poll_write(&mut cx, b"x"),
            Poll::Ready(Err(_))
        ));
        assert_eq!(&data[..3], b"abc");
    }

    /// A fake tx staging region (stands in for the mapped DMA buffer).
    fn tx_staging(handle: &DmeshIoHandle, len: usize) -> &'static mut [u8] {
        let buf: &'static mut [u8] = Box::leak(vec![0u8; len].into_boxed_slice());
        handle.set_tx_staging(buf.as_ptr() as usize, len);
        buf
    }

    #[tokio::test]
    async fn read_waits_then_delivers() {
        let (mut io, handle) = pair();

        let reader = tokio::spawn(async move {
            let mut buf = [0u8; 16];
            let n = io.read(&mut buf).await.unwrap();
            buf[..n].to_vec()
        });

        tokio::task::yield_now().await;
        handle.push_bytes(b"hello dma");

        assert_eq!(reader.await.unwrap(), b"hello dma");
    }

    #[tokio::test]
    async fn eof_after_close() {
        let (mut io, handle) = pair();
        handle.push_bytes(b"tail");
        handle.close_rx();

        let mut out = Vec::new();
        io.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, b"tail");
    }

    #[tokio::test]
    async fn zero_copy_staging_read() {
        // Simulate a staging region: a leaked buffer the driver "DMA'd" into.
        let staging: &'static [u8] = Box::leak(
            b"....GET / HTTP/1.1\r\n\r\nXXXX"
                .to_vec()
                .into_boxed_slice(),
        );
        let (mut io, handle) = pair();
        handle.set_rx_staging(staging.as_ptr() as usize, staging.len());
        // Two segments referencing offsets within the staging region.
        handle.push_segment(4, 14); // "GET / HTTP/1.1"
        handle.push_segment(18, 4); // "\r\n\r\n"
        handle.close_rx();

        let mut out = Vec::new();
        io.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, b"GET / HTTP/1.1\r\n\r\n");
    }

    #[tokio::test]
    async fn consumed_rx_credit_wakes_idle_driver() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        use std::task::{Wake, Waker};
        struct Count(AtomicUsize);
        impl Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let staging = b"data";
        let (mut io, handle) = pair();
        handle.set_rx_staging(staging.as_ptr() as usize, staging.len());
        handle.push_segment(0, 4);
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(handle.poll_driver_ready(&mut cx).is_pending());
        let mut buf = [0; 2];
        io.read_exact(&mut buf).await.unwrap();
        assert_eq!(count.0.load(Ordering::Relaxed), 0);
        io.read_exact(&mut buf).await.unwrap();
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        // A consumed segment remains ready even if it preceded registration.
        assert!(handle.poll_driver_ready(&mut cx).is_ready());
        assert_eq!(handle.take_rx_consumed(), Some(4));
        assert!(handle.poll_driver_ready(&mut cx).is_pending());
    }

    #[tokio::test]
    async fn peer_addr_reports_flow_src() {
        let (io, _h) = pair();
        assert_eq!(io.peer_addr().unwrap(), "127.0.0.1:40000".parse().unwrap());
    }

    #[tokio::test]
    async fn write_pending_until_tx_staging_set() {
        let (mut io, handle) = pair();

        let mut w = tokio::spawn(async move {
            io.write_all(b"early").await.unwrap();
            io
        });
        tokio::task::yield_now().await;
        assert!(!w.is_finished(), "write must wait for tx staging");

        let buf = tx_staging(&handle, 64);
        let _io = (&mut w).await.unwrap();
        let (pos, len) = handle.staged().unwrap();
        assert_eq!((pos, len), (0, 5));
        assert_eq!(&buf[..5], b"early");
    }

    #[tokio::test]
    async fn staged_write_take_advance() {
        let (mut io, handle) = pair();
        let buf = tx_staging(&handle, 64);

        io.write_all(b"ping").await.unwrap();
        poll_fn(|cx| handle.poll_driver_ready(cx)).await;

        let (pos, len) = handle.staged().unwrap();
        assert_eq!((pos, len), (0, 4));
        assert_eq!(&buf[..4], b"ping");
        handle.advance_published(4);
        assert!(handle.staged().is_none());

        // Small writes coalesce into one contiguous run.
        io.write_all(b"ab").await.unwrap();
        io.write_all(b"cd").await.unwrap();
        let (pos, len) = handle.staged().unwrap();
        assert_eq!((pos, len), (4, 4));
        assert_eq!(&buf[4..8], b"abcd");
        handle.advance_published(4);
    }

    #[tokio::test]
    async fn wrap_splits_published_runs() {
        let (mut io, handle) = pair();
        let buf = tx_staging(&handle, 8);

        io.write_all(b"abcdef").await.unwrap(); // [0..6)
        let (pos, len) = handle.staged().unwrap();
        assert_eq!((pos, len), (0, 6));
        handle.advance_published(6);
        handle.advance_completed(6).unwrap();

        // 6 more bytes: 2 fit before the end, 4 wrap to the front.
        io.write_all(b"ghijkl").await.unwrap();
        assert_eq!(&buf[6..8], b"gh");
        assert_eq!(&buf[..4], b"ijkl");

        let (pos, len) = handle.staged().unwrap();
        assert_eq!((pos, len), (6, 2)); // run stops at the wrap
        handle.advance_published(2);
        let (pos, len) = handle.staged().unwrap();
        assert_eq!((pos, len), (0, 4)); // wrapped remainder
        handle.advance_published(4);
        assert!(handle.staged().is_none());
    }

    #[tokio::test]
    async fn backpressure_until_completion_frees_room() {
        let (mut io, handle) = pair();
        let _buf = tx_staging(&handle, 8);

        io.write_all(b"12345678").await.unwrap(); // fills the region

        let mut blocked = tokio::spawn(async move {
            io.write_all(b"x").await.unwrap();
            io
        });
        tokio::task::yield_now().await;
        assert!(!blocked.is_finished(), "full staging must backpressure");

        let (_, len) = handle.staged().unwrap();
        handle.advance_published(len);
        tokio::task::yield_now().await;
        assert!(
            !blocked.is_finished(),
            "submission cannot release DMA source"
        );
        handle.advance_completed(len as u64).unwrap();

        let mut io = (&mut blocked).await.unwrap();
        let (pos, len) = handle.staged().unwrap();
        assert_eq!((pos, len), (0, 1)); // wrapped to the front

        handle.advance_published(1);
        handle.advance_completed(9).unwrap();
        io.shutdown().await.unwrap();
        assert!(handle.take_fin());
    }

    #[tokio::test]
    async fn fin_follows_the_last_completed_byte_once() {
        let (mut io, handle) = pair();
        let _buf = tx_staging(&handle, 16);
        io.write_all(b"tail").await.unwrap();
        io.shutdown().await.unwrap();
        assert!(!handle.take_fin(), "staged bytes precede the end of stream");

        let (_, len) = handle.staged().unwrap();
        handle.advance_published(len);
        assert!(!handle.take_fin());
        handle.advance_completed(len as u64).unwrap();
        assert!(handle.take_fin());
        assert!(!handle.take_fin());

        // A taken end of stream no longer wakes the driver.
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(handle.poll_driver_ready(&mut cx).is_pending());
    }

    #[tokio::test]
    async fn partial_completion_preserves_inflight_bytes_across_wrap() {
        let (mut io, handle) = pair();
        let buf = tx_staging(&handle, 8);
        io.write_all(b"abcdefgh").await.unwrap();
        handle.advance_published(8);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(Pin::new(&mut io).poll_write(&mut cx, b"BAD").is_pending());
        assert_eq!(buf, b"abcdefgh");
        handle.advance_completed(3).unwrap();
        assert!(matches!(
            Pin::new(&mut io).poll_write(&mut cx, b"12345"),
            Poll::Ready(Ok(3))
        ));
        assert_eq!(buf, b"123defgh");
        assert!(Pin::new(&mut io).poll_write(&mut cx, b"x").is_pending());
        assert!(handle.advance_completed(2).is_err());
        assert!(handle.advance_completed(9).is_err());
        handle.advance_completed(3).unwrap(); // duplicate does not release twice
        assert!(Pin::new(&mut io).poll_write(&mut cx, b"x").is_pending());
        handle.advance_completed(8).unwrap();
        assert!(matches!(
            Pin::new(&mut io).poll_write(&mut cx, b"45678"),
            Poll::Ready(Ok(5))
        ));
        assert_eq!(buf, b"12345678");
    }

    #[tokio::test]
    async fn stale_completion_after_detach_cannot_touch_replacement() {
        let (mut old, old_handle) = pair();
        let buf = tx_staging(&old_handle, 8);
        old.write_all(b"old-data").await.unwrap();
        old_handle.advance_published(8);
        old_handle.detach();
        let (mut new, new_handle) = pair();
        new_handle.set_tx_staging(buf.as_ptr() as usize, 8);
        new.write_all(b"new-data").await.unwrap();
        new_handle.advance_published(8);
        old_handle.advance_completed(8).unwrap();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(Pin::new(&mut new).poll_write(&mut cx, b"x").is_pending());
        assert_eq!(buf, b"new-data");
        assert!(old.write_all(b"x").await.is_err());
    }

    #[tokio::test]
    async fn detach_ends_reads_and_writes() {
        let (mut io, handle) = pair();
        let buf = tx_staging(&handle, 16);
        handle.push_bytes(b"unread");
        io.write_all(b"ok").await.unwrap();
        handle.detach();

        let mut read = Vec::new();
        io.read_to_end(&mut read).await.unwrap();
        assert!(read.is_empty());
        assert!(io.write_all(b"nope").await.is_err());
        assert!(handle.staged().is_none());
        assert_eq!(&buf[..4], b"ok\0\0");
    }
}
