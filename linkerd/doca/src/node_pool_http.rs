//! Request adapter for the prewarmed node H2. It never dials a peer or selects
//! a replica. Linkerd supplies the selected endpoint and enforces request policy.
use crate::{
    node_backend,
    node_pool::{self, Incoming, NativeRef},
    origin::WireOrigin,
    PeerOrigin,
};
use bytes::{Buf, Bytes};
use dmesh_node_pool::{
    wire::{self, Metadata},
    Binding, LocalRegistration, RegistrationId, Workload,
};
use http_body::{Body, Frame};
use linkerd_http_box::BoxBody;
use std::{
    collections::HashMap,
    ffi::{CStr, CString},
    io,
    net::{Ipv4Addr, SocketAddr},
    os::raw::{c_char, c_void},
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{Mutex as AsyncMutex, OwnedSemaphorePermit},
    task::AbortHandle,
    time::{Instant, Sleep},
};
pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub const RPC_TIMEOUT: Duration = Duration::from_secs(30);
pub fn refused() -> h2::Reason {
    h2::Reason::REFUSED_STREAM
}
const BODY_LIMIT: usize = 2 * 1024 * 1024;
#[repr(C)]
struct RawWorkload {
    ip: u32,
    uid: [c_char; 64],
    node: [c_char; 254],
    namespace: [c_char; 64],
    service_account: [c_char; 254],
    name: [c_char; 254],
}
#[repr(C)]
struct RawRpc {
    session: u64,
    epoch: u64,
    generation: u64,
    vip: u32,
    port: u16,
    vip_port: u16,
    worker: u16,
    outgoing: u8,
    active: usize,
    authority: usize,
    source_active: usize,
    source_session: u64,
    source_epoch: u64,
    source: RawWorkload,
    destination: RawWorkload,
    service_key: [c_char; 128],
    service_uid: [c_char; 64],
}
extern "C" {
    fn peer_node_managed(ip: u32) -> i32;
    fn peer_node_rpc_local(
        worker: u32,
        origin: *const WireOrigin,
        original_ip: u32,
        original_port: u16,
        endpoint_ip: u32,
        endpoint_port: u16,
        out: *mut RawRpc,
    ) -> i32;
    fn peer_node_pool_lane_valid(w: *mut c_void, slot: u32, instance: u64) -> i32;
    fn peer_node_pool_rpc_source(
        w: *mut c_void,
        slot: u32,
        instance: u64,
        origin: *const WireOrigin,
        original_ip: u32,
        original_port: u16,
        endpoint_ip: u32,
        endpoint_port: u16,
        out: *mut RawRpc,
    ) -> i32;
    fn peer_node_pool_rpc_destination(
        w: *mut c_void,
        slot: u32,
        instance: u64,
        src: *const c_char,
        dst: *const c_char,
        port: u16,
        service_uid: *const c_char,
        vip: u32,
        vip_port: u16,
        out: *mut RawRpc,
    ) -> i32;
    fn peer_node_pool_rpc_authority_generation(r: *const RawRpc) -> u64;
    fn peer_node_pool_rpc_validate(r: *const RawRpc) -> u64;
    fn peer_node_pool_rpc_backend(r: *const RawRpc, out: *mut RawRpc) -> i32;
    fn peer_node_pool_rpc_release(r: *mut RawRpc);
}
fn unavailable() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "node-H2 request authority/lane unavailable",
    )
}
pub fn enabled() -> bool {
    std::env::var("DPUMESH_PEER_POOL").as_deref() == Ok("node-h2")
}
/// Current signed membership. Live routing/source contexts latch this result.
pub fn managed(address: SocketAddr) -> bool {
    let SocketAddr::V4(a) = address else {
        return false;
    };
    unsafe { peer_node_managed(u32::from_ne_bytes(a.ip().octets())) != 0 }
}
fn native_active(n: &NativeRef) -> bool {
    n.thread == std::thread::current().id()
        && n.alive.load(std::sync::atomic::Ordering::Acquire)
        && unsafe { peer_node_pool_lane_valid(n.worker as *mut _, n.slot, n.instance) } != 0
}
/// Cache a successful validation only for the immutable snapshot it checked.
/// The caller still checks registration revocation and native ownership on
/// every poll. No snapshot or worker pointer escapes its existing lifetime.
#[derive(Default)]
struct AuthorityCache(AtomicU64);
impl AuthorityCache {
    fn active(&self, generation: u64, validate: impl FnOnce() -> u64) -> bool {
        if generation == 0 {
            return false;
        }
        if self.0.load(Ordering::Relaxed) == generation {
            return true;
        }
        let validated = validate();
        if validated == 0 {
            return false;
        }
        self.0.store(validated, Ordering::Relaxed);
        true
    }
}
struct Guard {
    raw: RawRpc,
    native: Option<NativeRef>,
    thread: std::thread::ThreadId,
    _permit: Option<OwnedSemaphorePermit>,
    _budget: Option<crate::node_budget::Permit>,
    revoked: std::sync::atomic::AtomicBool,
    authority_cache: AuthorityCache,
}
impl Guard {
    fn admit(mut self) -> Result<Self, Error> {
        let peer = if self.raw.outgoing == 1 {
            &self.raw.destination.node
        } else {
            &self.raw.source.node
        };
        self._budget = Some(
            crate::node_budget::acquire(
                &text(peer),
                text(&self.raw.source.uid).parse()?,
                text(&self.raw.destination.uid).parse()?,
            )
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::WouldBlock, "node RPC worker/peer/Pod cap")
            })?,
        );
        Ok(self)
    }
    fn active(&self) -> bool {
        use std::sync::atomic::Ordering;
        if self.revoked.load(Ordering::Acquire) {
            return false;
        }
        let active = self.thread == std::thread::current().id()
            && self.native.as_ref().is_none_or(native_active)
            && self.authority_cache.active(
                unsafe { peer_node_pool_rpc_authority_generation(&self.raw) },
                || unsafe { peer_node_pool_rpc_validate(&self.raw) },
            );
        if !active {
            self.revoked.store(true, Ordering::Release);
        }
        active
    }
    fn check(&self) -> io::Result<()> {
        if self.active() {
            Ok(())
        } else {
            Err(unavailable())
        }
    }
}
impl Drop for Guard {
    fn drop(&mut self) {
        // Foreign-thread drops retain the C registration pin; they never touch
        // a retired native owner. Normal shard cancellation drops on its owner.
        if self.thread == std::thread::current().id() {
            unsafe { peer_node_pool_rpc_release(&mut self.raw) };
        }
    }
}
fn text(s: &[c_char]) -> String {
    unsafe { CStr::from_ptr(s.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}
fn workload(w: &RawWorkload) -> Result<Workload, Error> {
    Ok(Workload {
        uid: text(&w.uid).parse()?,
        node: text(&w.node).into(),
        namespace: text(&w.namespace).into(),
        service_account: text(&w.service_account).into(),
        ip: Ipv4Addr::from(w.ip.to_ne_bytes()).into(),
    })
}
#[derive(Clone)]
pub struct Verified {
    pub source: Workload,
    pub destination: Workload,
    pub destination_name: String,
    pub service_uid: String,
    pub service_addr: SocketAddr,
    pub binding: Binding,
    guard: Arc<Guard>,
}
impl Verified {
    pub fn check(&self) -> io::Result<()> {
        self.guard.check()
    }
    pub fn request_body(&self, body: h2::RecvStream) -> BoxBody {
        BoxBody::new(RecvBody::new(body, self.guard.clone(), None))
    }
}
fn verified(guard: Arc<Guard>) -> Result<Verified, Error> {
    let source = workload(&guard.raw.source)?;
    let destination = workload(&guard.raw.destination)?;
    let address = SocketAddr::new(destination.ip, guard.raw.port);
    let service_uid = text(&guard.raw.service_uid);
    let _: wire::PodUid = service_uid.parse()?;
    let service_ip = Ipv4Addr::from(guard.raw.vip.to_ne_bytes());
    if service_ip.is_unspecified() || guard.raw.vip_port == 0 {
        return Err(unavailable().into());
    }
    let registration = Arc::new(LocalRegistration::new(
        destination.uid,
        address,
        guard.raw.worker,
        RegistrationId {
            session: guard.raw.session.try_into()?,
            epoch: guard.raw.epoch.try_into()?,
            generation: guard.raw.generation.try_into()?,
        },
    ));
    Ok(Verified {
        source: source.clone(),
        destination: destination.clone(),
        destination_name: text(&guard.raw.destination.name),
        service_uid,
        service_addr: SocketAddr::new(service_ip.into(), guard.raw.vip_port),
        binding: Binding {
            source,
            destination,
            registration,
        },
        guard,
    })
}
pub type Handler = Arc<
    dyn Fn(
            Verified,
            http::Request<BoxBody>,
        ) -> Pin<
            Box<dyn std::future::Future<Output = Result<http::Response<BoxBody>, Error>> + Send>,
        > + Send
        + Sync,
>;
fn handlers() -> &'static Mutex<HashMap<usize, Handler>> {
    static H: OnceLock<Mutex<HashMap<usize, Handler>>> = OnceLock::new();
    H.get_or_init(Default::default)
}
pub fn install(worker: usize, handler: Handler) {
    handlers().lock().unwrap().insert(worker, handler);
}
pub struct Installed(pub usize);
impl Drop for Installed {
    fn drop(&mut self) {
        handlers().lock().unwrap().remove(&self.0);
    }
}
pub async fn deliver(
    worker: usize,
    v: Verified,
    request: http::Request<BoxBody>,
) -> Result<http::Response<BoxBody>, Error> {
    if crate::backend::current_worker() != worker {
        return Err(unavailable().into());
    }
    let handler = handlers()
        .lock()
        .unwrap()
        .get(&worker)
        .cloned()
        .ok_or_else(unavailable)?;
    handler(v, request).await
}
impl Incoming {
    /// Decode and remove UID headers, then pin the exact current local
    /// registration. This grants no L7 permission: the caller must run policy.
    pub fn verify(&mut self) -> Result<Verified, Error> {
        let m = Metadata::take(self.request.headers_mut())?;
        if !native_active(&self.native) {
            return Err(unavailable().into());
        }
        let src = CString::new(m.source.to_string())?;
        let dst = CString::new(m.destination.to_string())?;
        let service = CString::new(m.service.to_string())?;
        let mut raw: RawRpc = unsafe { std::mem::zeroed() };
        if unsafe {
            peer_node_pool_rpc_destination(
                self.native.worker as *mut _,
                self.native.slot,
                self.native.instance,
                src.as_ptr(),
                dst.as_ptr(),
                m.port.get(),
                service.as_ptr(),
                u32::from_ne_bytes(m.service_ip.octets()),
                m.service_port.get(),
                &mut raw,
            )
        } != 0
        {
            return Err(unavailable().into());
        }
        let guard = Guard {
            raw,
            native: Some(self.native.clone()),
            thread: std::thread::current().id(),
            _permit: None,
            _budget: None,
            revoked: false.into(),
            authority_cache: AuthorityCache::default(),
        };
        verified(Arc::new(guard.admit()?))
    }
}
struct Upload(AbortHandle);
impl Drop for Upload {
    fn drop(&mut self) {
        self.0.abort();
    }
}
struct RecvBody {
    stream: h2::RecvStream,
    guard: Arc<Guard>,
    data_done: bool,
    done: bool,
    bytes: usize,
    deadline: Pin<Box<Sleep>>,
    _upload: Option<Upload>,
}
impl RecvBody {
    fn new(stream: h2::RecvStream, guard: Arc<Guard>, upload: Option<Upload>) -> Self {
        Self {
            stream,
            guard,
            data_done: false,
            done: false,
            bytes: 0,
            deadline: Box::pin(tokio::time::sleep(RPC_TIMEOUT)),
            _upload: upload,
        }
    }
}
impl Body for RecvBody {
    type Data = Bytes;
    type Error = Error;
    fn is_end_stream(&self) -> bool {
        self.done || self.stream.is_end_stream()
    }
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        use std::future::Future;
        if self.done {
            return Poll::Ready(None);
        }
        if self.guard.check().is_err() || self.deadline.as_mut().poll(cx).is_ready() {
            self.done = true;
            return Poll::Ready(Some(Err(unavailable().into())));
        }
        if !self.data_done {
            match self.stream.poll_data(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Err(e))) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(e.into())));
                }
                Poll::Ready(Some(Ok(data))) => {
                    self.bytes += data.len();
                    if self.bytes > BODY_LIMIT {
                        self.done = true;
                        return Poll::Ready(Some(Err(unavailable().into())));
                    }
                    self.stream.flow_control().release_capacity(data.len())?;
                    return Poll::Ready(Some(Ok(Frame::data(data))));
                }
                Poll::Ready(None) => self.data_done = true,
            }
        }
        let trailers = match self.stream.poll_trailers(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(t) => t,
        };
        self.done = true;
        Poll::Ready(match trailers {
            Err(e) => Some(Err(e.into())),
            Ok(None) => None,
            Ok(Some(t)) => Some(
                wire::check_no_metadata(&t)
                    .map(|_| Frame::trailers(t))
                    .map_err(Into::into),
            ),
        })
    }
}
async fn send_bytes(
    output: &mut h2::SendStream<Bytes>,
    mut bytes: Bytes,
    guard: &Guard,
) -> Result<(), Error> {
    while !bytes.is_empty() {
        output.reserve_capacity(bytes.len());
        let cap = std::future::poll_fn(|cx| output.poll_capacity(cx))
            .await
            .ok_or_else(unavailable)??;
        guard.check()?;
        if cap != 0 {
            let count = cap.min(bytes.len());
            output.send_data(bytes.split_to(count), false)?;
        }
    }
    Ok(())
}
async fn send_body(
    mut body: BoxBody,
    mut output: h2::SendStream<Bytes>,
    guard: Arc<Guard>,
) -> Result<(), Error> {
    let result = tokio::time::timeout(RPC_TIMEOUT, async {
        let mut total = 0;
        while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
        {
            guard.check()?;
            let frame = frame?;
            match frame.into_data() {
                Ok(mut data) => {
                    total += data.remaining();
                    if total > BODY_LIMIT {
                        return Err(unavailable().into());
                    }
                    let n = data.remaining();
                    send_bytes(&mut output, data.copy_to_bytes(n), &guard).await?;
                }
                Err(frame) => {
                    if let Ok(t) = frame.into_trailers() {
                        wire::check_no_metadata(&t)?;
                        output.send_trailers(t)?;
                        return Ok(());
                    }
                }
            }
        }
        guard.check()?;
        output.send_data(Bytes::new(), true)?;
        Ok::<_, Error>(())
    })
    .await;
    match result {
        Ok(Ok(())) => Ok(()),
        other => {
            output.send_reset(h2::Reason::CANCEL);
            match other {
                Ok(Err(e)) => Err(e),
                Err(e) => Err(e.into()),
                _ => unreachable!(),
            }
        }
    }
}
async fn exchange(
    sender: h2::client::SendRequest<Bytes>,
    request: http::Request<BoxBody>,
    guard: Arc<Guard>,
) -> Result<http::Response<BoxBody>, Error> {
    let deadline = Instant::now() + RPC_TIMEOUT;
    let mut sender = tokio::time::timeout_at(deadline, sender.ready()).await??;
    guard.check()?;
    let (parts, body) = request.into_parts();
    let end = body.is_end_stream();
    let (response, tx) = sender.send_request(http::Request::from_parts(parts, ()), end)?;
    let stream = tx.stream_id().as_u32();
    if let Some(native) = &guard.native {
        tracing::debug!(worker=guard.raw.worker,lane_slot=native.slot,lane_instance=native.instance,stream,
            source_uid=%text(&guard.raw.source.uid),destination_uid=%text(&guard.raw.destination.uid),
            "node RPC stream opened");
    }
    let upload = if end {
        None
    } else {
        Some(Upload(
            tokio::spawn(send_body(body, tx, guard.clone())).abort_handle(),
        ))
    };
    let response = tokio::time::timeout_at(deadline, response).await??;
    guard.check()?;
    if let Some(native) = &guard.native {
        tracing::debug!(worker=guard.raw.worker,lane_slot=native.slot,lane_instance=native.instance,stream,
            "node RPC response headers");
    }
    wire::check_no_metadata(response.headers())?;
    Ok(response.map(|body| BoxBody::new(RecvBody::new(body, guard, upload))))
}
/// Selected Pod endpoint only; no endpoint selection, lazy handshake, TCP
/// fallback or worker handoff occurs here.
pub async fn request(
    worker: usize,
    original: SocketAddr,
    endpoint: SocketAddr,
    origin: &PeerOrigin,
    mut request: http::Request<BoxBody>,
) -> Result<http::Response<BoxBody>, Error> {
    if crate::backend::current_worker() != worker {
        return Err(unavailable().into());
    }
    let (SocketAddr::V4(original), SocketAddr::V4(endpoint)) = (original, endpoint) else {
        return Err(unavailable().into());
    };
    let wire_origin = WireOrigin::encode(origin).map_err(|_| unavailable())?;
    let mut raw = unsafe { std::mem::zeroed() };
    if unsafe {
        peer_node_rpc_local(
            worker.try_into()?,
            &wire_origin,
            u32::from_ne_bytes(original.ip().octets()),
            original.port(),
            u32::from_ne_bytes(endpoint.ip().octets()),
            endpoint.port(),
            &mut raw,
        )
    } == 0
    {
        let v = verified(Arc::new(
            Guard {
                raw,
                native: None,
                thread: std::thread::current().id(),
                _permit: None,
                _budget: None,
                revoked: false.into(),
                authority_cache: AuthorityCache::default(),
            }
            .admit()?,
        ))?;
        // Local delivery also strips application-supplied internal fields.
        request.headers_mut().remove(wire::SOURCE);
        request.headers_mut().remove(wire::DESTINATION);
        return deliver(worker, v, request).await;
    }
    for client in node_pool::worker_clients(worker) {
        if !native_active(&client.native) {
            continue;
        }
        let mut raw = unsafe { std::mem::zeroed() };
        if unsafe {
            peer_node_pool_rpc_source(
                client.native.worker as *mut _,
                client.native.slot,
                client.native.instance,
                &wire_origin,
                u32::from_ne_bytes(original.ip().octets()),
                original.port(),
                u32::from_ne_bytes(endpoint.ip().octets()),
                endpoint.port(),
                &mut raw,
            )
        } != 0
        {
            continue;
        }
        let mut guard = Guard {
            raw,
            native: Some(client.native),
            thread: std::thread::current().id(),
            _permit: None,
            _budget: None,
            revoked: false.into(),
            authority_cache: AuthorityCache::default(),
        };
        guard._permit = Some(
            client
                .admission
                .try_acquire_owned()
                .map_err(|_| unavailable())?,
        );
        let guard = Arc::new(guard.admit()?);
        tracing::debug!(worker,peer=%client.contract.peer_node,instance=client.instance,%original,%endpoint,source_uid=%origin.pod_uid,"node RPC fixed lane");
        Metadata {
            source: workload(&guard.raw.source)?.uid,
            destination: workload(&guard.raw.destination)?.uid,
            port: guard.raw.port.try_into()?,
            service: text(&guard.raw.service_uid).parse()?,
            service_ip: Ipv4Addr::from(guard.raw.vip.to_ne_bytes()),
            service_port: guard.raw.vip_port.try_into()?,
        }
        .insert(request.headers_mut());
        return exchange(client.sender, request, guard).await;
    }
    Err(unavailable().into())
}
#[derive(Clone, Default)]
pub struct HostBackends(Arc<AsyncMutex<HashMap<String, HostEntry>>>);
struct HostEntry {
    sender: h2::client::SendRequest<Bytes>,
    guard: Arc<Guard>,
}
struct HostIo {
    io: node_backend::BackendIo,
    guard: Arc<Guard>,
}
impl AsyncRead for HostIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.guard.check()?;
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}
impl AsyncWrite for HostIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.guard.check()?;
        Pin::new(&mut self.io).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.guard.check()?;
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
impl HostBackends {
    async fn sender(&self, v: &Verified) -> Result<h2::client::SendRequest<Bytes>, Error> {
        v.check()?;
        let r = &v.binding.registration;
        let key = format!(
            "{}:{}:{}:{}:{}",
            r.uid, r.id.session, r.id.epoch, r.id.generation, r.address
        );
        let mut cache = self.0.lock().await;
        cache.retain(|_, e| e.guard.active());
        if let Some(entry) = cache.get(&key) {
            return Ok(entry.sender.clone());
        }
        if cache.len() >= 32 {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, "node Host backend cap").into());
        }
        let mut raw = unsafe { std::mem::zeroed() };
        if unsafe { peer_node_pool_rpc_backend(&v.guard.raw, &mut raw) } != 0 {
            return Err(unavailable().into());
        }
        let guard = Arc::new(Guard {
            raw,
            native: None,
            thread: std::thread::current().id(),
            _permit: None,
            _budget: None,
            revoked: false.into(),
            authority_cache: AuthorityCache::default(),
        });
        let io = node_backend::connect(&v.binding, Duration::from_secs(5)).await?;
        v.check()?;
        let (sender, connection) = h2::client::handshake(HostIo {
            io,
            guard: guard.clone(),
        })
        .await?;
        cache.insert(
            key.clone(),
            HostEntry {
                sender: sender.clone(),
                guard: guard.clone(),
            },
        );
        tracing::info!(worker=r.owner,address=%r.address,uid=%r.uid,generation=%r.id.generation,"node Host H2 backend ready");
        let cache = self.0.clone();
        tokio::spawn(async move {
            let _ = connection.await;
            let mut cache = cache.lock().await;
            if cache
                .get(&key)
                .is_some_and(|e| Arc::ptr_eq(&e.guard, &guard))
            {
                cache.remove(&key);
            }
        });
        Ok(sender)
    }
    /// Call only after per-request Linkerd authorization. The Host H2 is keyed
    /// by destination registration, and carries no first-caller policy state.
    pub async fn call(
        &self,
        v: Verified,
        request: http::Request<BoxBody>,
    ) -> Result<http::Response<BoxBody>, Error> {
        let sender = self.sender(&v).await?;
        v.check()?;
        exchange(sender, request, v.guard).await
    }
}
pub async fn respond(
    mut respond: h2::server::SendResponse<Bytes>,
    response: http::Response<BoxBody>,
    v: Verified,
) -> Result<(), Error> {
    v.check()?;
    wire::check_no_metadata(response.headers())?;
    let (parts, body) = response.into_parts();
    let end = body.is_end_stream();
    let tx = respond.send_response(http::Response::from_parts(parts, ()), end)?;
    if !end {
        send_body(body, tx, v.guard).await?;
    }
    Ok(())
}
struct HoldBody {
    body: BoxBody,
    _permit: OwnedSemaphorePermit,
    invalidated: Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
    done: bool,
}
impl Body for HoldBody {
    type Data = linkerd_http_box::Data;
    type Error = Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Error>>> {
        if self.done {
            return Poll::Ready(None);
        }
        if self.invalidated.as_mut().poll(cx).is_ready() {
            self.done = true;
            return Poll::Ready(Some(Err(unavailable().into())));
        }
        Pin::new(&mut self.body).poll_frame(cx)
    }
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
}
pub fn hold_response(
    response: http::Response<BoxBody>,
    permit: OwnedSemaphorePermit,
    invalidated: impl std::future::Future<Output = ()> + Send + 'static,
) -> http::Response<BoxBody> {
    response.map(|body| {
        BoxBody::new(HoldBody {
            body,
            _permit: permit,
            invalidated: Box::pin(invalidated),
            done: false,
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::{oneshot, Semaphore};
    #[test]
    fn verified_policy_address_is_service_ip_while_backend_keeps_pod_ip() {
        let mut raw: RawRpc = unsafe { std::mem::zeroed() };
        fn set(dst: &mut [c_char], value: &str) {
            for (dst, src) in dst.iter_mut().zip(value.bytes()) {
                *dst = src as c_char;
            }
        }
        set(&mut raw.source.uid, "11111111-1111-1111-1111-111111111111");
        set(
            &mut raw.destination.uid,
            "22222222-2222-2222-2222-222222222222",
        );
        set(&mut raw.service_uid, "55555555-5555-5555-5555-555555555555");
        raw.destination.ip = u32::from_ne_bytes([10, 1, 0, 1]);
        raw.vip = u32::from_ne_bytes([10, 96, 0, 1]);
        raw.port = 8080;
        raw.vip_port = 8080;
        raw.session = 1;
        raw.epoch = 1;
        raw.generation = 1;
        let v = verified(Arc::new(Guard {
            raw,
            native: None,
            thread: std::thread::current().id(),
            _permit: None,
            _budget: None,
            revoked: false.into(),
            authority_cache: AuthorityCache::default(),
        }))
        .unwrap();
        assert_eq!(v.service_addr, "10.96.0.1:8080".parse().unwrap());
        assert_eq!(
            v.binding.registration.address,
            "10.1.0.1:8080".parse().unwrap()
        );
        assert_eq!(v.service_uid, "55555555-5555-5555-5555-555555555555");
    }
    #[test]
    fn cached_authority_still_observes_revocation_and_membership_changes() {
        let cache = AuthorityCache::default();
        assert!(cache.active(2, || 2));
        assert!(cache.active(2, || panic!("unchanged authority must not lock")));
        assert!(!cache.active(0, || panic!("revoked registration must not validate")));
        assert!(!cache.active(3, || 0)); // endpoint removed, registration still live
    }

    #[test]
    fn authority_cache_records_the_validated_snapshot_not_a_newer_generation() {
        let cache = AuthorityCache::default();
        // A publication races full validation. Only snapshot 2 was checked;
        // caching the observed generation 3 here would bypass its revocation.
        assert!(cache.active(3, || 2));
        assert!(!cache.active(3, || 0));
        assert!(cache.active(4, || 4)); // unrelated update can validate successfully
        assert!(cache.active(4, || panic!("snapshot already checked")));
    }
    struct PendingBody;
    impl Body for PendingBody {
        type Data = Bytes;
        type Error = io::Error;
        fn poll_frame(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
            Poll::Pending
        }
    }
    #[tokio::test]
    async fn policy_retirement_wakes_a_body_and_holds_admission_until_drop() {
        let budget = Arc::new(Semaphore::new(1));
        let permit = budget.clone().try_acquire_owned().unwrap();
        let (close, closed) = oneshot::channel();
        let mut body = hold_response(
            http::Response::new(BoxBody::new(PendingBody)),
            permit,
            async {
                let _ = closed.await;
            },
        )
        .into_body();
        assert_eq!(budget.available_permits(), 0);
        close.send(()).unwrap();
        let frame = tokio::time::timeout(
            Duration::from_millis(100),
            std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)),
        )
        .await
        .unwrap();
        assert!(frame.unwrap().is_err());
        assert!(
            std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .is_none()
        );
        assert_eq!(budget.available_permits(), 0);
        drop(body);
        assert_eq!(budget.available_permits(), 1);
    }
    #[test]
    fn late_rpc_guard_never_reads_retired_native_or_authority_pointers() {
        let mut raw: RawRpc = unsafe { std::mem::zeroed() };
        raw.active = 1;
        raw.authority = usize::MAX;
        let native = NativeRef {
            worker: usize::MAX,
            slot: 0,
            instance: 1,
            thread: std::thread::current().id(),
            alive: Arc::new(false.into()),
        };
        let mut guard = Guard {
            raw,
            native: Some(native),
            thread: std::thread::current().id(),
            _permit: None,
            _budget: None,
            revoked: false.into(),
            authority_cache: AuthorityCache::default(),
        };
        assert!(guard.check().is_err());
        assert!(guard.revoked.load(std::sync::atomic::Ordering::Acquire));
        guard.raw.active = 0; // the deliberately invalid fixture owns no C pin
        assert_eq!(std::mem::size_of::<RawRpc>(), 2064);
    }
    #[test]
    fn withdrawn_managed_context_stays_closed_without_classifying_external_tcp() {
        let source = crate::origin::OriginalDestination::new("10.96.0.1:8080".parse().unwrap());
        let routed = source.clone();
        source.mark_managed();
        assert!(routed.managed());
        let external = crate::origin::OriginalDestination::new("192.0.2.1:80".parse().unwrap());
        assert!(!external.managed());
    }
}
