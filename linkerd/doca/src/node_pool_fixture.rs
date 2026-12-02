//! Explicit Stage-B development fixture, disabled unless requested by env.
//! It verifies native transport and Host Accept/Read; it is not Linkerd policy.
use crate::{
    node_backend,
    node_pool::{self, Incoming},
};
use bytes::Bytes;
use dmesh_node_pool::{
    wire::{self, Metadata},
    Binding, LocalRegistration, RegistrationId, Workload,
};
use std::{
    collections::HashMap,
    ffi::{CStr, CString},
    io,
    net::{Ipv4Addr, SocketAddr},
    os::raw::{c_char, c_void},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    sync::{Mutex, Semaphore},
};
type Error = Box<dyn std::error::Error + Send + Sync>;
type Backends = Arc<Mutex<HashMap<String, h2::client::SendRequest<Bytes>>>>;
const TIMEOUT: Duration = Duration::from_secs(10);
const BODY_LIMIT: usize = 2 * 1024 * 1024;
#[repr(C)]
struct Destination {
    session: u64,
    epoch: u64,
    generation: u64,
    ip: u32,
    worker: u16,
    port: u16,
    active: usize,
    authority: usize,
    namespace: [c_char; 64],
    service_account: [c_char; 254],
}
extern "C" {
    fn peer_node_pool_fixture_destination(
        w: *mut c_void,
        slot: u32,
        instance: u64,
        source: *const c_char,
        destination: *const c_char,
        port: u16,
        out: *mut Destination,
    ) -> i32;
    fn peer_node_pool_fixture_active(d: *const Destination) -> i32;
    fn peer_node_pool_fixture_release(d: *mut Destination);
}
fn lost() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "fixture destination registration revoked/unavailable",
    )
}
struct Hold {
    thread: std::thread::ThreadId,
    destination: Destination,
}
impl Hold {
    fn active(&self) -> bool {
        self.thread == std::thread::current().id()
            && unsafe { peer_node_pool_fixture_active(&self.destination) } != 0
    }
}
impl Drop for Hold {
    fn drop(&mut self) {
        if self.thread == std::thread::current().id() {
            unsafe { peer_node_pool_fixture_release(&mut self.destination) };
        }
    }
}
struct HostIo {
    io: node_backend::BackendIo,
    hold: Hold,
    registration: Arc<LocalRegistration>,
}
impl HostIo {
    fn active(&self) -> io::Result<()> {
        if !self.hold.active() {
            self.registration.revoke();
            return Err(lost());
        }
        Ok(())
    }
}
impl AsyncRead for HostIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.active()?;
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}
impl AsyncWrite for HostIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.active()?;
        Pin::new(&mut self.io).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.active()?;
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
async fn backend(
    incoming: &Incoming,
    metadata: Metadata,
    cache: &Backends,
) -> Result<h2::client::SendRequest<Bytes>, Error> {
    if incoming.native.thread != std::thread::current().id()
        || !incoming
            .native
            .alive
            .load(std::sync::atomic::Ordering::Acquire)
    {
        return Err(lost().into());
    }
    let src = CString::new(metadata.source.to_string())?;
    let dst = CString::new(metadata.destination.to_string())?;
    let mut d: Destination = unsafe { std::mem::zeroed() };
    if unsafe {
        peer_node_pool_fixture_destination(
            incoming.native.worker as *mut _,
            incoming.native.slot,
            incoming.native.instance,
            src.as_ptr(),
            dst.as_ptr(),
            metadata.port.get(),
            &mut d,
        )
    } != 0
    {
        return Err(lost().into());
    }
    let hold = Hold {
        thread: incoming.native.thread,
        destination: d,
    };
    let d = &hold.destination;
    let key = format!(
        "{}:{}:{}:{}:{}",
        metadata.destination, d.session, d.epoch, d.generation, d.port
    );
    let mut entries = cache.lock().await;
    if let Some(sender) = entries.get(&key) {
        return Ok(sender.clone());
    }
    if entries.len() >= 32 {
        return Err(io::Error::new(io::ErrorKind::WouldBlock, "fixture backend cap").into());
    }
    let address = SocketAddr::new(Ipv4Addr::from(d.ip.to_ne_bytes()).into(), d.port);
    let registration = Arc::new(LocalRegistration::new(
        metadata.destination,
        address,
        d.worker,
        RegistrationId {
            session: d.session.try_into()?,
            epoch: d.epoch.try_into()?,
            generation: d.generation.try_into()?,
        },
    ));
    let text = |s: &[c_char]| {
        unsafe { CStr::from_ptr(s.as_ptr()) }
            .to_string_lossy()
            .into_owned()
    };
    let destination = Workload {
        uid: metadata.destination,
        node: incoming.contract.local_node.clone(),
        namespace: text(&d.namespace).into(),
        service_account: text(&d.service_account).into(),
        ip: address.ip(),
    };
    let binding = Binding {
        source: Workload {
            uid: metadata.source,
            node: incoming.contract.peer_node.clone(),
            namespace: "fixture".into(),
            service_account: "fixture".into(),
            ip: Ipv4Addr::UNSPECIFIED.into(),
        },
        destination,
        registration: registration.clone(),
    };
    let io = node_backend::connect(&binding, Duration::from_secs(5)).await?;
    if !hold.active() {
        registration.revoke();
        return Err(lost().into());
    }
    let io = HostIo {
        io,
        hold,
        registration,
    };
    let (sender, connection) = h2::client::handshake(io).await?;
    entries.insert(key.clone(), sender.clone());
    let cache = cache.clone();
    tokio::spawn(async move {
        let _ = connection.await;
        cache.lock().await.remove(&key);
    });
    Ok(sender)
}
async fn send(stream: &mut h2::SendStream<Bytes>, mut bytes: Bytes) -> Result<(), Error> {
    while !bytes.is_empty() {
        stream.reserve_capacity(bytes.len());
        let cap = std::future::poll_fn(|cx| stream.poll_capacity(cx))
            .await
            .ok_or_else(lost)??;
        if cap == 0 {
            continue;
        }
        let n = cap.min(bytes.len());
        stream.send_data(bytes.split_to(n), false)?;
    }
    Ok(())
}
async fn relay(mut input: h2::RecvStream, mut output: h2::SendStream<Bytes>) -> Result<(), Error> {
    let mut total = 0;
    while let Some(bytes) = input.data().await {
        let bytes = bytes?;
        total += bytes.len();
        if total > BODY_LIMIT {
            return Err(lost().into());
        }
        let n = bytes.len();
        send(&mut output, bytes).await?;
        input.flow_control().release_capacity(n)?;
    }
    if let Some(trailers) = input.trailers().await? {
        wire::check_no_metadata(&trailers)?;
        output.send_trailers(trailers)?;
    } else {
        output.send_data(Bytes::new(), true)?;
    }
    Ok(())
}
async fn forward(mut incoming: Incoming, cache: Backends) -> Result<(), Error> {
    let metadata = Metadata::take(incoming.request.headers_mut())?;
    let mut sender = backend(&incoming, metadata, &cache).await?.ready().await?;
    let (parts, body) = incoming.request.into_parts();
    let (response, tx) = sender.send_request(http::Request::from_parts(parts, ()), false)?;
    let mut respond = incoming.respond;
    tokio::try_join!(relay(body, tx), async move {
        let response = response.await?;
        wire::check_no_metadata(response.headers())?;
        let (parts, body) = response.into_parts();
        let tx = respond.send_response(http::Response::from_parts(parts, ()), false)?;
        relay(body, tx).await
    })?;
    Ok(())
}
async fn probe(worker: usize, mut socket: tokio::net::TcpStream) -> Result<(), Error> {
    let mut line = String::new();
    tokio::io::BufReader::new((&mut socket).take(1024))
        .read_line(&mut line)
        .await?;
    let fields: Vec<_> = line.split_whitespace().collect();
    if fields.len() != 4 {
        return Err(lost().into());
    }
    let metadata = Metadata {
        source: fields[1].parse()?,
        destination: fields[2].parse()?,
        port: fields[3].parse()?,
        service: "55555555-5555-5555-5555-555555555555".parse()?,
        service_ip: "10.96.0.1".parse()?,
        service_port: fields[3].parse()?,
    };
    let client = node_pool::client(worker, fields[0]).ok_or_else(lost)?;
    let mut sender = client.sender.ready().await?;
    let mut request = http::Request::builder()
        .method("POST")
        .uri("http://fixture/dmesh.ChannelBench/Echo")
        .header("content-type", "application/grpc+raw")
        .header("te", "trailers")
        .body(())?;
    metadata.insert(request.headers_mut());
    let (response, mut tx) = sender.send_request(request, false)?;
    let mut payload = vec![0, 0, 0, 0, 64];
    payload.extend((0..64).map(|i| i as u8));
    tx.send_data(Bytes::from(payload.clone()), true)?;
    let response = response.await?;
    if response.status() != http::StatusCode::OK {
        return Err(lost().into());
    }
    let mut body = response.into_body();
    let mut out = Vec::new();
    while let Some(bytes) = body.data().await {
        let bytes = bytes?;
        if out.len() + bytes.len() > 1024 {
            return Err(lost().into());
        }
        out.extend_from_slice(&bytes);
        body.flow_control().release_capacity(bytes.len())?;
    }
    let trailers = body.trailers().await?.ok_or_else(lost)?;
    if out != payload || trailers.get("grpc-status").and_then(|h| h.to_str().ok()) != Some("0") {
        return Err(lost().into());
    }
    socket
        .write_all(format!("PASS instance={} bytes=64\n", client.instance).as_bytes())
        .await?;
    tracing::info!(
        worker,
        instance = client.instance,
        "NODE_POOL_FIXTURE_RPC PASS"
    );
    Ok(())
}
pub(crate) async fn run(worker: usize) {
    tracing::warn!(
        worker,
        "Stage-B node-pool fixture policy enabled; production request policy is not installed"
    );
    let mut incoming = node_pool::accept(worker);
    let cache: Backends = Default::default();
    let permits = Arc::new(Semaphore::new(32));
    let listener = match tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 17270)).await {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!(%error,"node-pool fixture bind failed");
            return;
        }
    };
    loop {
        tokio::select! {
            Some(mut incoming)=incoming.recv()=>{
                let Ok(permit)=permits.clone().try_acquire_owned() else {incoming.respond.send_reset(h2::Reason::REFUSED_STREAM);continue;};
                let cache=cache.clone();tokio::spawn(async move {let _permit=permit;
                    match tokio::time::timeout(TIMEOUT,forward(incoming,cache)).await {
                        Ok(Ok(()))=>{},other=>tracing::warn!(?other,"node-pool fixture forward failed"),
                    }
                });
            }
            accepted=listener.accept()=>{
                let Ok((socket,_))=accepted else {continue;};
                let Ok(permit)=permits.clone().try_acquire_owned() else {continue;};
                tokio::spawn(async move {let _permit=permit;
                    let result=tokio::time::timeout(TIMEOUT,probe(worker,socket)).await;
                    if let Err(error)=result {tracing::warn!(%error,"node-pool fixture probe timed out");}
                    else if let Ok(Err(error))=result {tracing::warn!(%error,"node-pool fixture probe failed");}
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn queued_rpc_after_lane_close_never_reads_a_retired_native_worker() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (a, b) = tokio::io::duplex(4096);
            let ((mut sender, client), mut server) =
                tokio::try_join!(h2::client::handshake(a), h2::server::handshake(b)).unwrap();
            let drive_client = tokio::spawn(client);
            let metadata = Metadata {
                source: "00112233-4455-6677-8899-aabbccddeeff".parse().unwrap(),
                destination: "ffeeddcc-bbaa-9988-7766-554433221100".parse().unwrap(),
                port: 8080.try_into().unwrap(),
                service: "55555555-5555-5555-5555-555555555555".parse().unwrap(),
                service_ip: "10.96.0.1".parse().unwrap(),
                service_port: 8080.try_into().unwrap(),
            };
            let mut request = http::Request::builder()
                .uri("http://fixture/test")
                .body(())
                .unwrap();
            metadata.insert(request.headers_mut());
            let (response, _) = sender.send_request(request, true).unwrap();
            let (request, respond) = server.accept().await.unwrap().unwrap();
            let incoming = Incoming {
                native: crate::node_pool::NativeRef {
                    worker: usize::MAX,
                    slot: 0,
                    instance: 1,
                    thread: std::thread::current().id(),
                    alive: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                },
                contract: dmesh_node_pool::Contract {
                    cluster: "test".into(),
                    local_node: "local".into(),
                    peer_node: "peer".into(),
                    revision: 1.try_into().unwrap(),
                    workers: 1.try_into().unwrap(),
                    owner: 0,
                    role: dmesh_node_pool::Role::Server,
                },
                instance: 1,
                request,
                respond,
            };
            let error = forward(incoming, Default::default()).await.unwrap_err();
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::PermissionDenied
            );
            let drive_server =
                tokio::spawn(async move { while server.accept().await.is_some() {} });
            assert!(response.await.unwrap_err().is_reset());
            drive_server.abort();
            drive_client.abort();
        })
        .await
        .expect("closed-lane RPC fixture stalled");
    }
}
