//! Native worker-local raw RDMA I/O and request-independent H2 prewarm.
//! Control/IPsec/bootstrap grants come from the C node manager. Request policy
//! is supplied by the receiving adapter; without one every stream is refused.
use bytes::Bytes;
use dmesh_node_pool::{Contract, Pool, Role, Settings};
use std::{
    collections::HashMap,
    ffi::CStr,
    io,
    os::raw::{c_char, c_void},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock,
    },
    task::{Context, Poll, Waker},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{mpsc, Notify},
    task::AbortHandle,
};

#[repr(C)]
#[derive(Clone)]
struct Info {
    instance: u64,
    revision: u64,
    slot: u32,
    worker: u16,
    workers: u16,
    client: u8,
    peer: [c_char; 254],
    node: [c_char; 254],
    cluster: [c_char; 128],
    remote_worker: u16,
}
extern "C" {
    fn peer_node_transport_ready() -> i32;
    fn peer_node_pool_io(worker: *mut c_void) -> *mut c_void;
    fn peer_node_pool_lane_next(worker: *mut c_void, cursor: *mut u32, info: *mut Info) -> i32;
    fn peer_node_pool_lane_valid(worker: *mut c_void, slot: u32, instance: u64) -> i32;
    fn peer_node_pool_prefer_sub(worker: *mut c_void, slot: u32, instance: u64) -> i32;
    fn peer_node_pool_lane_attach(worker: *mut c_void, slot: u32, instance: u64) -> i32;
    fn peer_node_pool_lane_ready(worker: *mut c_void, slot: u32, instance: u64) -> i32;
    fn peer_node_pool_lane_detach(worker: *mut c_void, slot: u32, instance: u64) -> i32;
    fn peer_node_pool_lane_read(
        worker: *mut c_void,
        slot: u32,
        instance: u64,
        out: *mut u8,
        len: usize,
    ) -> isize;
    fn peer_node_pool_lane_write(
        worker: *mut c_void,
        slot: u32,
        instance: u64,
        input: *const u8,
        len: usize,
    ) -> isize;
}
/// Required-peer transport readiness, published by the native control owner.
pub fn transport_ready() -> bool {
    unsafe { peer_node_transport_ready() != 0 }
}
fn failed() -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionAborted,
        "native node-H2 lane unavailable",
    )
}
#[derive(Default)]
struct Wake {
    alive: Arc<AtomicBool>,
    read: Mutex<Option<Waker>>,
    write: Mutex<Option<Waker>>,
    driver: Arc<Notify>,
}
impl Wake {
    fn wake(&self) {
        if let Some(w) = self.read.lock().unwrap().take() {
            w.wake();
        }
        if let Some(w) = self.write.lock().unwrap().take() {
            w.wake();
        }
    }
}
struct NativeIo {
    worker: usize,
    slot: u32,
    instance: u64,
    thread: std::thread::ThreadId,
    wake: Arc<Wake>,
}
impl NativeIo {
    fn owner(&self) -> io::Result<()> {
        if self.thread != std::thread::current().id() || !self.wake.alive.load(Ordering::Acquire) {
            return Err(failed());
        }
        Ok(())
    }
}
impl Drop for NativeIo {
    fn drop(&mut self) {
        self.wake.alive.store(false, Ordering::Release);
        // A foreign-thread drop retains the C reader fence rather than touching
        // a worker's QP. Normal runtime cancellation drops I/O on its owner.
        // This is the shared H2 driver, never an individual migrating flow.
        // Detach quarantines just this lane; it must not revoke the peer.
        if self.thread == std::thread::current().id() {
            unsafe {
                peer_node_pool_lane_detach(self.worker as *mut _, self.slot, self.instance);
            }
            self.wake.driver.notify_one();
        }
    }
}
impl AsyncRead for NativeIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.owner()?;
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        *self.wake.read.lock().unwrap() = Some(cx.waker().clone());
        let bytes = out.initialize_unfilled();
        let n = unsafe {
            peer_node_pool_lane_read(
                self.worker as *mut _,
                self.slot,
                self.instance,
                bytes.as_mut_ptr(),
                bytes.len(),
            )
        };
        if n == -(libc::EAGAIN as isize) {
            return Poll::Pending;
        }
        if n < 0 {
            return Poll::Ready(Err(failed()));
        }
        out.advance(n as usize);
        self.wake.driver.notify_one();
        Poll::Ready(Ok(()))
    }
}
impl AsyncWrite for NativeIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.owner()?;
        *self.wake.write.lock().unwrap() = Some(cx.waker().clone());
        let n = unsafe {
            peer_node_pool_lane_write(
                self.worker as *mut _,
                self.slot,
                self.instance,
                bytes.as_ptr(),
                bytes.len(),
            )
        };
        if n == -(libc::EAGAIN as isize) {
            return Poll::Pending;
        }
        if n < 0 {
            return Poll::Ready(Err(failed()));
        }
        self.wake.driver.notify_one();
        Poll::Ready(Ok(n as usize))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.owner())
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.owner())
    }
}

#[derive(Clone)]
pub struct Client {
    pub remote_worker: u16,
    pub contract: Contract,
    pub instance: u64,
    pub sender: h2::client::SendRequest<Bytes>,
    pub(crate) native: NativeRef,
}
type Key = (usize, Arc<str>);
type Lanes = [Option<Client>; 2];
fn clients() -> &'static Mutex<HashMap<Key, Lanes>> {
    static C: OnceLock<Mutex<HashMap<Key, Lanes>>> = OnceLock::new();
    C.get_or_init(Default::default)
}

fn ordered(lanes: &Lanes) -> impl Iterator<Item = &Client> {
    // Draw once per RPC for each pair of prewarmed lanes. Only the owner
    // may dereference the C worker and advance its random state.
    let secondary = lanes[0].is_some()
        && lanes[1].as_ref().is_some_and(|c| {
            let n = &c.native;
            n.on_owner()
                && unsafe { peer_node_pool_prefer_sub(n.worker as *mut _, n.slot, n.instance) != 0 }
        });
    let first = usize::from(secondary);
    lanes[first].iter().chain(lanes[1 - first].iter())
}

/// Never dials or allocates a lane. Returns only an already prewarmed client.
pub fn client(worker: usize, peer: &str) -> Option<Client> {
    let clients = clients().lock().unwrap();
    let lanes = clients.get(&(worker, peer.into()))?;
    let selected = ordered(lanes).find(|client| client.native.active());
    selected.cloned()
}
pub(crate) fn worker_clients(worker: usize) -> Vec<Client> {
    clients()
        .lock()
        .unwrap()
        .iter()
        .filter(|((w, _), _)| *w == worker)
        .flat_map(|(_, lanes)| ordered(lanes).cloned())
        .collect()
}
pub struct Incoming {
    pub(crate) native: NativeRef,
    pub contract: Contract,
    pub instance: u64,
    pub request: http::Request<h2::RecvStream>,
    pub respond: h2::server::SendResponse<Bytes>,
}
#[derive(Clone)]
pub(crate) struct NativeRef {
    pub worker: usize,
    pub slot: u32,
    pub instance: u64,
    pub thread: std::thread::ThreadId,
    pub alive: Arc<AtomicBool>,
}
impl NativeRef {
    fn on_owner(&self) -> bool {
        self.thread == std::thread::current().id() && self.alive.load(Ordering::Acquire)
    }

    pub(crate) fn active(&self) -> bool {
        self.on_owner()
            && unsafe {
                peer_node_pool_lane_valid(self.worker as *mut _, self.slot, self.instance) != 0
            }
    }
}

fn receivers() -> &'static Mutex<HashMap<usize, mpsc::UnboundedSender<Incoming>>> {
    static R: OnceLock<Mutex<HashMap<usize, mpsc::UnboundedSender<Incoming>>>> = OnceLock::new();
    R.get_or_init(Default::default)
}
/// Install the worker's request-policy adapter before admitting RPCs.
/// Dispatch does not impose an RPC-count quota or block the H2 parser.
pub fn accept(worker: usize) -> mpsc::UnboundedReceiver<Incoming> {
    let (tx, rx) = mpsc::unbounded_channel();
    receivers().lock().unwrap().insert(worker, tx);
    rx
}
pub(crate) struct NativeNodeDriver {
    worker: usize,
    id: usize,
    tasks: HashMap<(u32, u64), (AbortHandle, Arc<Wake>)>,
    wake: Arc<Notify>,
    fixture: Option<AbortHandle>,
    fixture_started: bool,
}
impl NativeNodeDriver {
    pub(crate) unsafe fn new(worker: *mut c_void, id: usize, wake: Arc<Notify>) -> Option<Self> {
        let worker = peer_node_pool_io(worker);
        if worker.is_null() {
            return None;
        }
        Some(Self {
            worker: worker as usize,
            id,
            tasks: HashMap::new(),
            wake,
            fixture: None,
            fixture_started: false,
        })
    }
    pub(crate) fn progress(&mut self) -> io::Result<()> {
        if !self.fixture_started {
            self.fixture_started = true;
            if std::env::var("DPUMESH_NODE_POOL_FIXTURE").as_deref() == Ok("1") {
                self.fixture =
                    Some(tokio::spawn(crate::node_pool_fixture::run(self.id)).abort_handle());
            }
        }
        self.tasks.retain(|_, (task, wake)| {
            wake.wake();
            !task.is_finished()
        });
        let mut cursor = 0;
        loop {
            let mut info: Info = unsafe { std::mem::zeroed() };
            let rc =
                unsafe { peer_node_pool_lane_next(self.worker as *mut _, &mut cursor, &mut info) };
            if rc < 0 {
                return Err(failed());
            }
            if rc == 0 {
                break;
            }
            if usize::from(info.worker) != self.id || info.worker >= info.workers {
                return Err(failed());
            }
            if unsafe {
                peer_node_pool_lane_attach(self.worker as *mut _, info.slot, info.instance)
            } != 0
            {
                continue;
            }
            let wake = Arc::new(Wake {
                alive: Arc::new(AtomicBool::new(true)),
                driver: self.wake.clone(),
                ..Default::default()
            });
            let io = NativeIo {
                worker: self.worker,
                slot: info.slot,
                instance: info.instance,
                thread: std::thread::current().id(),
                wake: wake.clone(),
            };
            let id = self.id;
            let instance = info.instance;
            let slot = info.slot;
            let task = tokio::spawn(async move {
                if std::env::var("DMESH_H2_RESET_DIAG").as_deref() == Ok("1") {
                    eprintln!(
                        "[node H2] DIAG_MAP worker={id} instance={instance} client={} thread={:?}",
                        info.client,
                        std::thread::current().id()
                    );
                }
                let result = prewarm(id, info, io).await;
                if let Err(error) = result {
                    eprintln!("[node H2] STOP worker={id} instance={instance} error={error:?}");
                } else {
                    eprintln!("[node H2] STOP worker={id} instance={instance} result=ok");
                }
            });
            self.tasks
                .insert((slot, instance), (task.abort_handle(), wake));
        }
        Ok(())
    }
}
impl Drop for NativeNodeDriver {
    fn drop(&mut self) {
        for (_, (task, wake)) in self.tasks.drain() {
            wake.alive.store(false, Ordering::Release);
            task.abort();
        }
        if let Some(task) = self.fixture.take() {
            task.abort();
        }
        clients()
            .lock()
            .unwrap()
            .retain(|(worker, _), _| *worker != self.id);
    }
}
async fn prewarm(
    id: usize,
    info: Info,
    io: NativeIo,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let string = |bytes: &[c_char]| {
        unsafe { CStr::from_ptr(bytes.as_ptr()) }
            .to_string_lossy()
            .into_owned()
    };
    let contract = Contract {
        cluster: string(&info.cluster).into(),
        local_node: string(&info.node).into(),
        peer_node: string(&info.peer).into(),
        revision: info.revision.try_into()?,
        workers: info.workers.try_into()?,
        owner: info.worker,
        role: if info.client != 0 {
            Role::Client
        } else {
            Role::Server
        },
    };
    // C has already authenticated the signed contract on both endpoints. The
    // mirrored description rechecks the same Rust wire/owner invariants.
    let mut remote = contract.clone();
    std::mem::swap(&mut remote.local_node, &mut remote.peer_node);
    remote.owner = info.remote_worker;
    remote.role = if contract.role == Role::Client {
        Role::Server
    } else {
        Role::Client
    };
    let secondary = info.worker != info.remote_worker;
    let negotiated = contract.negotiate_lane(
        &remote,
        dmesh_node_pool::wire::ALPN,
        dmesh_node_pool::wire::VERSION,
        secondary,
    )?;
    let mut pool = Pool::new(info.worker, 1.try_into()?)?;
    pool.require_peers([contract.peer_node.clone()])?;
    let lane = pool.prepare(negotiated)?;
    let permit = lane.claim_h2()?;
    let h2_instance = permit.instance().get();
    let worker = io.worker;
    let slot = io.slot;
    let instance = io.instance;
    let native = NativeRef {
        worker,
        slot,
        instance,
        thread: io.thread,
        alive: io.wake.alive.clone(),
    };
    let key = (id, contract.peer_node.clone());
    if contract.role == Role::Client {
        let (sender, connection) = permit.client(io, Settings::default()).await?;
        lane.ready()?;
        if unsafe { peer_node_pool_lane_ready(worker as *mut _, slot, instance) } != 0 {
            return Err(failed().into());
        }
        let index = usize::from(secondary);
        clients().lock().unwrap().entry(key.clone()).or_default()[index] = Some(Client {
            remote_worker: info.remote_worker,
            contract,
            instance: h2_instance,
            sender,
            native,
        });
        tracing::info!(worker=id,remote_worker=info.remote_worker,peer=%key.1,instance,slot,"native node-H2 READY");
        let result = connection.await;
        let mut clients = clients().lock().unwrap();
        if let Some(lanes) = clients.get_mut(&key) {
            if lanes[index]
                .as_ref()
                .is_some_and(|c| c.instance == h2_instance)
            {
                lanes[index] = None;
            }
            if lanes.iter().all(Option::is_none) {
                clients.remove(&key);
            }
        }
        result?;
    } else {
        let mut connection = permit.server(io, Settings::default()).await?;
        lane.ready()?;
        // The returned H2 owns the same native I/O until its parser is dropped.
        if unsafe { peer_node_pool_lane_ready(worker as *mut _, slot, instance) } != 0 {
            return Err(failed().into());
        }
        tracing::info!(worker=id,remote_worker=info.remote_worker,peer=%key.1,instance,slot,"native node-H2 READY");
        while let Some(request) = connection.accept().await {
            // accept reports connection-driver failures, not per-RPC resets.
            // Do not swallow an error and repoll a terminal H2 connection.
            let (request, mut respond) = request?;
            let receiver = receivers().lock().unwrap().get(&id).cloned();
            if let Some(receiver) = receiver {
                let incoming = Incoming {
                    native: native.clone(),
                    contract: contract.clone(),
                    instance: h2_instance,
                    request,
                    respond,
                };
                if let Err(mut error) = receiver.send(incoming) {
                    error.0.respond.send_reset(h2::Reason::REFUSED_STREAM);
                }
            } else {
                respond.send_reset(h2::Reason::REFUSED_STREAM);
            }
        }
    }
    Ok(())
}
