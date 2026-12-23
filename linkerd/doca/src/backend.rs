//! The flows of host processes that provide a service (BACKEND flows). The
//! acceptor publishes each here, and the outbound connector takes it instead of
//! dialing TCP. A flow is used on the worker it arrived at, by one HTTP/2 owner
//! at a time.

use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, OnceLock,
    },
};

use dmesh_node_pool::{wire::PodUid, LocalRegistration, RegistrationId};
use tokio::sync::{mpsc, watch};

use crate::{worker::listener_known, DmeshIo, PeerOrigin};

// === Workers ===

static RUNTIMES: OnceLock<Mutex<HashMap<usize, tokio::runtime::Handle>>> = OnceLock::new();

tokio::task_local! { static TASK_WORKER: usize; }
std::thread_local! {
    static THREAD_WORKER: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// The worker whose flows the calling task may use: its thread's, or else that
/// of the `on_worker` it runs in.
pub fn current_worker() -> usize {
    THREAD_WORKER
        .get()
        .unwrap_or_else(|| TASK_WORKER.try_with(|worker| *worker).unwrap_or(0))
}

pub async fn on_worker<F: std::future::Future>(worker: usize, future: F) -> F::Output {
    TASK_WORKER.scope(worker, future).await
}

/// The calling thread's runtime runs the worker.
pub fn register_worker(worker: usize) {
    RUNTIMES
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .insert(worker, tokio::runtime::Handle::current());
}

/// As `register_worker`, for a thread that runs nothing else. Tasks it spawns
/// keep the worker, which they would not inherit from `on_worker`.
pub fn register_shard_worker(worker: usize) {
    assert_eq!(
        tokio::runtime::Handle::current().runtime_flavor(),
        tokio::runtime::RuntimeFlavor::CurrentThread
    );
    let previous = THREAD_WORKER.replace(Some(worker));
    assert!(
        previous.is_none_or(|previous| previous == worker),
        "a thread runs one worker"
    );
    register_worker(worker);
}

pub fn worker_runtime(worker: usize) -> Option<tokio::runtime::Handle> {
    RUNTIMES.get()?.lock().unwrap().get(&worker).cloned()
}

// === Which addresses are reached by DMA ===

/// The services of the file `DMESH_ROUTES`, when it is used.
static ROUTES: OnceLock<Option<watch::Receiver<Arc<dmesh_routing::Manifest>>>> = OnceLock::new();

/// The endpoints that `ROUTES` ever had: one that left it is refused, not dialed.
static ROUTED: OnceLock<Mutex<HashSet<SocketAddr>>> = OnceLock::new();

fn remember_endpoints(manifest: &dmesh_routing::Manifest) {
    let endpoints = manifest.services.values().flat_map(|s| &s.endpoints);
    ROUTED
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .extend(endpoints.map(|endpoint| endpoint.dma));
}

fn was_routed(addr: &SocketAddr) -> bool {
    let routed = ROUTED.get_or_init(Default::default).lock().unwrap();
    routed.contains(addr)
}

/// Reads `DMESH_ROUTES`. Comes before the hardware is opened.
pub fn init_routes() -> Result<(), String> {
    let routes = dmesh_routing::from_env()?;
    if let Some(routes) = &routes {
        let manifest = routes.borrow();
        if let Ok(workers) = std::env::var("DMESH_NUM_WORKERS") {
            if workers.parse() != Ok(manifest.workers) {
                return Err("manifest worker count mismatch".into());
            }
        }
        remember_endpoints(&manifest);
    }
    ROUTES
        .set(routes)
        .map_err(|_| "routes already initialized".to_string())
}

/// Whether `addr` is reached by DMA or not at all. It is when a host process
/// listens on it: a flow is only ever published for such an address. The
/// dispatcher still knows a listener for DMESH_LISTENER_GRACE_MS after it ended,
/// so that a restarting server is refused, as a dead TCP server would be. Then
/// the address may be another Pod's, without DMA.
pub fn is_dma(addr: &SocketAddr) -> bool {
    if matches!(addr, SocketAddr::V4(addr) if listener_known(addr)) {
        return true;
    }
    let Some(Some(routes)) = ROUTES.get() else {
        return false;
    };
    let manifest = routes.borrow();
    remember_endpoints(&manifest);
    if manifest.by_vip(*addr).is_some() || was_routed(addr) {
        return true;
    }
    // The file may be newer than what its watch delivered.
    let latest = std::env::var_os("DMESH_ROUTES")
        .and_then(|path| dmesh_routing::Manifest::read(path.as_ref()).ok());
    if let Some(latest) = latest {
        remember_endpoints(&latest);
    }
    was_routed(addr)
}

pub fn endpoint_enabled(addr: SocketAddr) -> bool {
    match ROUTES.get() {
        Some(Some(routes)) => routes.borrow().endpoint(addr).is_some_and(|e| e.enabled),
        _ => true,
    }
}

// === Requests for a flow ===

static REQUESTERS: OnceLock<Mutex<HashMap<usize, mpsc::Sender<std::net::SocketAddrV4>>>> =
    OnceLock::new();

pub(crate) fn register_requester(worker: usize, requester: mpsc::Sender<std::net::SocketAddrV4>) {
    REQUESTERS
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .insert(worker, requester);
}

/// Asks for a flow to `addr` on the worker. The caller repeats it until the flow
/// is published: a request may be lost, and a second one changes nothing.
pub fn request_connection(worker: usize, addr: SocketAddr) {
    let requesters = REQUESTERS.get_or_init(Default::default).lock().unwrap();
    if let (Some(requester), SocketAddr::V4(addr)) = (requesters.get(&worker), addr) {
        let _ = requester.try_send(addr);
    }
}

// === Published flows ===

/// Names one published flow.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Route {
    pub worker: usize,
    owner: usize,
    slot: usize,
    epoch: usize,
}

struct Flow {
    route: Route,
    /// Until the connector takes it.
    io: Option<DmeshIo>,
    /// Cleared for good when the flow starts to end.
    live: Arc<AtomicBool>,
    /// The flow's slot is free: no DMA uses its memory.
    retired: bool,
    registration: Option<(PodUid, RegistrationId)>,
}

impl Flow {
    fn is_live(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }

    fn end(&mut self) {
        self.live.store(false, Ordering::Release);
        self.io = None;
    }
}

/// The flows to one address on one worker.
#[derive(Default)]
struct Backend {
    flows: Vec<Flow>,
    /// The flow in use. It stays so until it is retired and not leased, so that no
    /// other flow starts while its memory may still be read.
    active: Option<Route>,
    /// `active` has an HTTP/2 owner.
    leased: bool,
    changed: watch::Sender<()>,
}

impl Backend {
    fn flow(&mut self, route: Route) -> Option<&mut Flow> {
        self.flows.iter_mut().find(|flow| flow.route == route)
    }

    /// The flow in use, or the next one that can be.
    fn select(&mut self) -> Option<&mut Flow> {
        let route = self.active.or_else(|| {
            let mut unused = self.flows.iter().filter(|f| f.is_live() && f.io.is_some());
            unused.next().map(|flow| flow.route)
        })?;
        self.active = Some(route);
        self.flow(route).filter(|flow| flow.is_live())
    }
}

type Backends = HashMap<(usize, SocketAddr), Backend>;

fn backends() -> std::sync::MutexGuard<'static, Backends> {
    static BACKENDS: OnceLock<Mutex<Backends>> = OnceLock::new();
    BACKENDS.get_or_init(Default::default).lock().unwrap()
}

/// Names an acceptor: slot numbers repeat across workers.
pub fn new_owner() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// `origin` is the verified identity of the Pod that provides the service, which
/// a request from another node is pinned to.
pub fn publish(
    owner: usize,
    slot: usize,
    worker: usize,
    addr: SocketAddr,
    origin: Option<PeerOrigin>,
    io: DmeshIo,
) {
    static EPOCH: AtomicUsize = AtomicUsize::new(1);
    let route = Route {
        worker,
        owner,
        slot,
        epoch: EPOCH.fetch_add(1, Ordering::Relaxed),
    };
    let registration = origin.and_then(|origin| {
        let id = RegistrationId {
            session: origin.session_id.try_into().ok()?,
            epoch: origin.session_epoch.try_into().ok()?,
            generation: origin.generation.try_into().ok()?,
        };
        Some((origin.pod_uid.parse().ok()?, id))
    });
    tracing::info!(?route, %addr, "dmesh backend candidate published");

    let mut backends = backends();
    let backend = backends.entry((worker, addr)).or_default();
    assert!(
        !backend
            .flows
            .iter()
            .any(|flow| flow.route.owner == owner && flow.route.slot == slot && !flow.retired),
        "backend slot reused before retirement"
    );
    backend.flows.push(Flow {
        route,
        io: Some(io),
        live: Arc::new(AtomicBool::new(true)),
        retired: false,
        registration,
    });
    backend.changed.send_replace(());
}

fn for_flow_of_slot(
    owner: usize,
    slot: usize,
    addr: &SocketAddr,
    update: impl Fn(&mut Backend, Route),
) {
    for ((_, address), backend) in backends().iter_mut() {
        // A retired flow of the slot may still have its owner.
        let mut flows = backend.flows.iter().filter(|flow| !flow.retired);
        let flow = flows.find(|flow| flow.route.owner == owner && flow.route.slot == slot);
        if let (true, Some(route)) = (address == addr, flow.map(|flow| flow.route)) {
            update(backend, route);
            backend.changed.send_replace(());
        }
    }
}

/// The slot's flow failed or closes: nothing new uses it.
pub fn disable(owner: usize, slot: usize, addr: &SocketAddr) {
    for_flow_of_slot(owner, slot, addr, |backend, route| {
        backend.flow(route).expect("flow of the slot").end();
    });
}

/// The slot is free.
pub fn unpublish(owner: usize, slot: usize, addr: &SocketAddr) {
    for_flow_of_slot(owner, slot, addr, |backend, route| {
        let flow = backend.flow(route).expect("flow of the slot");
        flow.end();
        flow.retired = true;
        if backend.active != Some(route) {
            backend.flows.retain(|flow| flow.route != route);
        } else if !backend.leased {
            backend.active = None;
            backend.flows.retain(|flow| flow.route != route);
        }
    });
}

/// Makes the caller the HTTP/2 owner of the flow to `addr`, when there is one
/// without. `release_route` ends it.
pub fn lease_route(worker: usize, addr: SocketAddr) -> Option<Route> {
    let mut backends = backends();
    let backend = backends.get_mut(&(worker, addr))?;
    let route = backend.select()?.route;
    if std::mem::replace(&mut backend.leased, true) {
        return None;
    }
    Some(route)
}

/// Comes after the owner let go of the flow's IO.
pub fn release_route(addr: SocketAddr, route: Route) {
    let mut backends = backends();
    let Some(backend) = backends.get_mut(&(route.worker, addr)) else {
        return;
    };
    if backend.active != Some(route) {
        return;
    }
    backend.leased = false;
    if backend.flow(route).is_some_and(|flow| flow.retired) {
        backend.active = None;
        backend.flows.retain(|flow| flow.route != route);
    }
    backend.changed.send_replace(());
}

/// The IO of the flow in use, once.
pub fn take(worker: usize, addr: &SocketAddr) -> Option<DmeshIo> {
    let mut backends = backends();
    backends.get_mut(&(worker, *addr))?.select()?.io.take()
}

/// False from when the flow starts to end. Its owner keeps the signal, so that a
/// request takes no lock.
pub fn route_signal(addr: SocketAddr, route: Route) -> Arc<AtomicBool> {
    let mut backends = backends();
    let backend = backends.get_mut(&(route.worker, addr));
    match backend.and_then(|backend| backend.flow(route)) {
        Some(flow) => flow.live.clone(),
        None => Default::default(),
    }
}

pub(crate) fn route_registration_matches(
    addr: SocketAddr,
    route: Route,
    registration: &LocalRegistration,
) -> bool {
    let mut backends = backends();
    let backend = backends.get_mut(&(route.worker, addr));
    backend
        .and_then(|backend| backend.flow(route))
        .is_some_and(|flow| flow.registration == Some((registration.uid, registration.id)))
}

/// Changes whenever a flow to `addr` comes, goes or is released.
pub(crate) fn changes(worker: usize, addr: SocketAddr) -> watch::Receiver<()> {
    let mut backends = backends();
    let backend = backends.entry((worker, addr)).or_default();
    backend.changed.subscribe()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn spawned_tasks_keep_the_dedicated_worker() {
        let threads: Vec<_> = [91, 92]
            .into_iter()
            .map(|worker| {
                std::thread::spawn(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(async {
                            register_shard_worker(worker);
                            assert_eq!(current_worker(), worker);
                            let child = tokio::spawn(async move {
                                tokio::task::yield_now().await;
                                assert_eq!(current_worker(), worker);
                                // A task scope cannot impersonate another pinned shard.
                                on_worker(0, async {
                                    assert_eq!(current_worker(), worker);
                                })
                                .await;
                                tokio::spawn(async move {
                                    assert_eq!(current_worker(), worker);
                                })
                                .await
                                .unwrap();
                            });
                            child.await.unwrap();
                        });
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
    }
    fn publish_flow(owner: usize, worker: usize, addr: SocketAddr) {
        let (io, _) = crate::dmesh_io_pair(addr);
        publish(owner, 0, worker, addr, None, io);
    }

    #[test]
    fn each_worker_has_its_own_flows() {
        let addr = "10.251.3.1:8080".parse().unwrap();
        let owners = [new_owner(), new_owner()];
        publish_flow(owners[0], 21, addr);
        publish_flow(owners[1], 22, addr);
        let a = lease_route(21, addr).unwrap();
        assert_eq!(a.worker, 21);
        assert!(lease_route(21, addr).is_none(), "one HTTP/2 owner");
        let b = lease_route(22, addr).unwrap();
        assert_eq!(b.worker, 22);
        assert!(take(23, &addr).is_none(), "another worker's flow");
        assert!(take(21, &addr).is_some());
        assert!(take(21, &addr).is_none(), "taken once");
        assert!(take(22, &addr).is_some());

        let (live_a, live_b) = (route_signal(addr, a), route_signal(addr, b));
        disable(owners[0], 0, &addr);
        assert!(!live_a.load(Ordering::Acquire));
        assert!(live_b.load(Ordering::Acquire));
        unpublish(owners[0], 0, &addr);
        release_route(addr, a);
        unpublish(owners[1], 0, &addr);
        release_route(addr, b);
        assert!(!is_dma(&addr), "nobody listens on it");
    }

    #[test]
    fn the_next_flow_waits_for_the_last_ones_end() {
        let addr = "10.251.3.2:8080".parse().unwrap();
        let owners = [new_owner(), new_owner()];
        publish_flow(owners[0], 24, addr);
        let first = lease_route(24, addr).unwrap();
        publish_flow(owners[1], 24, addr);
        disable(owners[0], 0, &addr);
        release_route(addr, first);
        assert!(lease_route(24, addr).is_none(), "the slot is not free yet");
        unpublish(owners[0], 0, &addr);
        let second = lease_route(24, addr).unwrap();
        assert_ne!(first, second);

        // The slot is free and has its next flow, the last one's owner still there.
        unpublish(owners[1], 0, &addr);
        publish_flow(owners[1], 24, addr);
        assert!(lease_route(24, addr).is_none());
        unpublish(owners[1], 0, &addr);
        publish_flow(owners[1], 24, addr);
        release_route(addr, second);
        assert!(lease_route(24, addr).is_some());
    }
}
