//! Feeds connections received over the DPU DMA path into the outbound stack.
//!
//! This is the DMA analogue of `serve::serve`: instead of a TCP listener it
//! consumes [`dmesh_doca::DmeshEvent`]s from the driver. On each `ConnReady`
//! it builds a [`DmeshTarget`] (carrying the flow's original destination, the
//! routing key normally recovered via `SO_ORIGINAL_DST`) and a
//! [`dmesh_doca::DmeshIo`], registers the IO handle with the driver, then
//! drives the outbound `NewService` on a per-connection task. The outbound
//! stack then applies protocol detection, discovery, load balancing and mTLS
//! exactly as for an intercepted TCP connection.

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;

use dmesh_doca::{dmesh_io_pair, DmeshEvent, DmeshIo, FlowId, Registrar};
use futures::StreamExt;
use linkerd_app_core::{
    identity, profiles,
    proxy::{
        api_resolve::{ConcreteAddr, Metadata},
        core::{Resolve, Update},
        http,
    },
    svc::{self, NewService, Param, ServiceExt},
    tls,
    transport::addrs::{AddrPair, ClientAddr, OrigDstAddr, Remote, ServerAddr},
    Conditional, Error,
};
use linkerd_app_inbound::policy::AllowPolicy;
use tokio::sync::{mpsc, watch};
use tracing::{debug, debug_span, info, warn, Instrument};

mod endpoint_policy;

/// Counts each DMA client connection's retired instructions with its poll
/// time; `read` returns the calling thread's instruction count.
pub fn count_flow_instructions(read: fn() -> u64) {
    http::flow_stats::set_instruction_reader(read);
}

/// Server-side target for a DMA-received connection. Mirrors the `Param` impls
/// of `linkerd_proxy_transport::orig_dst::Addrs` that the outbound stack reads,
/// plus the source workload identity (`client_id`) that the fused inbound-authz
/// gate consumes. Because the DMA path has no mTLS handshake, the source
/// identity is carried explicitly from the flow metadata and presented to
/// authorization as an already-established peer.
#[derive(Clone, Debug)]
pub struct DmeshTarget {
    orig_dst: OrigDstAddr,
    client: Remote<ClientAddr>,
    /// Source workload identity attested at DMA ingress, or `None` for an
    /// unauthenticated (plaintext-equivalent) flow.
    client_id: Option<tls::ClientId>,
}

impl DmeshTarget {
    pub(crate) fn from_node(
        v: &dmesh_doca::node_pool_http::Verified,
    ) -> Result<Self, linkerd_app_core::Error> {
        let domain = std::env::var("DPUMESH_IDENTITY_TRUST_DOMAIN")
            .unwrap_or_else(|_| "linkerd.cluster.local".into());
        let id = identity::Id::from_str(&format!(
            "{}.{}.serviceaccount.identity.{}",
            v.source.service_account, v.source.namespace, domain
        ))?;
        Ok(Self {
            orig_dst: OrigDstAddr(v.binding.registration.address),
            client: Remote(ClientAddr(SocketAddr::new(v.source.ip, 0))),
            client_id: Some(tls::ClientId(id)),
        })
    }
    /// A connection that reached the proxy over TCP (`dmesh_tcp`): its
    /// original destination, its peer, and the workload identity it presents.
    pub(crate) fn tcp(
        orig_dst: OrigDstAddr,
        client: Remote<ClientAddr>,
        client_id: Option<tls::ClientId>,
    ) -> Self {
        Self {
            orig_dst,
            client,
            client_id,
        }
    }

    /// Source workload identity, if the flow carried one.
    pub fn client_id(&self) -> Option<tls::ClientId> {
        self.client_id.clone()
    }
}

/// The mesh identity of a workload string as a DMA flow carries it; an empty
/// or malformed workload yields no identity (unauthenticated).
pub(crate) fn workload_identity(workload: &str) -> Option<tls::ClientId> {
    if workload.is_empty() {
        return None;
    }
    identity::Id::from_str(workload).ok().map(tls::ClientId)
}

impl Param<OrigDstAddr> for DmeshTarget {
    fn param(&self) -> OrigDstAddr {
        self.orig_dst
    }
}

impl Param<Remote<ClientAddr>> for DmeshTarget {
    fn param(&self) -> Remote<ClientAddr> {
        self.client
    }
}

impl Param<AddrPair> for DmeshTarget {
    fn param(&self) -> AddrPair {
        let Remote(client) = self.client;
        AddrPair(client, ServerAddr(self.orig_dst.into()))
    }
}

/// The source identity presented to authorization. With a workload it reads as
/// an established mesh peer (no handshake — same-node in-process attestation);
/// without one it is `NoClientHello`, i.e. unauthenticated, so identity-gated
/// policies deny exactly as they would for a plaintext connection.
impl Param<tls::ConditionalServerTls> for DmeshTarget {
    fn param(&self) -> tls::ConditionalServerTls {
        match &self.client_id {
            Some(id) => Conditional::Some(tls::ServerTls::Established {
                client_id: Some(id.clone()),
                negotiated_protocol: None,
            }),
            None => Conditional::None(tls::NoServerTls::NoClientHello),
        }
    }
}

impl From<&FlowId> for DmeshTarget {
    fn from(flow: &FlowId) -> Self {
        // Parse the attested workload string into a mesh identity; an empty or
        // malformed workload yields no identity (unauthenticated).
        let client_id = if let Some(origin) = &flow.origin {
            let domain = std::env::var("DPUMESH_IDENTITY_TRUST_DOMAIN")
                .unwrap_or_else(|_| "linkerd.cluster.local".to_string());
            identity::Id::from_str(&format!(
                "{}.{}.serviceaccount.identity.{}",
                origin.service_account, origin.namespace, domain
            ))
            .ok()
            .map(tls::ClientId)
        } else if flow.workload.is_empty() {
            None
        } else {
            identity::Id::from_str(&flow.workload)
                .ok()
                .map(tls::ClientId)
        };
        Self {
            orig_dst: OrigDstAddr(SocketAddr::V4(flow.dst)),
            client: Remote(ClientAddr(SocketAddr::V4(flow.src))),
            client_id,
        }
    }
}

/// Looks up inbound policy by the selected endpoint and, when available, its
/// Pod workload from discovery. The original Service address remains the
/// outbound routing key; it is not used as the selected Pod's policy address.
pub type DmeshGetPolicy =
    Arc<dyn Fn(OrigDstAddr, Option<DmeshPolicyWorkload>) -> DmeshPolicyFuture + Send + Sync>;

/// A selected Pod's policy workload. Shared-node RPCs additionally retain the
/// verified Service/Pod binding to isolate watches across identity replacement.
#[derive(Clone, Debug)]
pub struct DmeshPolicyWorkload {
    pub workload: Arc<str>,
    pub binding: Option<Arc<str>>,
}

impl From<Arc<str>> for DmeshPolicyWorkload {
    fn from(workload: Arc<str>) -> Self {
        Self {
            workload,
            binding: None,
        }
    }
}

/// A destination's inbound authorization policy, once its pod is known (see
/// [`dst_pods`]).
pub type DmeshPolicyFuture = Pin<Box<dyn Future<Output = DmeshInbound> + Send>>;

/// The inbound role a DMA connection gets from its destination.
pub enum DmeshInbound {
    /// The destination pod's inbound policy.
    Policy(AllowPolicy),
    /// The destination is outside the mesh, which has no inbound policy.
    Unmeshed,
    /// The destination's pod could not be learned: the connection is refused.
    Unknown,
}

/// Builds the inbound role of one connection's HTTP service (access log,
/// request authorization, local rate limit) from its target and the
/// destination's inbound policy; see `linkerd_app_inbound::fused`.
pub type DmeshHttpWrap =
    Arc<dyn Fn(&DmeshTarget, AllowPolicy) -> http::conn_wrap::Wrap + Send + Sync>;

/// The destinations whose inbound policy workload is given instead of the pod
/// [`dst_pods`] discovers: `DMESH_INBOUND_WORKLOADS` names a file with one
/// `<destination IPv4> <policy workload>` pair per line, the workload as the
/// policy controller takes it (`{"ns":"<namespace>","pod":"<pod>"}`). A sidecar
/// asks for the policy of the one pod it runs in; this proxy is the inbound
/// enforcement point of every destination it serves, so it asks per destination.
pub fn inbound_workloads_from_env() -> std::collections::HashMap<std::net::IpAddr, Arc<str>> {
    let mut map = std::collections::HashMap::new();
    let Some(path) = std::env::var_os("DMESH_INBOUND_WORKLOADS") else {
        return map;
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) => {
            warn!(?path, %error, "DMESH_INBOUND_WORKLOADS is unreadable; no destination's workload is overridden");
            return map;
        }
    };
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        match line.split_once(char::is_whitespace) {
            Some((ip, workload)) => match ip.parse::<std::net::IpAddr>() {
                Ok(ip) => {
                    map.insert(ip, Arc::from(workload.trim()));
                }
                Err(error) => warn!(%line, %error, "DMESH_INBOUND_WORKLOADS: bad address"),
            },
            None => warn!(%line, "DMESH_INBOUND_WORKLOADS: expected '<ip> <workload>'"),
        }
    }
    info!(
        destinations = map.len(),
        "dmesh inbound policy workloads loaded"
    );
    map
}

/// Maps a flow's original destination to its destination pod, the workload and
/// port the policy controller keeps the pod's inbound policy under. A client
/// dials a Service (`ClusterIP:port`); its pods serve the Service's
/// `targetPort`, the port of the endpoints the destination service resolves for
/// the Service's name (its profile's logical address), and each endpoint is
/// labelled with its pod's namespace and name. An address without a logical
/// name is a pod IP, whose profile endpoint is a pod and which already carries
/// the pod's port, or an address outside the mesh. An address is watched from
/// the first flow to it; a destination whose pod is not known in time (waited
/// for as briefly as the policy in [`serve`]) or whose lookup failed is
/// unknown. A lookup whose watch has ended is redone by a later flow: at once
/// when it failed, after [`RELOOKUP`] otherwise, so a Service the destination
/// service did not know yet at the first flow is not taken for outside the
/// mesh for good.
pub fn dst_pods<P, R>(profiles: P, resolve: R) -> impl Fn(OrigDstAddr) -> DstPodFuture + Send + Sync
where
    P: profiles::GetProfile<Error = Error>,
    R: Resolve<ConcreteAddr, Endpoint = Metadata, Error = Error>,
{
    let pods = std::sync::Mutex::new(std::collections::HashMap::new());
    move |dst: OrigDstAddr| -> DstPodFuture {
        let mut rx = {
            let mut pods = pods.lock().expect("destination pods");
            let (since, rx) = pods.entry(dst).or_insert_with(|| {
                (
                    std::time::Instant::now(),
                    watch_pod(profiles.clone(), resolve.clone(), dst),
                )
            });
            let ended = rx.has_changed().is_err();
            if ended && (matches!(*rx.borrow(), Lookup::Failed) || since.elapsed() >= RELOOKUP) {
                *since = std::time::Instant::now();
                *rx = watch_pod(profiles.clone(), resolve.clone(), dst);
            }
            rx.clone()
        };
        Box::pin(async move {
            let wait = std::time::Duration::from_millis(500);
            let lookup = match tokio::time::timeout(
                wait,
                rx.wait_for(|lookup| !matches!(lookup, Lookup::Pending)),
            )
            .await
            {
                Ok(Ok(lookup)) => lookup.clone(),
                _ => Lookup::Failed,
            };
            match lookup {
                Lookup::Pod(port, workload) => {
                    DstPod::Pod(OrigDstAddr(SocketAddr::new(dst.ip(), port)), workload)
                }
                Lookup::Unmeshed => DstPod::Unmeshed,
                Lookup::Pending | Lookup::Failed => DstPod::Unknown,
            }
        })
    }
}

/// What the destination service tells about a flow's destination; see
/// [`dst_pods`].
pub enum DstPod {
    /// A pod behind a Service: the address and workload its policy is kept under.
    Pod(OrigDstAddr, Arc<str>),
    /// An address outside the mesh.
    Unmeshed,
    /// Not known in time, or the lookup failed.
    Unknown,
}

type DstPodFuture = Pin<Box<dyn Future<Output = DstPod> + Send>>;

/// How long the answer of an ended lookup is kept; see [`dst_pods`].
const RELOOKUP: std::time::Duration = std::time::Duration::from_secs(5);

/// The state of one destination's lookup; see [`watch_pod`].
#[derive(Clone)]
enum Lookup {
    Pending,
    /// The port and policy workload of one of the Service's endpoints.
    Pod(u16, Arc<str>),
    Unmeshed,
    Failed,
}

/// Watches the port and policy workload of one of `dst`'s endpoints (pods
/// behind one Service share their policy); see [`dst_pods`].
fn watch_pod<P, R>(mut profiles: P, resolve: R, dst: OrigDstAddr) -> watch::Receiver<Lookup>
where
    P: profiles::GetProfile<Error = Error>,
    R: Resolve<ConcreteAddr, Endpoint = Metadata, Error = Error>,
{
    let (tx, rx) = watch::channel(Lookup::Pending);
    tokio::spawn(async move {
        let profile = match profiles
            .get_profile(profiles::LookupAddr(dst.0.into()))
            .await
        {
            Ok(Some(profile)) => profile,
            // The destination service rejects the address.
            Ok(None) => {
                tx.send_replace(Lookup::Unmeshed);
                return;
            }
            Err(_) => {
                tx.send_replace(Lookup::Failed);
                return;
            }
        };
        let Some(profiles::LogicalAddr(service)) = profile.logical_addr() else {
            let pod = profile.endpoint().and_then(|(_, meta)| pod_workload(&meta));
            tx.send_replace(match pod {
                Some(workload) => Lookup::Pod(dst.port(), workload),
                None => Lookup::Unmeshed,
            });
            return;
        };
        let Ok(endpoints) = resolve.resolve(ConcreteAddr(service.clone())).await else {
            tx.send_replace(Lookup::Failed);
            return;
        };
        let mut endpoints = std::pin::pin!(endpoints);
        // The current endpoints, so a removed pod is not kept while others remain.
        let mut pods = std::collections::BTreeMap::new();
        while let Some(Ok(update)) = endpoints.next().await {
            match update {
                Update::Reset(addrs) => {
                    pods.clear();
                    pods.extend(
                        addrs
                            .into_iter()
                            .map(|(addr, meta)| (addr, pod_workload(&meta))),
                    );
                }
                Update::Add(addrs) => {
                    pods.extend(
                        addrs
                            .into_iter()
                            .map(|(addr, meta)| (addr, pod_workload(&meta))),
                    );
                }
                Update::Remove(addrs) => {
                    for addr in &addrs {
                        pods.remove(addr);
                    }
                }
                Update::DoesNotExist => pods.clear(),
            }
            // With no endpoints left the last pod stays: its successor most
            // likely shares its policy.
            if let Some((addr, workload)) = pods.iter().next() {
                debug!(%dst, %service, port = addr.port(), ?workload, "dmesh inbound policy pod");
                tx.send_replace(match workload {
                    Some(workload) => Lookup::Pod(addr.port(), workload.clone()),
                    // A Service whose endpoints are not pods.
                    None => Lookup::Unmeshed,
                });
            }
        }
        if matches!(*tx.borrow(), Lookup::Pending) {
            tx.send_replace(Lookup::Failed);
        }
    });
    rx
}

/// The policy workload of an endpoint's pod, from the `namespace` and `pod`
/// labels the destination service gives it (Kubernetes names need no JSON
/// escaping); `None` for an endpoint that is not a pod.
fn pod_workload(meta: &Metadata) -> Option<Arc<str>> {
    let labels = meta.labels();
    let (ns, pod) = (labels.get("namespace")?, labels.get("pod")?);
    Some(format!(r#"{{"ns":"{ns}","pod":"{pod}"}}"#).into())
}

/// Serve DMA connections through outbound policy and routing/LB, then enforce
/// the selected Pod's inbound policy on each HTTP request before the backend.
/// Source identity is request-local even when endpoints/H2 are shared. Opaque
/// traffic retains its connection-level authorization. `outbound` is an
/// `ArcNewTcp<DmeshTarget, DmeshIo>`; no extra HTTP termination is introduced.
pub async fn serve<N>(
    mut events: mpsc::UnboundedReceiver<DmeshEvent>,
    registrar: Registrar,
    outbound: N,
    get_policy: DmeshGetPolicy,
    http_wrap: DmeshHttpWrap,
    shutdown: impl Future,
) where
    N: NewService<DmeshTarget, Service = svc::BoxTcp<DmeshIo>> + Send + Sync + 'static,
{
    tokio::pin!(shutdown);
    let backend_owner = dmesh_doca::backend::new_owner();
    let mut peers = dmesh_doca::peer::accept(dmesh_doca::backend::current_worker());
    let node_mode = dmesh_doca::node_pool_http::enabled();
    let worker = dmesh_doca::backend::current_worker();
    let mut node_requests =
        if node_mode && std::env::var("DPUMESH_NODE_POOL_FIXTURE").as_deref() != Ok("1") {
            super::node_pool::install(worker, get_policy.clone(), http_wrap.clone());
            Some(dmesh_doca::node_pool::accept(worker))
        } else {
            None
        };
    let _installed = dmesh_doca::node_pool_http::Installed(worker);
    // slot -> published backend address, so ConnClosed can unpublish it.
    let mut backend_slots: std::collections::HashMap<usize, SocketAddr> =
        std::collections::HashMap::new();
    // slot -> the client connection's drain signal, fired to migrate it.
    let mut migrations: std::collections::HashMap<usize, watch::Sender<bool>> =
        std::collections::HashMap::new();
    // slot -> (worker, the client connection's flow statistics).
    let mut flow_stats: std::collections::HashMap<
        usize,
        (usize, Arc<dmesh_doca::flowstats::Counters>),
    > = std::collections::HashMap::new();
    loop {
        let ev = tokio::select! {
            _ = &mut shutdown => return,
            Some(incoming)=async {match &mut node_requests {Some(rx)=>rx.recv().await,None=>std::future::pending().await}}=> {
                super::node_pool::receive(worker,incoming);
                continue;
            },
            Some(peer) = peers.recv() => {
                serve_flow(peer.flow, peer.io, &outbound, &get_policy, &http_wrap).await;
                continue;
            },
            ev = events.recv() => match ev {
                Some(ev) => ev,
                None => return,
            },
        };

        match ev {
            // A backend slot was torn down (its host process died or
            // disconnected): evict its not-yet-taken channel from the
            // registry so the connector refuses instead of handing out a
            // dead channel. Non-backend slots have nothing registered.
            DmeshEvent::ConnClosed(slot) => {
                migrations.remove(&slot);
                if let Some((worker, counters)) = flow_stats.remove(&slot) {
                    dmesh_doca::flowstats::unregister(worker, slot, &counters);
                }
                if let Some(addr) = backend_slots.remove(&slot) {
                    dmesh_doca::backend::unpublish(backend_owner, slot, &addr);
                }
                continue;
            }
            DmeshEvent::ConnMigrate(slot) => {
                if let Some(signal) = migrations.get(&slot) {
                    info!(slot, "dmesh connection migrating; sending GOAWAY");
                    let _ = signal.send(true);
                }
                continue;
            }
            DmeshEvent::ConnError(slot) | DmeshEvent::ConnDraining(slot) => {
                if let Some(addr) = backend_slots.get(&slot) {
                    dmesh_doca::backend::disable(backend_owner, slot, addr);
                }
                continue;
            }
            DmeshEvent::ConnReady(slot, flow) => {
                let peer = SocketAddr::V4(flow.src);
                let (io, handle) = dmesh_io_pair(peer);
                // Register the IO handle so the driver pumps recv segments into
                // it and picks up the stack's writes.
                if registrar
                    .send((slot, flow.key, flow.location, handle))
                    .is_err()
                {
                    warn!("dmesh driver gone; stopping acceptor");
                    return;
                }

                // BACKEND-mode connections are not inbound flows: the host end
                // provides the service at flow.dst, and the outbound connector
                // (DmeshOrTcp) picks this DmeshIo up from the registry instead
                // of dialing TCP. Nothing to serve here.
                if flow.is_backend {
                    let addr = SocketAddr::V4(flow.dst);
                    info!(slot, %addr, "dmesh backend channel ready");
                    backend_slots.insert(slot, addr);
                    dmesh_doca::backend::publish_with_origin_on_worker(
                        backend_owner,
                        slot,
                        flow.location.worker as usize,
                        addr,
                        flow.origin.clone(),
                        io,
                    );
                    continue;
                }

                let target = DmeshTarget::from(&flow);
                if flow.origin.is_some() && target.client_id().is_none() {
                    warn!("verified Pod identity could not be mapped to the configured mesh trust domain");
                    continue;
                }

                // HTTP policy runs at the endpoint selected by outbound routing/LB.
                // Non-HTTP traffic retains its connection authorization gate.
                let (wrap, opaque) = endpoint_policy::wrappers(
                    target.clone(),
                    get_policy.clone(),
                    http_wrap.clone(),
                );
                let span = debug_span!("dmesh", slot, src = %flow.src, orig_dst = %flow.dst);
                let svc = dmesh_doca::origin::sync_destination(SocketAddr::V4(flow.dst), || {
                    dmesh_doca::origin::sync_scope(flow.origin.clone(), || {
                        outbound.new_service(target)
                    })
                });
                let (signal, drain) = watch::channel(false);
                migrations.insert(slot, signal);
                let conn = async move {
                    match svc.oneshot(io).await {
                        Ok(()) => debug!("dmesh connection closed"),
                        Err(error) => debug!(%error, "dmesh connection failed"),
                    }
                };
                let serve = http::conn_drain::scope(
                    drain,
                    dmesh_doca::origin::scope_destination(
                        SocketAddr::V4(flow.dst),
                        dmesh_doca::origin::scope(
                            flow.origin,
                            http::conn_wrap::scope_opaque_authorization(
                                opaque,
                                http::conn_wrap::scope(wrap, conn),
                            ),
                        ),
                    ),
                );
                if http::flow_stats::enabled() {
                    // Count this connection's requests, CPU and backend wait
                    // for the dispatcher's flow placement.
                    let worker = flow.location.worker as usize;
                    let counters: Arc<http::flow_stats::Counters> = Arc::new(Default::default());
                    dmesh_doca::flowstats::register(worker, slot, counters.clone());
                    flow_stats.insert(slot, (worker, counters.clone()));
                    let serve = http::flow_stats::Cpu::new(
                        http::flow_stats::scope(counters.clone(), serve),
                        counters,
                    );
                    tokio::spawn(serve.instrument(span));
                } else {
                    tokio::spawn(serve.instrument(span));
                }
            }
            DmeshEvent::InfraReady => info!("dmesh infrastructure ready"),
            DmeshEvent::Stats {
                elapsed_ms,
                recv_msgs,
                recv_bytes,
                sent_msgs,
                dma_pending,
                dma_dropped,
            } => {
                let secs = elapsed_ms as f64 / 1000.0;
                info!(
                    recv_msgs_per_s = (recv_msgs as f64 / secs) as i64,
                    recv_gbps = format_args!("{:.2}", (recv_bytes as f64 * 8.0) / secs / 1e9),
                    sent_msgs_per_s = (sent_msgs as f64 / secs) as i64,
                    dma_pending,
                    dma_dropped,
                    "dmesh datapath stats"
                )
            }
        }
    }
}

/// A TCP-entrance client connection's task (`dmesh_tcp`), built as `serve`
/// builds a DMA client flow's: the selected endpoint's inbound policy around
/// each request, the connection-level gate for opaque traffic, and the
/// original destination in scope while the outbound stack is made and runs.
/// A TCP connection carries no verified source Pod, as a DMA flow without one.
pub(crate) fn tcp_connection<N>(
    target: DmeshTarget,
    io: tokio::net::TcpStream,
    outbound: &N,
    get_policy: &DmeshGetPolicy,
    http_wrap: &DmeshHttpWrap,
) -> impl Future<Output = ()> + Send + 'static
where
    N: NewService<DmeshTarget, Service = svc::BoxTcp<tokio::net::TcpStream>>,
{
    let OrigDstAddr(dst) = target.orig_dst;
    let (wrap, opaque) =
        endpoint_policy::wrappers(target.clone(), get_policy.clone(), http_wrap.clone());
    let svc = dmesh_doca::origin::sync_destination(dst, || {
        dmesh_doca::origin::sync_scope(None, || outbound.new_service(target))
    });
    let conn = async move {
        match svc.oneshot(io).await {
            Ok(()) => debug!("dmesh tcp connection closed"),
            Err(error) => debug!(%error, "dmesh tcp connection failed"),
        }
    };
    dmesh_doca::origin::scope_destination(
        dst,
        dmesh_doca::origin::scope(
            None,
            http::conn_wrap::scope_opaque_authorization(opaque, http::conn_wrap::scope(wrap, conn)),
        ),
    )
}

async fn serve_flow<N>(
    flow: FlowId,
    io: DmeshIo,
    outbound: &N,
    get_policy: &DmeshGetPolicy,
    http_wrap: &DmeshHttpWrap,
) where
    N: NewService<DmeshTarget, Service = svc::BoxTcp<DmeshIo>> + Send + Sync + 'static,
{
    let target = DmeshTarget::from(&flow);
    if flow.origin.is_some() && target.client_id().is_none() {
        warn!("verified Pod identity could not be mapped to the configured mesh trust domain");
        return;
    }
    let (wrap, opaque) =
        endpoint_policy::wrappers(target.clone(), get_policy.clone(), http_wrap.clone());
    let span = debug_span!("dmesh", src = %flow.src, orig_dst = %flow.dst);
    let svc = dmesh_doca::origin::sync_scope(flow.origin.clone(), || outbound.new_service(target));
    let conn = async move {
        match svc.oneshot(io).await {
            Ok(()) => debug!("dmesh connection closed"),
            Err(error) => debug!(%error, "dmesh connection failed"),
        }
    };
    tokio::spawn(
        dmesh_doca::origin::scope(
            flow.origin,
            http::conn_wrap::scope_opaque_authorization(opaque, http::conn_wrap::scope(wrap, conn)),
        )
        .instrument(span),
    );
}
