//! Feeds connections received over the DPU DMA path into the outbound stack.
//!
//! This is the DMA analogue of `serve::serve`: instead of a TCP listener it
//! consumes the driver's [`DmeshEvent`]s. For each flow it builds a
//! [`DmeshTarget`] (carrying the original destination, the routing key normally
//! recovered via `SO_ORIGINAL_DST`) and a [`DmeshIo`], and drives the outbound
//! stack over them on a task of its own. The stack applies protocol detection,
//! discovery, load balancing and mTLS exactly as for an intercepted TCP
//! connection. The inbound policy of the Pod it selects is enforced before the
//! backend: [`destination_policy`] finds it and [`endpoint_policy`] applies it.

use dmesh_doca::{
    backend, dmesh_io_pair, flowstats, node_pool, node_pool_http, origin, peer, DmeshEvent,
    DmeshIo, FlowId, Registrar,
};
use linkerd_app_core::{
    drain, identity,
    proxy::http::{conn_drain, conn_wrap, flow_stats},
    svc::{self, NewService, Param, ServiceExt},
    tls,
    transport::addrs::{AddrPair, ClientAddr, OrigDstAddr, Remote, ServerAddr},
    Conditional, Error,
};
use linkerd_app_inbound::policy::AllowPolicy;
use std::{collections::HashMap, future::Future, net::SocketAddr, ops::ControlFlow, sync::Arc};
use tokio::sync::{mpsc, watch};
use tracing::{debug, debug_span, info, warn, Instrument};

mod destination_policy;
mod endpoint_policy;

pub use self::destination_policy::{
    destination_policies, DmeshGetPolicy, DmeshInbound, DmeshPolicyWorkload, PolicyStore,
};

/// Counts each DMA client connection's retired instructions with its poll
/// time; `read` returns the calling thread's instruction count.
pub fn count_flow_instructions(read: fn() -> u64) {
    flow_stats::set_instruction_reader(read);
}

// === DmeshTarget ===

/// Server-side target for a DMA-received connection. Mirrors the `Param` impls
/// of `linkerd_proxy_transport::orig_dst::Addrs` that the outbound stack reads.
/// The DMA path has no mTLS handshake, so the target also carries the source
/// identity, which it presents to authorization as an established peer's.
#[derive(Clone, Debug)]
pub struct DmeshTarget {
    orig_dst: OrigDstAddr,
    client: Remote<ClientAddr>,
    /// The source workload attested at DMA ingress, or `None` for an
    /// unauthenticated (plaintext-equivalent) flow.
    client_id: Option<tls::ClientId>,
}

/// The mesh identity of a Pod's ServiceAccount.
fn service_account_id(service_account: &str, namespace: &str) -> Result<identity::Id, Error> {
    let domain = std::env::var("DPUMESH_IDENTITY_TRUST_DOMAIN")
        .unwrap_or_else(|_| "linkerd.cluster.local".into());
    let id = format!("{service_account}.{namespace}.serviceaccount.identity.{domain}").parse()?;
    Ok(id)
}

impl DmeshTarget {
    pub(crate) fn from_node(rpc: &node_pool_http::Verified) -> Result<Self, Error> {
        let source = &rpc.source;
        let id = service_account_id(&source.service_account, &source.namespace)?;
        Ok(Self {
            orig_dst: OrigDstAddr(rpc.binding.registration.address),
            client: Remote(ClientAddr(SocketAddr::new(source.ip, 0))),
            client_id: Some(tls::ClientId(id)),
        })
    }
}

impl From<&FlowId> for DmeshTarget {
    fn from(flow: &FlowId) -> Self {
        // A verified origin decides; without one, the workload named with the
        // flow. One that is no mesh identity leaves the flow unauthenticated.
        let id = match &flow.origin {
            Some(origin) => service_account_id(&origin.service_account, &origin.namespace).ok(),
            None => flow.workload.parse().ok(),
        };
        Self {
            orig_dst: OrigDstAddr(SocketAddr::V4(flow.dst)),
            client: Remote(ClientAddr(SocketAddr::V4(flow.src))),
            client_id: id.map(tls::ClientId),
        }
    }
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

/// With a source identity the flow reads as an established mesh peer (attested
/// in this process, without a handshake); without one it is `NoClientHello`, so
/// identity-gated policies deny it as they would a plaintext connection.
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

// === Acceptor ===

/// Builds the inbound role of one connection's HTTP service (access log,
/// request authorization, local rate limit) from its target and the
/// destination's inbound policy; see `linkerd_app_inbound::fused`.
pub type DmeshHttpWrap = Arc<dyn Fn(&DmeshTarget, AllowPolicy) -> conn_wrap::Wrap + Send + Sync>;

type OutboundStack = svc::ArcNewTcp<DmeshTarget, DmeshIo>;

/// What a worker serves its DMA connections with.
#[derive(Clone)]
pub struct Acceptor {
    /// Makes the worker's own outbound stack, with its own pools and caches.
    pub new_outbound: Arc<dyn Fn() -> OutboundStack + Send + Sync>,
    pub get_policy: DmeshGetPolicy,
    pub http_wrap: DmeshHttpWrap,
    pub drain: drain::Watch,
}

impl Acceptor {
    /// Serves one worker's flows until its driver ends or the proxy shuts down.
    ///
    /// Outbound policy, routing and load balancing select a Pod; that Pod's
    /// inbound policy is then enforced on each HTTP request before the backend.
    /// The source identity is request-local even when endpoints and their HTTP/2
    /// connections are shared. Opaque traffic is authorized per connection.
    pub fn serve(
        self,
        worker: usize,
        events: mpsc::UnboundedReceiver<DmeshEvent>,
        registrar: Registrar,
    ) -> impl Future<Output = ()> + Send {
        let shutdown = self.drain.signaled();
        backend::on_worker(worker, async move {
            // Made after entering the worker's runtime; its caches are local.
            let connections = Connections {
                outbound: (self.new_outbound)(),
                get_policy: self.get_policy,
                http_wrap: self.http_wrap,
                registrar,
                backend_owner: backend::new_owner(),
                backends: HashMap::new(),
                migrations: HashMap::new(),
                flow_stats: HashMap::new(),
            };
            connections.serve(events, shutdown).await
        })
    }
}

/// Waits forever when the worker serves no node RPCs.
async fn next_node_rpc(
    rpcs: &mut Option<mpsc::UnboundedReceiver<node_pool::Incoming>>,
) -> Option<node_pool::Incoming> {
    match rpcs {
        Some(rpcs) => rpcs.recv().await,
        None => std::future::pending().await,
    }
}

/// One worker's connections, by the driver's slot number.
struct Connections {
    outbound: OutboundStack,
    get_policy: DmeshGetPolicy,
    http_wrap: DmeshHttpWrap,
    /// Binds a slot's IO handle back to the driver.
    registrar: Registrar,
    /// Names this worker's entries in the backend registry.
    backend_owner: usize,
    /// The address each backend slot is published under.
    backends: HashMap<usize, SocketAddr>,
    /// Drains a client connection so that it moves to another worker.
    migrations: HashMap<usize, watch::Sender<bool>>,
    /// The worker a client connection's statistics are registered under.
    flow_stats: HashMap<usize, (usize, Arc<flowstats::Counters>)>,
}

impl Connections {
    async fn serve(
        mut self,
        mut events: mpsc::UnboundedReceiver<DmeshEvent>,
        shutdown: impl Future,
    ) {
        tokio::pin!(shutdown);
        let worker = backend::current_worker();
        let mut peers = peer::accept(worker);
        let mut node_rpcs = node_pool_http::enabled().then(|| {
            super::node_pool::install(worker, self.get_policy.clone(), self.http_wrap.clone());
            node_pool::accept(worker)
        });
        let _installed = node_pool_http::Installed(worker);
        loop {
            tokio::select! {
                _ = &mut shutdown => return,
                Some(rpc) = next_node_rpc(&mut node_rpcs) => super::node_pool::receive(worker, rpc),
                Some(peer) = peers.recv() => self.accept_peer(peer.flow, peer.io),
                event = events.recv() => {
                    let Some(event) = event else { return };
                    if self.handle(event).is_break() {
                        return;
                    }
                }
            }
        }
    }

    /// Breaks when the driver is gone.
    fn handle(&mut self, event: DmeshEvent) -> ControlFlow<()> {
        match event {
            DmeshEvent::ConnReady(slot, flow) => return self.accept(slot, flow),
            DmeshEvent::ConnClosed(slot) => self.forget(slot),
            DmeshEvent::ConnMigrate(slot) => {
                if let Some(drain) = self.migrations.get(&slot) {
                    info!(slot, "dmesh connection migrating; sending GOAWAY");
                    let _ = drain.send(true);
                }
            }
            DmeshEvent::ConnDraining(slot) => {
                if let Some(address) = self.backends.get(&slot) {
                    backend::disable(self.backend_owner, slot, address);
                }
            }
            DmeshEvent::WorkerReady => info!("dmesh worker ready"),
            DmeshEvent::Stats {
                elapsed,
                copies,
                bytes,
            } => {
                let seconds = elapsed.as_secs_f64();
                info!(
                    copies_per_s = (copies as f64 / seconds) as u64,
                    gbps = format_args!("{:.2}", bytes as f64 * 8.0 / seconds / 1e9),
                    "dmesh received from the host"
                )
            }
        }
        ControlFlow::Continue(())
    }

    fn accept(&mut self, slot: usize, flow: FlowId) -> ControlFlow<()> {
        // The driver pumps received segments into the handle and picks the
        // stack's writes up from it.
        let (io, handle) = dmesh_io_pair(SocketAddr::V4(flow.src));
        if self.registrar.send((slot, flow.key, handle)).is_err() {
            warn!("dmesh driver gone; stopping acceptor");
            return ControlFlow::Break(());
        }
        if flow.is_backend {
            self.publish_backend(slot, flow, io);
        } else {
            self.accept_client(slot, flow, io);
        }
        ControlFlow::Continue(())
    }

    /// The host end provides the service at `flow.dst`: the outbound connector
    /// takes this connection from the registry instead of dialing TCP.
    fn publish_backend(&mut self, slot: usize, flow: FlowId, io: DmeshIo) {
        let address = SocketAddr::V4(flow.dst);
        info!(slot, addr = %address, "dmesh backend channel ready");
        self.backends.insert(slot, address);
        backend::publish(
            self.backend_owner,
            slot,
            flow.worker,
            address,
            flow.origin,
            io,
        );
    }

    fn accept_client(&mut self, slot: usize, flow: FlowId, io: DmeshIo) {
        let dst = SocketAddr::V4(flow.dst);
        let Some(connection) = origin::sync_destination(dst, || self.connection(&flow, io)) else {
            return;
        };
        let (migrate, drain) = watch::channel(false);
        self.migrations.insert(slot, migrate);
        let connection = conn_drain::scope(drain, origin::scope_destination(dst, connection));

        let span = debug_span!("dmesh", slot, src = %flow.src, orig_dst = %flow.dst);
        if !flow_stats::enabled() {
            tokio::spawn(connection.instrument(span));
            return;
        }
        // The dispatcher places flows by each connection's requests, CPU and
        // backend wait.
        let worker = flow.worker;
        let counters: Arc<flowstats::Counters> = Default::default();
        flowstats::register(worker, slot, counters.clone());
        self.flow_stats.insert(slot, (worker, counters.clone()));
        let connection = flow_stats::scope(counters.clone(), connection);
        tokio::spawn(flow_stats::Cpu::new(connection, counters).instrument(span));
    }

    /// Serves a flow another node's DPU sent over RDMA.
    fn accept_peer(&self, flow: FlowId, io: DmeshIo) {
        if let Some(connection) = self.connection(&flow, io) {
            let span = debug_span!("dmesh", src = %flow.src, orig_dst = %flow.dst);
            tokio::spawn(connection.instrument(span));
        }
    }

    /// Runs one flow through the outbound stack under its own identity and
    /// policies. `None` refuses it: its verified Pod has no mesh identity.
    fn connection(
        &self,
        flow: &FlowId,
        io: DmeshIo,
    ) -> Option<impl Future<Output = ()> + Send + 'static> {
        let target = DmeshTarget::from(flow);
        if flow.origin.is_some() && target.client_id.is_none() {
            warn!("verified Pod identity could not be mapped to the configured mesh trust domain");
            return None;
        }
        let (wrap, authorize_opaque) = endpoint_policy::wrappers(
            target.clone(),
            self.get_policy.clone(),
            self.http_wrap.clone(),
        );
        let service = origin::sync_scope(flow.origin.clone(), || self.outbound.new_service(target));
        let connection = async move {
            match service.oneshot(io).await {
                Ok(()) => debug!("dmesh connection closed"),
                Err(error) => debug!(%error, "dmesh connection failed"),
            }
        };
        let connection = conn_wrap::scope(wrap, connection);
        let connection = conn_wrap::scope_opaque_authorization(authorize_opaque, connection);
        Some(origin::scope(flow.origin.clone(), connection))
    }

    /// The slot was torn down (its host process disconnected or died). A backend
    /// connection nobody took yet leaves the registry, so the connector refuses
    /// instead of handing out a dead one.
    fn forget(&mut self, slot: usize) {
        self.migrations.remove(&slot);
        if let Some((worker, counters)) = self.flow_stats.remove(&slot) {
            flowstats::unregister(worker, slot, &counters);
        }
        if let Some(address) = self.backends.remove(&slot) {
            backend::unpublish(self.backend_owner, slot, &address);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client_id(workload: &str, origin: Option<dmesh_doca::PeerOrigin>) -> Option<String> {
        let flow = FlowId {
            key: Default::default(),
            worker: 0,
            src: "10.1.0.9:1234".parse().unwrap(),
            dst: "10.96.0.1:80".parse().unwrap(),
            workload: workload.into(),
            origin,
            is_backend: false,
        };
        DmeshTarget::from(&flow).client_id.map(|id| id.to_string())
    }

    #[test]
    fn verified_origin_decides_the_source_identity() {
        let claimed = "claimed.ns.serviceaccount.identity.linkerd.cluster.local";
        assert_eq!(client_id(claimed, None).as_deref(), Some(claimed));
        assert_eq!(client_id("", None), None);
        assert_eq!(client_id("not an identity", None), None);

        let origin = |service_account: &str| dmesh_doca::PeerOrigin {
            session_id: 1,
            session_epoch: 2,
            generation: 3,
            channel_slot: 4,
            pod_uid: "uid".into(),
            namespace: "ns".into(),
            service_account: service_account.into(),
            service: "service".into(),
        };
        assert_eq!(
            client_id(claimed, Some(origin("verified"))).as_deref(),
            Some("verified.ns.serviceaccount.identity.linkerd.cluster.local")
        );
        // A verified Pod without a mesh identity does not fall back to the claim.
        assert_eq!(client_id(claimed, Some(origin("bad name"))), None);
    }
}
