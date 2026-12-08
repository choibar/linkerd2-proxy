//! Configures and executes the proxy

#![deny(rust_2018_idioms, clippy::disallowed_methods, clippy::disallowed_types)]
#![allow(opaque_hidden_inferred_bound)]
#![forbid(unsafe_code)]

#[cfg(feature = "doca")]
pub mod dmesh;
#[cfg(feature = "doca")]
pub mod dmesh_tcp;
pub mod dst;
pub mod env;
pub mod identity;
#[cfg(feature = "doca")]
mod node_pool;
pub mod policy;
pub mod spire;
pub mod tap;
pub mod trace_collector;

pub use self::metrics::Metrics;
use futures::{future, Future, FutureExt};
use linkerd_app_admin as admin;
use linkerd_app_core::{
    config::ServerConfig,
    control::{ControlAddr, Metrics as ControlMetrics},
    dns, drain,
    metrics::{legacy::FmtMetrics, prom},
    serve,
    svc::{self, Param},
    tls_info,
    transport::{addrs::*, listen::Bind},
    Error, ProxyRuntime,
};
pub use linkerd_app_core::{metrics, trace, transport::BindTcp, BUILD_INFO};
use linkerd_app_gateway as gateway;
use linkerd_app_inbound::{self as inbound, Inbound};
use linkerd_app_outbound::{self as outbound, Outbound};
pub use linkerd_workers::Workers;
use std::pin::Pin;
use tokio::{
    sync::mpsc,
    time::{self, Duration},
};
use tracing::{debug, error, info, info_span, Instrument};

/// Spawns a sidecar proxy.
///
/// The proxy binds two listeners:
///
/// - a private socket (TCP or UNIX) for outbound requests to other instances;
/// - and a public socket (TCP and optionally TLS) for inbound requests from other
///   instances.
///
/// The public listener forwards requests to a local socket (TCP or UNIX).
///
/// The private listener routes requests to service-discovery-aware load-balancer.
///
#[derive(Clone, Debug)]
pub struct Config {
    pub outbound: outbound::Config,
    pub inbound: inbound::Config,
    pub gateway: gateway::Config,

    pub dns: dns::Config,
    pub identity: identity::Config,
    pub dst: dst::Config,
    pub policy: policy::Config,
    pub admin: admin::Config,
    pub tap: tap::Config,
    pub trace_collector: trace_collector::Config,

    /// Ownership of sharded datapath metrics, coupled to tracing's scope.
    pub worker_scope: metrics::WorkerScope,

    /// Grace period for graceful shutdowns.
    ///
    /// If the proxy does not shut down gracefully within this timeout, it will
    /// terminate forcefully, closing any remaining connections.
    pub shutdown_grace_period: time::Duration,
}

pub struct App {
    admin: admin::Task,
    drain: drain::Signal,
    dst: ControlAddr,
    identity: identity::Identity,
    inbound_addr: Local<ServerAddr>,
    trace_collector: trace_collector::TraceCollector,
    outbound_addr: Local<ServerAddr>,
    outbound_addr_additional: Option<Local<ServerAddr>>,
    start_proxy: Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>>,
    tap: tap::Tap,
    #[cfg(feature = "doca")]
    dmesh_outbound: std::sync::Arc<
        dyn Fn() -> svc::ArcNewTcp<dmesh::DmeshTarget, dmesh_doca::DmeshIo> + Send + Sync,
    >,
    #[cfg(feature = "doca")]
    dmesh_tcp_outbound: std::sync::Arc<
        dyn Fn() -> svc::ArcNewTcp<dmesh::DmeshTarget, tokio::net::TcpStream> + Send + Sync,
    >,
    #[cfg(feature = "doca")]
    dmesh_tcp_server: ServerConfig,
    #[cfg(feature = "doca")]
    dmesh_policies: dmesh::DmeshGetPolicy,
    #[cfg(feature = "doca")]
    dmesh_http_wrap: dmesh::DmeshHttpWrap,
    #[cfg(feature = "doca")]
    dmesh_drain: drain::Watch,
}

// === impl Config ===

impl Config {
    pub fn try_from_env() -> Result<Self, env::EnvError> {
        env::Env.try_config()
    }

    pub fn with_worker_scope(mut self, scope: metrics::WorkerScope) -> Self {
        self.worker_scope = scope;
        self
    }

    /// Build an application.
    ///
    /// It is currently required that this be run on a Tokio runtime, since some
    /// services are created eagerly and must spawn tasks to do so.
    pub async fn build<BIn, BOut, BAdmin>(
        self,
        bind_in: BIn,
        bind_out: BOut,
        bind_admin: BAdmin,
        shutdown_tx: mpsc::UnboundedSender<()>,
        log_level: trace::Handle,
        mut registry: prom::Registry,
    ) -> Result<App, Error>
    where
        BIn: Bind<ServerConfig, BoundAddrs = Local<ServerAddr>> + 'static,
        BIn::Addrs: Param<Remote<ClientAddr>>
            + Param<Local<ServerAddr>>
            + Param<OrigDstAddr>
            + Param<AddrPair>,
        BOut: Bind<ServerConfig, BoundAddrs = DualLocal<ServerAddr>> + 'static,
        BOut::Addrs: Param<Remote<ClientAddr>>
            + Param<Local<ServerAddr>>
            + Param<OrigDstAddr>
            + Param<AddrPair>,
        BAdmin: Bind<ServerConfig, BoundAddrs = Local<ServerAddr>> + Clone + 'static,
        BAdmin::Addrs: Param<Remote<ClientAddr>> + Param<Local<ServerAddr>> + Param<AddrPair>,
    {
        let worker_metrics = self.worker_scope == metrics::WorkerScope::Private;
        let worker_reports = metrics::legacy::Aggregate::default();
        #[cfg(feature = "doca")]
        if std::env::var("DPUMESH_PEER_POOL").as_deref() == Ok("node-h2") {
            admin::Readiness::set_transport_check(dmesh_doca::node_pool::transport_ready);
        }
        let Config {
            admin,
            dns,
            dst,
            policy,
            identity,
            inbound,
            trace_collector,
            outbound,
            gateway,
            tap,
            ..
        } = self;
        debug!("Building app");
        let (metrics, report) = Metrics::new(admin.metrics_retain_idle);

        debug!("Building DNS client");
        let dns = dns.build(registry.sub_registry_with_prefix("control_dns"));

        // Ensure that we've obtained a valid identity before binding any servers.
        debug!("Building Identity client");
        let identity = {
            let id_metrics = identity::IdentityMetrics::register(
                registry.sub_registry_with_prefix("control_identity"),
            );

            info_span!("identity").in_scope(|| {
                identity.build(
                    dns.resolver("identity"),
                    metrics.control.clone(),
                    id_metrics,
                )
            })?
        };

        let (drain_tx, drain_rx) = drain::channel();

        debug!(config = ?tap, "Building Tap server");
        let tap = {
            let bind = bind_admin.clone();
            info_span!("tap")
                .in_scope(|| tap.build(bind, identity.receiver().server(), drain_rx.clone()))?
        };

        debug!("Building Destination client");
        let dst = {
            let control_metrics =
                ControlMetrics::register(registry.sub_registry_with_prefix("control_destination"));
            let metrics = metrics.control.clone();
            let dns = dns.resolver("destination");
            info_span!("dst").in_scope(|| {
                dst.build(
                    dns,
                    metrics,
                    control_metrics,
                    identity.receiver().new_client(),
                )
            })
        }?;

        debug!("Building Policy client");
        let export_hostname_labels = policy.export_hostname_labels;
        let policies = {
            let control_metrics =
                ControlMetrics::register(registry.sub_registry_with_prefix("control_policy"));
            let dns = dns.resolver("policy");
            let metrics = metrics.control.clone();
            info_span!("policy").in_scope(|| {
                policy.build(
                    dns,
                    metrics,
                    control_metrics,
                    identity.receiver().new_client(),
                )
            })
        }?;

        debug!(config = ?trace_collector, "Building trace collector");
        let trace_collector = {
            let control_metrics = if let Some(prefix) = trace_collector.metrics_prefix() {
                ControlMetrics::register(registry.sub_registry_with_prefix(prefix))
            } else {
                ControlMetrics::register(&mut prom::Registry::default())
            };
            let identity = identity.receiver().new_client();
            let dns = dns.resolver("trace_collector");
            let client_metrics = metrics.control.clone();
            let otel_metrics = metrics.opentelemetry;
            info_span!("tracing").in_scope(|| {
                trace_collector.build(identity, dns, otel_metrics, control_metrics, client_metrics)
            })
        }?;

        let runtime = ProxyRuntime {
            identity: identity.receiver(),
            metrics: metrics.proxy,
            tap: tap.registry(),
            span_sink: trace_collector.span_sink(),
            drain: drain_rx.clone(),
        };
        let inbound = Inbound::new(
            inbound,
            runtime.clone(),
            registry.sub_registry_with_prefix("inbound"),
        );
        let outbound = Outbound::new(
            outbound,
            runtime,
            registry.sub_registry_with_prefix("outbound"),
        );

        let inbound_policies = inbound.build_policies(
            policies.workload.clone(),
            policies.client.clone(),
            policies.backoff,
            policies.limits,
        );

        // An inbound policy store for a destination's workload: this proxy is
        // the inbound enforcement point of every destination its DMA path
        // serves (see `dmesh::dst_pods`).
        #[cfg(feature = "doca")]
        let dmesh_workload_policies: std::sync::Arc<
            dyn Fn(
                    std::sync::Arc<str>,
                ) -> std::sync::Arc<dyn inbound::policy::GetPolicy + Send + Sync>
                + Send
                + Sync,
        > = {
            let inbound = inbound.clone();
            let client = policies.client.clone();
            let backoff = policies.backoff;
            let limits = policies.limits;
            std::sync::Arc::new(move |workload| {
                if dmesh_doca::node_pool_http::enabled() {
                    std::sync::Arc::new(inbound.build_node_policies(
                        workload,
                        client.clone(),
                        backoff,
                        limits,
                    ))
                } else {
                    std::sync::Arc::new(inbound.build_policies(
                        workload,
                        client.clone(),
                        backoff,
                        limits,
                    ))
                }
            })
        };

        let outbound_policies = outbound.build_policies(
            policies.workload.clone(),
            policies.client.clone(),
            policies.backoff,
            policies.limits,
            export_hostname_labels,
        );

        let gateway = gateway::Gateway::new(gateway, inbound.clone(), outbound.clone()).stack(
            dst.resolve.clone(),
            dst.profiles.clone(),
            outbound_policies.clone(),
        );

        // Bind the proxy sockets eagerly (so they're reserved and known) but defer building the
        // stacks until the proxy starts running.
        let (inbound_addr, inbound_listen) = bind_in
            .bind(&inbound.config().proxy.server)
            .expect("Failed to bind inbound listener");
        let inbound_metrics = inbound.metrics();
        let inbound = inbound.mk(
            inbound_addr,
            inbound_policies.clone(),
            dst.profiles.clone(),
            gateway.into_inner(),
        );

        let ((outbound_addr, outbound_addr_additional), outbound_listen) = bind_out
            .bind(&outbound.config().proxy.server)
            .expect("Failed to bind outbound listener");
        let outbound_metrics = outbound.metrics();
        // Second outbound instantiation over I = DmeshIo, fed by the DMA path.
        // `mk` consumes `self`, so clone the (cloneable) Outbound and policies.
        #[cfg(feature = "doca")]
        let dmesh_outbound: std::sync::Arc<
            dyn Fn() -> svc::ArcNewTcp<dmesh::DmeshTarget, dmesh_doca::DmeshIo> + Send + Sync,
        > = {
            let out = outbound.clone();
            let profiles = dst.profiles.clone();
            let policies = outbound_policies.clone();
            let resolve = dst.resolve.clone();
            let reports = worker_reports.clone();
            let retain_idle = admin.metrics_retain_idle;
            // Pools/connectors capture this stack's logical worker. Sharing
            // stacks would merge workers again even on a multi-thread runtime.
            std::sync::Arc::new(move || {
                let out = if worker_metrics {
                    // Construct fresh legacy stores AND Prometheus families;
                    // cloning the existing metrics would retain shared locks.
                    out.clone().with_worker_metrics(retain_idle, &reports)
                } else {
                    out.clone()
                };
                out.mk(profiles.clone(), policies.clone(), resolve.clone())
            })
        };
        // The same stack over the TCP entrance's connections (`dmesh_tcp`), one
        // per worker like the DMA one, and the outbound listener's socket
        // settings for the entrance's listener.
        #[cfg(feature = "doca")]
        let dmesh_tcp_outbound: std::sync::Arc<
            dyn Fn() -> svc::ArcNewTcp<dmesh::DmeshTarget, tokio::net::TcpStream> + Send + Sync,
        > = {
            let out = outbound.clone();
            let profiles = dst.profiles.clone();
            let policies = outbound_policies.clone();
            let resolve = dst.resolve.clone();
            let reports = worker_reports.clone();
            let retain_idle = admin.metrics_retain_idle;
            std::sync::Arc::new(move || {
                let out = if worker_metrics {
                    out.clone().with_worker_metrics(retain_idle, &reports)
                } else {
                    out.clone()
                };
                out.mk(profiles.clone(), policies.clone(), resolve.clone())
            })
        };
        #[cfg(feature = "doca")]
        let dmesh_tcp_server = outbound.config().proxy.server.clone();
        let outbound = outbound.mk(dst.profiles.clone(), outbound_policies, dst.resolve.clone());

        // Inbound authorization lookup for the fused dmesh authz gate: a closure
        // over the inbound policy client so `dmesh::serve` can enforce the
        // selected destination's AuthorizationPolicy per HTTP request.
        #[cfg(feature = "doca")]
        let dmesh_policies: dmesh::DmeshGetPolicy = {
            let own = inbound_policies.clone();
            let workloads = dmesh::inbound_workloads_from_env();
            // The policy controller keeps a pod's policy under the pod's
            // workload and port, not under the Service a flow dialed.
            let pods = dmesh::dst_pods(dst.profiles.clone(), dst.resolve.clone());
            // Per destination, the store of its current workload: a rollout
            // replaces it, so the old pod's policy watches end with it.
            let stores = std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::<
                (OrigDstAddr, Option<std::sync::Arc<str>>),
                (
                    std::sync::Arc<str>,
                    std::sync::Arc<dyn inbound::policy::GetPolicy + Send + Sync>,
                ),
            >::new()));
            std::sync::Arc::new(
                move |dst: OrigDstAddr,
                      selected_workload: Option<dmesh::DmeshPolicyWorkload>|
                      -> dmesh::DmeshPolicyFuture {
                    // An entry in DMESH_INBOUND_WORKLOADS wins over the discovered pod.
                    // Signed node bindings must always use the verified Pod workload.
                    // Environment overrides remain available for ordinary DMA paths.
                    let binding = selected_workload.as_ref().and_then(|w| w.binding.clone());
                    let listed = if binding.is_some() {
                        None
                    } else {
                        workloads.get(&dst.ip()).cloned()
                    };
                    // An endpoint chosen by routing/LB already identifies the exact
                    // Pod and endpoint port. Never resolve the Service a second time.
                    let pod = selected_workload
                        .map(|selected| dmesh::DstPod::Pod(dst, selected.workload));
                    let lookup = if pod.is_none() { Some(pods(dst)) } else { None };
                    let (own, stores, new_store) =
                        (own.clone(), stores.clone(), dmesh_workload_policies.clone());
                    Box::pin(async move {
                        let resolved = match pod {
                            Some(pod) => pod,
                            None => lookup.expect("destination lookup").await,
                        };
                        let (pod, discovered) = match resolved {
                            dmesh::DstPod::Pod(pod, workload) => (pod, Some(workload)),
                            dmesh::DstPod::Unmeshed if listed.is_none() => {
                                return dmesh::DmeshInbound::Unmeshed
                            }
                            dmesh::DstPod::Unknown if listed.is_none() => {
                                return dmesh::DmeshInbound::Unknown
                            }
                            dmesh::DstPod::Unmeshed | dmesh::DstPod::Unknown => (dst, None),
                        };
                        let Some(workload) = listed.or(discovered) else {
                            return dmesh::DmeshInbound::Policy(
                                inbound::policy::GetPolicy::get_policy(&own, dst),
                            );
                        };
                        let store = {
                            let mut stores = stores.lock().expect("policy stores");
                            let key = (dst, binding);
                            match stores.get(&key) {
                                Some((current, store)) if *current == workload => store.clone(),
                                _ => {
                                    // Bound watches retained by shared-node routing stacks.
                                    if key.1.is_some() && stores.len() >= 128 {
                                        if let Some(old) =
                                            stores.keys().find(|k| k.1.is_some()).cloned()
                                        {
                                            stores.remove(&old);
                                        }
                                    }
                                    tracing::info!(policy_dst=%pod,service_binding=?key.1,policy_workload=%workload,"dmesh inbound policy watch");
                                    let store = new_store(workload.clone());
                                    stores.insert(key, (workload, store.clone()));
                                    store
                                }
                            }
                        };
                        dmesh::DmeshInbound::Policy(inbound::policy::GetPolicy::get_policy(
                            &store, pod,
                        ))
                    })
                },
            )
        };

        // The inbound role of each selected endpoint's HTTP service.
        #[cfg(feature = "doca")]
        let dmesh_http_wrap: dmesh::DmeshHttpWrap = {
            let metrics = inbound_metrics.http_authz.clone();
            std::sync::Arc::new(move |target, policy| {
                inbound::fused::http_wrap(target.clone(), policy, metrics.clone())
            })
        };

        // Keep a drain subscriber for the dmesh acceptor (spawned post-build).
        #[cfg(feature = "doca")]
        let dmesh_drain = drain_rx.clone();

        // Build a task that initializes and runs the proxy stacks.
        let start_proxy = {
            let drain_rx = drain_rx.clone();
            let identity_ready = identity.ready();

            Box::pin(async move {
                Self::await_identity(identity_ready).await;

                tokio::spawn(
                    serve::serve(outbound_listen, outbound, drain_rx.clone().signaled())
                        .instrument(info_span!("outbound").or_current()),
                );

                tokio::spawn(
                    serve::serve(inbound_listen, inbound, drain_rx.signaled())
                        .instrument(info_span!("inbound").or_current()),
                );
            })
        };

        if let Err(error) = metrics::process::register(registry.sub_registry_with_prefix("process"))
        {
            error!(%error, "Failed to register process metrics");
        }
        registry.register("proxy_build_info", "Proxy build info", BUILD_INFO.metric());
        registry.register("rustls_info", "Proxy TLS info", tls_info::metric());

        let admin = {
            let identity = identity.receiver().server();
            let metrics = inbound_metrics.clone();
            let report = inbound_metrics
                .and_report(outbound_metrics)
                .and_report(report)
                // The prom registry reports an "# EOF" at the end of its export, so
                // it should be emitted last.
                .and_report(prom::Report::from(registry));
            let report = worker_reports.with_primary(report, worker_metrics);
            info_span!("admin").in_scope(move || {
                admin.build(
                    bind_admin,
                    inbound_policies,
                    identity,
                    report,
                    metrics,
                    log_level,
                    drain_rx,
                    shutdown_tx,
                )
            })?
        };

        Ok(App {
            admin,
            dst: dst.addr,
            drain: drain_tx,
            identity,
            inbound_addr,
            trace_collector,
            outbound_addr,
            outbound_addr_additional,
            start_proxy,
            tap,
            #[cfg(feature = "doca")]
            dmesh_outbound,
            #[cfg(feature = "doca")]
            dmesh_tcp_outbound,
            #[cfg(feature = "doca")]
            dmesh_tcp_server,
            #[cfg(feature = "doca")]
            dmesh_policies,
            #[cfg(feature = "doca")]
            dmesh_http_wrap,
            #[cfg(feature = "doca")]
            dmesh_drain,
        })
    }

    /// Waits for the proxy's identity to be certified.
    ///
    /// If this does not complete in a timely fashion, warnings are logged every 15s
    async fn await_identity(mut fut: Pin<Box<dyn Future<Output = ()> + Send + 'static>>) {
        const TIMEOUT: time::Duration = time::Duration::from_secs(15);
        loop {
            tokio::select! {
                _ = (&mut fut) => return,
                _ = time::sleep(TIMEOUT) => {
                    tracing::warn!("Waiting for identity to be initialized...");
                }
            }
        }
    }
}

// === impl App ===

impl App {
    pub fn admin_addr(&self) -> Local<ServerAddr> {
        self.admin.listen_addr
    }

    /// Spawn the DMA (dmesh) acceptor: DMA-received connections are driven
    /// through the outbound stack. `events` is the driver's event stream and
    /// `registrar` binds per-connection IO handles back to the driver.
    #[cfg(feature = "doca")]
    pub fn spawn_dmesh(
        &self,
        worker: usize,
        events: mpsc::UnboundedReceiver<dmesh_doca::DmeshEvent>,
        registrar: dmesh_doca::Registrar,
    ) {
        tokio::spawn(self.dmesh_serve_future(worker, events, registrar));
    }

    /// The dmesh acceptor as a bare future, so a sharded deployment can run it
    /// (plus its driver) on a dedicated per-worker current_thread runtime
    /// instead of the shared multi-thread runtime (DMESH_SHARDED=1).
    #[cfg(feature = "doca")]
    pub fn dmesh_serve_future(
        &self,
        worker: usize,
        events: mpsc::UnboundedReceiver<dmesh_doca::DmeshEvent>,
        registrar: dmesh_doca::Registrar,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let outbound = self.dmesh_outbound.clone();
        let get_policy = self.dmesh_policies.clone();
        let http_wrap = self.dmesh_http_wrap.clone();
        let shutdown = self.dmesh_drain.clone().signaled();
        dmesh_doca::backend::on_worker(worker, async move {
            // Factory runs after entering the shard runtime; caches are local.
            let outbound = outbound();
            dmesh::serve(events, registrar, outbound, get_policy, http_wrap, shutdown).await;
        })
        .instrument(info_span!("dmesh").or_current())
    }

    /// Binds the TCP entrance (`dmesh_tcp`) on `addr` with the outbound
    /// listener's socket settings, each connection with its original
    /// destination, and spawns its acceptor, which places every connection on
    /// one of `workers`.
    #[cfg(feature = "doca")]
    pub fn spawn_dmesh_tcp(
        &self,
        addr: std::net::SocketAddr,
        workers: Vec<mpsc::UnboundedSender<dmesh_tcp::Conn>>,
    ) -> Result<Local<ServerAddr>, Error> {
        let config = ServerConfig {
            addr: DualListenAddr(addr, None),
            ..self.dmesh_tcp_server.clone()
        };
        let (bound, incoming) = BindTcp::with_orig_dst().bind(&config)?;
        let shutdown = self.dmesh_drain.clone().signaled();
        tokio::spawn(
            dmesh_tcp::accept(incoming, workers, shutdown)
                .instrument(info_span!("dmesh_tcp").or_current()),
        );
        Ok(bound)
    }

    /// One worker's TCP entrance connections (`dmesh_tcp::serve`) as a bare
    /// future, for the worker's pinned current_thread runtime.
    #[cfg(feature = "doca")]
    pub fn dmesh_tcp_serve_future(
        &self,
        worker: usize,
        conns: mpsc::UnboundedReceiver<dmesh_tcp::Conn>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let outbound = self.dmesh_tcp_outbound.clone();
        let get_policy = self.dmesh_policies.clone();
        let http_wrap = self.dmesh_http_wrap.clone();
        let shutdown = self.dmesh_drain.clone().signaled();
        dmesh_doca::backend::on_worker(worker, async move {
            // Factory runs after entering the worker runtime; caches are local.
            let outbound = outbound();
            dmesh_tcp::serve(conns, outbound, get_policy, http_wrap, shutdown).await;
        })
        .instrument(info_span!("dmesh_tcp").or_current())
    }

    pub fn inbound_addr(&self) -> Local<ServerAddr> {
        self.inbound_addr
    }

    pub fn outbound_addr(&self) -> Local<ServerAddr> {
        self.outbound_addr
    }

    pub fn outbound_addr_additional(&self) -> Option<Local<ServerAddr>> {
        self.outbound_addr_additional
    }

    pub fn tap_addr(&self) -> Option<Local<ServerAddr>> {
        match self.tap {
            tap::Tap::Disabled { .. } => None,
            tap::Tap::Enabled { listen_addr, .. } => Some(listen_addr),
        }
    }

    pub fn dst_addr(&self) -> &ControlAddr {
        &self.dst
    }

    pub fn local_server_name(&self) -> dns::Name {
        self.identity.receiver().server_name().clone()
    }

    pub fn local_tls_id(&self) -> identity::Id {
        self.identity.receiver().local_id().clone()
    }

    pub fn tracing_addr(&self) -> Option<&ControlAddr> {
        match self.trace_collector {
            trace_collector::TraceCollector::Disabled => None,
            crate::trace_collector::TraceCollector::Enabled(ref oc) => Some(&oc.addr),
        }
    }

    pub fn spawn(self) -> drain::Signal {
        let App {
            admin,
            drain,
            identity,
            trace_collector: collector,
            start_proxy,
            tap,
            ..
        } = self;

        // Run a daemon thread for all administrative tasks.
        //
        // The main reactor holds `admin_shutdown_tx` until the reactor drops
        // the task. This causes the daemon reactor to stop.
        let (admin_shutdown_tx, admin_shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        debug!("spawning daemon thread");
        tokio::spawn(future::pending().map(|()| drop(admin_shutdown_tx)));
        std::thread::Builder::new()
            .name("admin".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("building admin runtime must succeed");
                rt.block_on(
                    async move {
                        debug!("running admin thread");

                        // Start the admin server to serve the readiness endpoint.
                        tokio::spawn(
                            admin
                                .serve
                                .instrument(info_span!("admin", listen.addr = %admin.listen_addr)),
                        );

                        // Kick off the identity so that the process can become ready.
                        let local = identity.receiver();
                        let local_id = local.local_id().clone();
                        let ready = identity.ready();
                        tokio::spawn(
                            identity
                                .run()
                                .instrument(info_span!("identity").or_current()),
                        );

                        let latch = admin.latch;
                        tokio::spawn(
                            ready
                                .map(move |()| {
                                    latch.release();
                                    info!(id = %local_id, "Certified identity");
                                })
                                .instrument(info_span!("identity").or_current()),
                        );

                        if let tap::Tap::Enabled {
                            registry, serve, ..
                        } = tap
                        {
                            let clean = time::interval(Duration::from_secs(60));
                            let clean = tokio_stream::wrappers::IntervalStream::new(clean);
                            tokio::spawn(
                                registry
                                    .clean(clean)
                                    .instrument(info_span!("tap_clean").or_current()),
                            );
                            tokio::spawn(serve.instrument(info_span!("tap").or_current()));
                        }

                        if let trace_collector::TraceCollector::Enabled(collector) = collector {
                            tokio::spawn(collector.task.instrument(info_span!("tracing")));
                        }

                        // we don't care if the admin shutdown channel is
                        // dropped or actually triggered.
                        let _ = admin_shutdown_rx.await;
                    }
                    .instrument(info_span!("daemon")),
                )
            })
            .expect("admin");

        tokio::spawn(start_proxy);

        drain
    }
}
