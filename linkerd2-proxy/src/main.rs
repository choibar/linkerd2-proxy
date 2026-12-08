//! The main entrypoint for the proxy.

#![deny(rust_2018_idioms, clippy::disallowed_methods, clippy::disallowed_types)]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]

use linkerd_app::{trace, BindTcp, Config, BUILD_INFO};
use linkerd_signal as signal;
use tokio::{sync::mpsc, time};
use tracing::{debug, info, warn};

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64"),
    target_env = "gnu"
))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

mod rt;
#[cfg(feature = "doca")]
mod taskstat;
#[cfg(any(feature = "doca", test))]
mod worker_trace;

const EX_USAGE: i32 = 64;

/// Initialize linkerd's fmt logging subscriber, exiting on a bad config.
fn init_linkerd_trace() -> trace::Handle {
    match trace::Settings::from_env().init() {
        Ok(t) => t,
        Err(e) => {
            eprintln!("Invalid logging configuration: {e}");
            std::process::exit(EX_USAGE);
        }
    }
}

fn main() {
    // tokio-console is gated behind the `tokio-console` cargo feature, which
    // is OFF by default because the tokio "tracing" runtime instrumentation it
    // requires costs throughput on the hot path (~2.4x at warn) even with no
    // subscriber. Build `--features tokio-console` for a diagnostic session
    // only. When set, DMESH_TOKIO_CONSOLE takes the single global tracing
    // dispatcher (console runs its own background runtime, so starting it here
    // — before ours — is fine) and the app gets a disabled trace handle: you
    // get console, not proxy logs.
    #[cfg(feature = "tokio-console")]
    let trace = if std::env::var_os("DMESH_TOKIO_CONSOLE").is_some() {
        console_subscriber::init();
        trace::Handle::disabled()
    } else {
        init_linkerd_trace()
    };
    #[cfg(not(feature = "tokio-console"))]
    let trace = init_linkerd_trace();

    #[cfg(feature = "doca")]
    let worker_scope = match worker_trace::Scope::from_env() {
        Ok(scope) => scope,
        Err(error) => {
            eprintln!("Invalid worker observability configuration: {error}");
            std::process::exit(EX_USAGE);
        }
    };
    // Console owns the diagnostic subscriber and must see all worker tasks.
    #[cfg(all(feature = "doca", feature = "tokio-console"))]
    let worker_scope = if std::env::var_os("DMESH_TOKIO_CONSOLE").is_some() {
        worker_trace::Scope::Shared
    } else {
        worker_scope
    };

    info!(
        "{profile} {version} ({sha}) by {vendor} on {date}",
        date = BUILD_INFO.date,
        sha = BUILD_INFO.git_sha,
        version = BUILD_INFO.version,
        profile = BUILD_INFO.profile,
        vendor = BUILD_INFO.vendor,
    );

    linkerd_rustls::install_default_provider();

    // Stage 1 (synchronous, pre-runtime): open the DOCA device and start the
    // dmesh comch server. The async driver is spawned inside the runtime below.
    // With the TCP entrance (DMESH_TCP_LISTEN) the proxy serves connections
    // that reach it over the host-DPU network instead: it opens no DOCA device
    // and runs DMESH_NUM_WORKERS pinned workers, as DMESH_SHARDED=1 does.
    #[cfg(feature = "doca")]
    let worker_cores = dmesh_doca::allowed_worker_cores().expect("read worker CPU affinity");
    #[cfg(feature = "doca")]
    let num_workers: usize = std::env::var("DMESH_NUM_WORKERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(1);
    #[cfg(feature = "doca")]
    let dmesh_tcp_listen = match linkerd_app::dmesh_tcp::listen_addr_from_env() {
        Ok(addr) => addr,
        Err(error) => {
            eprintln!("Invalid configuration: {error}");
            std::process::exit(EX_USAGE);
        }
    };
    #[cfg(feature = "doca")]
    if dmesh_tcp_listen.is_some() && num_workers > worker_cores.len() {
        eprintln!("DMESH_NUM_WORKERS exceeds CPUs allowed by process affinity");
        std::process::exit(EX_USAGE);
    }
    #[cfg(feature = "doca")]
    let dmesh_doca = if dmesh_tcp_listen.is_some() {
        Vec::new()
    } else {
        if let Err(error) = dmesh_doca::backend::init_routes() {
            eprintln!("Invalid DMA routes: {error}");
            std::process::exit(EX_USAGE);
        }
        match dmesh_doca::initialize() {
            Ok(report) => info!("{}", report.log_summary()),
            Err(error) => {
                eprintln!("DOCA initialization failure: {error}");
                std::process::exit(1);
            }
        }
        let dev_pci_addr = match std::env::var("LINKERD2_PROXY_DOCA_DEV_PCI_ADDR") {
            Ok(addr) => addr,
            Err(error) => {
                eprintln!("Invalid DOCA configuration: LINKERD2_PROXY_DOCA_DEV_PCI_ADDR: {error}");
                std::process::exit(EX_USAGE);
            }
        };
        let rep_pci_addr = match std::env::var("LINKERD2_PROXY_DOCA_REP_PCI_ADDR") {
            Ok(addr) => addr,
            Err(error) => {
                eprintln!("Invalid DOCA configuration: LINKERD2_PROXY_DOCA_REP_PCI_ADDR: {error}");
                std::process::exit(EX_USAGE);
            }
        };
        let server_name = std::env::var("LINKERD2_PROXY_DOCA_SERVER_NAME")
            .unwrap_or_else(|_| "DPUMesh0".to_string());
        // Comch aliases are control endpoints, not worker placement hints.
        // A single dispatcher assigns each native flow to a data worker.
        if std::env::var("DPUMESH_PEER_POOL").as_deref() == Ok("node-h2")
            && std::env::var_os("DMESH_SHARDED").is_none()
        {
            eprintln!("node-h2 requires DMESH_SHARDED to isolate the control CPU from ARM workers");
            std::process::exit(EX_USAGE);
        }
        if std::env::var_os("DMESH_SHARDED").is_some() && num_workers > worker_cores.len() {
            eprintln!("DMESH_NUM_WORKERS exceeds CPUs allowed by process affinity");
            std::process::exit(EX_USAGE);
        }
        match dmesh_doca::DmeshDoca::initialize_group(
            &dev_pci_addr,
            &rep_pci_addr,
            &server_name,
            num_workers,
        ) {
            Ok(workers) => workers,
            Err(error) => {
                eprintln!("DOCA dispatcher initialization failure: {error}");
                std::process::exit(1);
            }
        }
    };

    let mut metrics = linkerd_metrics::prom::Registry::default();

    // Load configuration from the environment without binding ports.
    let config = match Config::try_from_env() {
        Ok(config) => config,
        Err(e) => {
            eprintln!("Invalid configuration: {e}");
            std::process::exit(EX_USAGE);
        }
    };
    #[cfg(feature = "doca")]
    let config = config.with_worker_scope(worker_scope);

    // Builds a runtime with the appropriate number of cores:
    // `LINKERD2_PROXY_CORES` env or the number of available CPUs (as provided
    // by cgroups, when possible).
    rt::build().block_on(async move {
        // Spawn a task to run in the background, exporting runtime metrics at a regular interval.
        rt::spawn_metrics_exporter(&mut metrics);

        // Stage 2: drive the dmesh control/data paths event-driven (AsyncFd on
        // the DOCA progress-engine fds). The event stream + registrar are handed
        // to the app's dmesh acceptor (spawned after the app is built) so
        // DMA-received connections flow through the real outbound stack.
        // DMESH_SHARDED=1: shared-nothing worker threads. Each worker gets a
        // dedicated OS thread pinned to its own core running a current_thread
        // runtime that hosts the driver AND every flow it serves — no
        // work-stealing, no cross-core task migration (mirrors dpu_worker.c).
        let dmesh_sharded = std::env::var_os("DMESH_SHARDED").is_some();
        #[cfg(feature = "doca")]
        let mut dmesh_acceptors = Vec::new();
        #[cfg(feature = "doca")]
        let mut dmesh_shards = Vec::new();
        #[cfg(feature = "doca")]
        for (i, doca) in dmesh_doca.into_iter().enumerate() {
            let (dmesh_tx, dmesh_rx) = mpsc::unbounded_channel();
            let (driver, registrar) = dmesh_doca::Driver::new(doca, dmesh_tx);
            if dmesh_sharded {
                dmesh_shards.push((i, driver, dmesh_rx, registrar));
            } else {
                dmesh_doca::backend::register_worker(i);
                tokio::spawn(async move {
                    match driver.run().await {
                        Ok(()) => warn!(worker = i, "dmesh driver exited"),
                        Err(error) => warn!(worker = i, %error, "dmesh driver failed"),
                    }
                });
                dmesh_acceptors.push((i, dmesh_rx, registrar));
            }
        }

        let (shutdown_tx, mut shutdown_rx) = mpsc::unbounded_channel();
        let shutdown_grace_period = config.shutdown_grace_period;

        let bind_in = BindTcp::with_orig_dst();
        let bind_out = BindTcp::dual_with_orig_dst();
        #[cfg(feature = "doca")]
        let worker_trace_parent = trace.clone();
        let app = match config
            .build(
                bind_in,
                bind_out,
                BindTcp::default(),
                shutdown_tx,
                trace,
                metrics,
            )
            .await
        {
            Ok(app) => app,
            Err(e) => {
                eprintln!("Initialization failure: {e}");
                std::process::exit(1);
            }
        };

        // Drive DMA-received connections through the outbound stack.
        #[cfg(feature = "doca")]
        for (i, dmesh_rx, registrar) in dmesh_acceptors {
            app.spawn_dmesh(i, dmesh_rx, registrar);
        }

        // Sharded mode: one pinned thread + current_thread runtime per worker.
        // Select distinct online CPUs inside the launch affinity, lowest first.
        #[cfg(feature = "doca")]
        let flow_instr = std::env::var("DMESH_FLOW_INSTR").map_or(true, |v| v != "0");
        #[cfg(feature = "doca")]
        if flow_instr
            && (dmesh_sharded || dmesh_tcp_listen.is_some())
            && std::fs::read_to_string("/proc/sys/kernel/perf_user_access")
                .map_or(true, |v| v.trim() != "1")
        {
            warn!(
                "kernel.perf_user_access is not 1: flows count no instructions, \
                 so least-instr placement falls back to the fewest flows"
            );
        }
        #[cfg(feature = "doca")]
        for (i, driver, dmesh_rx, registrar) in dmesh_shards {
            let worker_trace =
                worker_trace::WorkerTrace::new(worker_scope, &worker_trace_parent)
                    .unwrap_or_else(|error| {
                        eprintln!("Worker {i} tracing initialization failed: {error}");
                        std::process::exit(EX_USAGE);
                    });
            // This constructor creates the outer dmesh span now, before spawn.
            // It must capture the same subscriber used to poll it on the worker.
            let serve = {
                let _trace_guard = worker_trace.enter();
                app.dmesh_serve_future(i, dmesh_rx, registrar)
            };
            let core = worker_cores[i];
            std::thread::Builder::new()
                .name(format!("dmesh-shard-{i}"))
                .spawn(move || {
                    // Keep the dispatcher through runtime/task destruction.
                    let _trace_guard = worker_trace.enter();
                    if !dmesh_doca::pin_current_thread_to_core(core) {
                        warn!(worker = i, core, "dmesh shard: failed to pin core");
                    }
                    let mut builder = tokio::runtime::Builder::new_current_thread();
                    builder.enable_all();
                    let taskstat = taskstat::enabled();
                    if taskstat {
                        taskstat::install(&mut builder);
                    }
                    // Per-flow retired instructions, the dispatcher's least-instr
                    // placement signal: on unless DMESH_FLOW_INSTR=0 (always with
                    // the task statistics).
                    if taskstat || flow_instr {
                        linkerd_app::dmesh::count_flow_instructions(
                            dmesh_doca::pmu::thread_instructions,
                        );
                    }
                    let rt = builder.build().expect("dmesh shard runtime");
                    rt.block_on(async move {
                        dmesh_doca::backend::register_shard_worker(i);
                        if taskstat {
                            tokio::spawn(taskstat::report(i));
                        }
                        info!(
                            worker = i,
                            core, "dmesh shard running (pinned current_thread runtime)"
                        );
                        tokio::spawn(async move {
                            match driver.run().await {
                                Ok(()) => warn!(worker = i, "dmesh driver exited"),
                                Err(error) => warn!(worker = i, %error, "dmesh driver failed"),
                            }
                        });
                        serve.await;
                    });
                })
                .expect("spawn dmesh shard thread");
        }

        // TCP entrance: the acceptor on this runtime, one pinned worker per
        // DMESH_NUM_WORKERS serving the connections it places there.
        #[cfg(feature = "doca")]
        if let Some(addr) = dmesh_tcp_listen {
            let (senders, receivers): (Vec<_>, Vec<_>) =
                (0..num_workers).map(|_| mpsc::unbounded_channel()).unzip();
            match app.spawn_dmesh_tcp(addr, senders) {
                Ok(bound) => info!("dmesh TCP entrance on {bound}, {num_workers} workers"),
                Err(error) => {
                    eprintln!("Failed to bind DMESH_TCP_LISTEN: {error}");
                    std::process::exit(1);
                }
            }
            for (i, conns) in receivers.into_iter().enumerate() {
                let worker_trace =
                    worker_trace::WorkerTrace::new(worker_scope, &worker_trace_parent)
                        .unwrap_or_else(|error| {
                            eprintln!("Worker {i} tracing initialization failed: {error}");
                            std::process::exit(EX_USAGE);
                        });
                let serve = {
                    let _trace_guard = worker_trace.enter();
                    app.dmesh_tcp_serve_future(i, conns)
                };
                spawn_worker(i, worker_cores[i], flow_instr, worker_trace, serve);
            }
        }

        info!("Admin interface on {}", app.admin_addr());
        info!("Inbound interface on {}", app.inbound_addr());
        info!("Outbound interface on {}", app.outbound_addr());
        if let Some(addr) = app.outbound_addr_additional() {
            info!("Outbound interface on {addr}");
        }

        match app.tap_addr() {
            None => info!("Tap DISABLED"),
            Some(addr) => info!("Tap interface on {}", addr),
        }

        // TODO distinguish ServerName and Identity.
        info!("SNI is {}", app.local_server_name());
        info!("Local identity is {}", app.local_tls_id());

        let dst_addr = app.dst_addr();
        match dst_addr.identity.value() {
            None => info!("Destinations resolved via {}", dst_addr.addr),
            Some(tls) => info!(
                "Destinations resolved via {} ({})",
                dst_addr.addr, tls.server_id
            ),
        }

        if let Some(tracing) = app.tracing_addr() {
            match tracing.identity.value() {
                None => info!("Tracing collector at {}", tracing.addr),
                Some(tls) => {
                    info!("Tracing collector at {} ({})", tracing.addr, tls.server_id)
                }
            }
        }

        let drain = app.spawn();
        tokio::select! {
            _ = signal::shutdown() => {
                info!("Received shutdown signal");
            }
            _ = shutdown_rx.recv() => {
                info!("Received shutdown via admin interface");
            }
        }
        match time::timeout(shutdown_grace_period, drain.drain()).await {
            Ok(()) => debug!("Shutdown completed gracefully"),
            Err(_) => warn!(
                "Graceful shutdown did not complete in {shutdown_grace_period:?}, terminating now"
            ),
        }
    });
}

/// Starts TCP entrance worker `i` as a DMA shard thread starts: an OS thread
/// pinned to `core` running a current_thread runtime that hosts `serve` and
/// every connection it spawns (no work-stealing, no cross-core task
/// migration). With `flow_instr` (or the task statistics) the worker's
/// connections count their retired instructions, the placement's signal.
#[cfg(feature = "doca")]
fn spawn_worker<F>(
    i: usize,
    core: usize,
    flow_instr: bool,
    worker_trace: worker_trace::WorkerTrace,
    serve: F,
) where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    std::thread::Builder::new()
        .name(format!("dmesh-shard-{i}"))
        .spawn(move || {
            // Keep the dispatcher through runtime/task destruction.
            let _trace_guard = worker_trace.enter();
            if !dmesh_doca::pin_current_thread_to_core(core) {
                warn!(worker = i, core, "dmesh shard: failed to pin core");
            }
            let mut builder = tokio::runtime::Builder::new_current_thread();
            builder.enable_all();
            let taskstat = taskstat::enabled();
            if taskstat {
                taskstat::install(&mut builder);
            }
            // Per-flow retired instructions, the dispatcher's least-instr
            // placement signal: on unless DMESH_FLOW_INSTR=0 (always with
            // the task statistics).
            if taskstat || flow_instr {
                linkerd_app::dmesh::count_flow_instructions(dmesh_doca::pmu::thread_instructions);
            }
            let rt = builder.build().expect("dmesh shard runtime");
            rt.block_on(async move {
                dmesh_doca::backend::register_shard_worker(i);
                if taskstat {
                    tokio::spawn(taskstat::report(i));
                }
                info!(
                    worker = i,
                    core, "dmesh shard running (pinned current_thread runtime)"
                );
                serve.await;
            });
        })
        .expect("spawn dmesh shard thread");
}
