//! The dmesh proxy's TCP entrance (`DMESH_TCP_LISTEN`): client connections
//! that reach the DPU over the host–DPU network instead of DMA. The host routes
//! a pod's connections to the DPU and the DPU redirects them to this listener,
//! so each arrives with its original destination (`SO_ORIGINAL_DST`), as an
//! intercepted sidecar connection does.
//!
//! The acceptor places each connection on a worker by the DMA dispatcher's rule
//! ([`Placement`]) and hands the socket over; the worker registers it with its
//! own runtime and serves it as it serves a DMA client flow
//! ([`dmesh::tcp_connection`]): the outbound stack, with the selected
//! endpoint's inbound policy. Backends are dialed over TCP by the outbound
//! connector, as for any address without a DMA backend.

use crate::dmesh::{self, DmeshGetPolicy, DmeshHttpWrap, DmeshTarget};
use futures::{Stream, StreamExt};
use linkerd_app_core::{
    proxy::http,
    svc::{self, NewService, Param},
    tls,
    transport::addrs::{ClientAddr, OrigDstAddr, Remote},
};
use std::{
    future::Future,
    net::SocketAddr,
    sync::{atomic::Ordering::Relaxed, Arc},
    time::{Duration, Instant},
};
use tokio::{net::TcpStream, sync::mpsc};
use tracing::{debug, debug_span, info, warn, Instrument};

/// The dispatcher's statistics period (`DMESH_FLOWSTAT_MS`, default 1 s).
const STAT_PERIOD: Duration = Duration::from_millis(1000);

/// The entrance's listen address, `DMESH_TCP_LISTEN` (`<ip>:<port>`); unset, the
/// proxy serves DMA connections only.
pub fn listen_addr_from_env() -> Result<Option<SocketAddr>, String> {
    match std::env::var("DMESH_TCP_LISTEN") {
        Err(_) => Ok(None),
        Ok(v) => v
            .parse()
            .map(Some)
            .map_err(|e| format!("DMESH_TCP_LISTEN={v}: {e}")),
    }
}

/// The source identity every TCP connection presents to authorization
/// (`DMESH_TCP_WORKLOAD`), the value a DMA flow carries as its pod's workload;
/// unset or empty, connections are unauthenticated.
fn workload_from_env() -> Option<tls::ClientId> {
    dmesh::workload_identity(&std::env::var("DMESH_TCP_WORKLOAD").unwrap_or_default())
}

/// A connection handed to a worker. The socket is a std one: the worker
/// registers it with its own runtime, so the connection's readiness is polled
/// on the worker's core. The acceptor keeps a clone of `counters` for the
/// placement; the worker holds the other while the connection lives.
#[derive(Debug)]
pub struct Conn {
    target: DmeshTarget,
    stream: std::net::TcpStream,
    counters: Arc<http::flow_stats::Counters>,
}

/// Accepts connections until `incoming` ends or `shutdown` fires, placing each
/// on one of `workers`.
pub async fn accept<S, A, E>(
    incoming: S,
    workers: Vec<mpsc::UnboundedSender<Conn>>,
    shutdown: impl Future,
) where
    S: Stream<Item = Result<(A, TcpStream), E>>,
    A: Param<OrigDstAddr> + Param<Remote<ClientAddr>>,
    E: std::fmt::Display,
{
    let client_id = workload_from_env();
    info!(
        workers = workers.len(),
        identity = ?client_id,
        "dmesh tcp entrance accepting"
    );
    let mut placement = Placement::new(workers.len());
    let mut tick = tokio::time::interval(STAT_PERIOD);
    tokio::pin!(incoming, shutdown);
    loop {
        let (addrs, tcp) = tokio::select! {
            _ = &mut shutdown => return,
            _ = tick.tick() => {
                placement.sample();
                continue;
            }
            next = incoming.next() => match next {
                None => return,
                Some(Ok(accepted)) => accepted,
                Some(Err(error)) => {
                    warn!(%error, "dmesh tcp accept failed");
                    continue;
                }
            },
        };
        let orig_dst: OrigDstAddr = addrs.param();
        let client: Remote<ClientAddr> = addrs.param();
        let Remote(ClientAddr(src)) = client;
        let stream = match tcp.into_std() {
            Ok(stream) => stream,
            Err(error) => {
                warn!(%error, "dmesh tcp connection lost before placement");
                continue;
            }
        };
        // Every connection presents the same workload, so a pair (source
        // workload, destination) is its destination.
        let pair: SocketAddr = orig_dst.into();
        let worker = placement.place(pair);
        let counters: Arc<http::flow_stats::Counters> = Arc::new(Default::default());
        placement.assign(worker, pair, counters.clone());
        debug!(worker, %src, dst = %pair, "dmesh tcp connection placed");
        let conn = Conn {
            target: DmeshTarget::tcp(orig_dst, client, client_id.clone()),
            stream,
            counters,
        };
        if workers[worker].send(conn).is_err() {
            warn!(worker, "dmesh tcp worker gone; connection dropped");
        }
    }
}

/// One worker's connections: each is served on this worker's runtime, until
/// `shutdown` fires.
pub async fn serve<N>(
    mut conns: mpsc::UnboundedReceiver<Conn>,
    outbound: N,
    get_policy: DmeshGetPolicy,
    http_wrap: DmeshHttpWrap,
    shutdown: impl Future,
) where
    N: NewService<DmeshTarget, Service = svc::BoxTcp<TcpStream>>,
{
    tokio::pin!(shutdown);
    loop {
        let Conn {
            target,
            stream,
            counters,
        } = tokio::select! {
            _ = &mut shutdown => return,
            conn = conns.recv() => match conn {
                Some(conn) => conn,
                None => return,
            },
        };
        let OrigDstAddr(dst) = target.param();
        let Remote(ClientAddr(src)) = target.param();
        let io = match TcpStream::from_std(stream) {
            Ok(io) => io,
            Err(error) => {
                warn!(%src, %dst, %error, "dmesh tcp connection not registered");
                continue;
            }
        };
        let span = debug_span!("dmesh_tcp", %src, orig_dst = %dst);
        let serve = dmesh::tcp_connection(target, io, &outbound, &get_policy, &http_wrap);
        if http::flow_stats::enabled() {
            // Count this connection's requests, CPU and instructions for the
            // acceptor's placement, as a DMA client flow counts for the
            // dispatcher's.
            let serve = http::flow_stats::Cpu::new(
                http::flow_stats::scope(counters.clone(), serve),
                counters,
            );
            tokio::spawn(serve.instrument(span));
        } else {
            tokio::spawn(
                async move {
                    serve.await;
                    drop(counters);
                }
                .instrument(span),
            );
        }
    }
}

/// The DMA dispatcher's placement of a client flow (`src/transport/dpu/
/// dispatcher.c`, `placement.c`: least instructions with the pair rule), for
/// TCP connections:
/// - a (source workload, destination) pair never doubles up on a worker while
///   another worker holds fewer of the pair's connections;
/// - among those workers, the one whose connections retire the fewest
///   instructions per second: each connection's rate over the last statistics
///   period, plus the mean measured connection for each not yet measured;
/// - ties go to the fewest connections, scanning from the worker after the
///   last one chosen.
struct Placement {
    workers: Vec<Vec<Flow>>,
    cursor: usize,
    /// The mean measured connection's instructions per second.
    mean_instr_ps: u64,
}

struct Flow {
    pair: SocketAddr,
    counters: Arc<http::flow_stats::Counters>,
    /// The last sample: requests, instructions, when.
    prev: Option<(u64, u64, Instant)>,
    /// Instructions per second over the last period; `None` until measured.
    instr_ps: Option<u64>,
    instr_per_req: u64,
}

impl Placement {
    fn new(workers: usize) -> Self {
        Self {
            workers: (0..workers).map(|_| Vec::new()).collect(),
            cursor: 0,
            mean_instr_ps: 0,
        }
    }

    /// Forgets connections that closed: the worker dropped its counters.
    fn prune(&mut self) {
        for flows in &mut self.workers {
            flows.retain(|f| Arc::strong_count(&f.counters) > 1);
        }
    }

    /// Takes every connection's statistics for the period since the last
    /// sample, as the dispatcher does every period.
    fn sample(&mut self) {
        self.prune();
        let now = Instant::now();
        let (mut total, mut measured) = (0u64, 0u64);
        for f in self.workers.iter_mut().flatten() {
            let req = f.counters[http::flow_stats::REQUESTS].load(Relaxed);
            let instr = f.counters[http::flow_stats::INSTRUCTIONS].load(Relaxed);
            if let Some((req0, instr0, t0)) = f.prev {
                let dt = now.duration_since(t0).as_nanos() as u64;
                if dt > 0 && req >= req0 && instr >= instr0 {
                    let n = req - req0;
                    let rps = n * 1_000_000_000 / dt;
                    if n > 0 {
                        f.instr_per_req = (instr - instr0) / n;
                    }
                    let instr_ps = rps * f.instr_per_req;
                    f.instr_ps = Some(instr_ps);
                    total += instr_ps;
                    measured += 1;
                }
            }
            f.prev = Some((req, instr, now));
        }
        self.mean_instr_ps = if measured > 0 { total / measured } else { 0 };
    }

    fn place(&mut self, pair: SocketAddr) -> usize {
        self.prune();
        let pair_flows: Vec<usize> = self
            .workers
            .iter()
            .map(|flows| flows.iter().filter(|f| f.pair == pair).count())
            .collect();
        let fewest = pair_flows.iter().copied().min().unwrap_or(0);
        let n = self.workers.len();
        let mut selected: Option<(usize, u64)> = None;
        for offset in 0..n {
            let w = (self.cursor + offset) % n;
            if pair_flows[w] > fewest {
                continue;
            }
            let flows = &self.workers[w];
            let load = flows
                .iter()
                .map(|f| f.instr_ps.unwrap_or(self.mean_instr_ps))
                .sum::<u64>();
            let better = match selected {
                None => true,
                Some((s, best)) => {
                    load < best || (load == best && flows.len() < self.workers[s].len())
                }
            };
            if better {
                selected = Some((w, load));
            }
        }
        let worker = selected.map_or(0, |(w, _)| w);
        self.cursor = (worker + 1) % n;
        worker
    }

    fn assign(&mut self, worker: usize, pair: SocketAddr, counters: Arc<http::flow_stats::Counters>) {
        self.workers[worker].push(Flow {
            pair,
            counters,
            prev: None,
            instr_ps: None,
            instr_per_req: 0,
        });
    }
}
