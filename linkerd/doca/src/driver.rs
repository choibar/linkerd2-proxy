//! The loop that drives one worker: it serves the worker's flows and tells the
//! acceptor, as [`DmeshEvent`]s, what becomes of them.

use std::{
    os::unix::io::{AsRawFd, RawFd},
    time::{Duration, Instant},
};

use tokio::{
    io::{unix::AsyncFd, Interest},
    sync::mpsc,
};

use crate::{
    flowstats,
    io::DmeshIoHandle,
    peer::PeerDriver,
    qdelay,
    worker::{ConnState, Counters, Error, FlowId, FlowKey, Received, Worker},
};

/// What the acceptor learns about the flows in the worker's slots.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DmeshEvent {
    /// The worker runs and takes flows.
    WorkerReady,
    /// The flow in this slot runs. The acceptor answers with a [`Registration`].
    ConnReady(usize, FlowId),
    /// The flow failed or is closing: nothing new may be sent on it.
    ConnDraining(usize),
    /// The slot is free again.
    ConnClosed(usize),
    /// The dispatcher moves the client of this slot to another worker: drain the
    /// connection (GOAWAY), and the client reconnects.
    ConnMigrate(usize),
    /// What arrived from the host over `elapsed`; sent about once a second while
    /// there is traffic.
    Stats {
        elapsed: Duration,
        copies: u64,
        bytes: u64,
    },
}

/// Gives the driver the IO of a flow it announced: the slot, the flow, the IO.
pub type Registration = (usize, FlowKey, DmeshIoHandle);
pub type Registrar = mpsc::UnboundedSender<Registration>;

/// The most finished copies taken in one pass, so that a busy worker still sends
/// and serves its commands.
const DRAIN_BUDGET: i32 = 8192;

/// How often the dispatcher's placement learns the client connections' counters.
const COUNTERS_PERIOD: Duration = Duration::from_millis(100);
const STATS_PERIOD: Duration = Duration::from_secs(1);

struct Slot {
    state: ConnState,
    io: Option<DmeshIoHandle>,
    /// The flow's instruction count at the last load report.
    instructions: Option<u64>,
}

pub struct Driver {
    // Dropped before the worker, whose memory its connections read.
    peer: Option<PeerDriver>,
    worker: Worker,
    events: mpsc::UnboundedSender<DmeshEvent>,
    registrations: mpsc::UnboundedReceiver<Registration>,
    slots: Vec<Slot>,
    counters_at: Instant,
    load_at: Instant,
    stats_at: Instant,
    stats: Counters,
}

/// The worker's wait descriptor, which the worker owns.
struct WaitFd(RawFd);

impl AsRawFd for WaitFd {
    fn as_raw_fd(&self) -> RawFd {
        self.0
    }
}

impl Driver {
    /// The receiver of `events` and the returned registrar belong to the acceptor.
    pub fn new(worker: Worker, events: mpsc::UnboundedSender<DmeshEvent>) -> (Self, Registrar) {
        let (registrar, registrations) = mpsc::unbounded_channel();
        let now = Instant::now();
        let slots = (0..Worker::slots())
            .map(|_| Slot {
                state: ConnState::Free,
                io: None,
                instructions: None,
            })
            .collect();
        let driver = Self {
            peer: PeerDriver::new(&worker),
            worker,
            events,
            registrations,
            slots,
            counters_at: now,
            load_at: now,
            stats_at: now,
            stats: Counters::default(),
        };
        (driver, registrar)
    }

    /// Runs until an unrecoverable error.
    pub async fn run(mut self) -> Result<(), Error> {
        let (requester, mut backend_requests) = mpsc::channel(32);
        crate::backend::register_requester(self.worker.index(), requester);
        self.worker.start()?;
        self.emit(DmeshEvent::WorkerReady);

        let ready = AsyncFd::with_interest(WaitFd(self.worker.fd()), Interest::READABLE)?;
        let peer_fds = self.peer.as_ref().map(PeerDriver::fds).transpose()?;
        let peer_wake = self.peer.as_ref().map(|peer| peer.wake.clone());

        // At saturation a sleep and a wake per message or two cost more than the
        // messages, so the driver polls unless DMESH_BUSY_POLL=0. Its core is
        // then busy when idle too.
        let busy_poll = std::env::var("DMESH_BUSY_POLL").map_or(true, |value| value != "0");
        tracing::info!(busy_poll, "dmesh driver runs");

        loop {
            // Armed before the drain: what arrives in between still wakes it.
            if !busy_poll {
                self.worker.arm()?;
            }
            let drained = self.worker.drain(DRAIN_BUDGET);
            self.detach_closing();
            self.worker.advance();
            self.follow_states();
            while let Ok(registration) = self.registrations.try_recv() {
                self.register(registration);
            }
            while let Ok(addr) = backend_requests.try_recv() {
                self.request_backend(addr);
            }
            for slot in 0..self.slots.len() {
                self.serve(slot)?;
            }
            if let Some(peer) = self.peer.as_mut() {
                peer.disarm();
                peer.progress()?;
            }
            self.report_counters();
            self.report_stats();

            // The connections' tasks share this thread: let them run.
            if busy_poll || drained == DRAIN_BUDGET {
                tokio::task::yield_now().await;
                continue;
            }

            if let Some(peer) = self.peer.as_mut() {
                peer.arm()?;
                peer.progress()?;
            }
            tokio::select! {
                guard = ready.readable() => guard?.clear_ready(),
                result = async {
                    match &peer_fds {
                        Some(fds) => fds.wait().await,
                        None => std::future::pending().await,
                    }
                } => result?,
                _ = async {
                    match &peer_wake {
                        Some(wake) => wake.notified().await,
                        None => std::future::pending().await,
                    }
                } => {}
                Some(addr) = backend_requests.recv() => self.request_backend(addr),
                Some(registration) = self.registrations.recv() => self.register(registration),
                // A connection wrote, shut down or read.
                _ = std::future::poll_fn(|cx| {
                    let peer = self.peer.as_mut().is_some_and(|peer| peer.poll_ready(cx).is_ready());
                    let ready = self
                        .slots
                        .iter()
                        .filter_map(|slot| slot.io.as_ref())
                        .any(|io| io.poll_driver_ready(cx).is_ready());
                    if peer || ready {
                        std::task::Poll::Ready(())
                    } else {
                        std::task::Poll::Pending
                    }
                }) => {}
                // Copies to the host and closing flows finish without an event.
                _ = tokio::time::sleep(Duration::from_millis(1)) => {}
            }
            // poll_fn takes nothing from the cooperative budget: with a full ring
            // it stays ready, and the connections' tasks would never run.
            tokio::task::yield_now().await;
        }
    }

    fn emit(&self, event: DmeshEvent) {
        // Without an acceptor the flows it already has are still served.
        let _ = self.events.send(event);
    }

    /// A closing slot's memory goes once no connection can read or write it.
    fn detach_closing(&mut self) {
        for (index, slot) in self.slots.iter_mut().enumerate() {
            if self.worker.state(index) != ConnState::Closing {
                continue;
            }
            if let Some(io) = slot.io.take() {
                io.detach();
            }
            self.worker.readers_detached(index);
        }
    }

    /// Tells the acceptor what changed since the last pass.
    fn follow_states(&mut self) {
        for index in 0..self.slots.len() {
            let state = self.worker.state(index);
            let slot = &mut self.slots[index];
            if state == slot.state {
                continue;
            }
            slot.state = state;
            let event = match state {
                ConnState::Opening => continue,
                ConnState::Running => match self.worker.flow(index) {
                    Some(flow) => DmeshEvent::ConnReady(index, flow),
                    None => DmeshEvent::ConnDraining(index),
                },
                ConnState::Error | ConnState::Closing => DmeshEvent::ConnDraining(index),
                ConnState::Free => DmeshEvent::ConnClosed(index),
            };
            if state != ConnState::Running {
                if let Some(io) = slot.io.take() {
                    io.detach();
                }
            }
            self.emit(event);
        }
        while let Some(slot) = self.worker.take_migration() {
            self.emit(DmeshEvent::ConnMigrate(slot));
        }
    }

    fn register(&mut self, (slot, key, io): Registration) {
        // The flow may have ended, and the slot have another one, by now.
        if self.worker.state(slot) != ConnState::Running || self.worker.key(slot) != key {
            io.detach();
            return;
        }
        let (base, len) = self.worker.forward_staging(slot);
        io.set_rx_staging(base, len);
        let (base, len) = self.worker.reverse_staging(slot);
        io.set_tx_staging(base, len);
        self.slots[slot].io = Some(io);
    }

    fn request_backend(&mut self, addr: std::net::SocketAddrV4) {
        // The connector asks again until it has a connection.
        if let Err(error) = self.worker.request_backend(addr) {
            tracing::debug!(%error, %addr, "backend request deferred");
        }
    }

    /// Moves the slot's bytes between the worker and the connection's IO.
    fn serve(&mut self, slot: usize) -> Result<(), Error> {
        let Some(io) = self.slots[slot].io.as_ref() else {
            return Ok(());
        };
        loop {
            match self.worker.receive(slot) {
                Received::Bytes { offset, len } => io.push_segment(offset, len),
                Received::Nothing => break,
                Received::EndOfStream => {
                    io.close_rx();
                    break;
                }
            }
        }
        if let Some(offset) = io.take_rx_consumed() {
            self.worker.release(slot, offset);
        }
        if let Some(bytes) = self.worker.sent_bytes(slot) {
            io.advance_completed(bytes)?;
        }
        while let Some((offset, len)) = io.staged() {
            let sent = self.worker.send(slot, offset, len);
            io.advance_published(sent);
            if sent < len {
                break; // no room for the rest: the next pass sends it
            }
        }
        if io.take_fin() {
            self.worker.end_stream(slot);
        }
        Ok(())
    }

    /// Gives the dispatcher's placement the client connections' counters and,
    /// when it scales by load, the instructions per second they retired. The
    /// thread's own instruction count would not do: polling, it is highest when
    /// idle.
    fn report_counters(&mut self) {
        if self.counters_at.elapsed() < COUNTERS_PERIOD {
            return;
        }
        self.counters_at = Instant::now();
        let counters = flowstats::snapshot(self.worker.index());
        for (slot, counters) in &counters {
            self.worker.report_counters(*slot, counters);
        }

        let elapsed = self.load_at.elapsed();
        let period = self.worker.load_period_ms();
        if period == 0 || elapsed < Duration::from_millis(period) {
            return;
        }
        self.load_at = Instant::now();
        let mut counted: Vec<Option<u64>> = vec![None; self.slots.len()];
        for (slot, counters) in &counters {
            counted[*slot] = Some(counters[flowstats::INSTRUCTIONS]);
        }
        let mut retired = 0;
        for (slot, now) in self.slots.iter_mut().zip(counted) {
            // A flow seen for the first time only sets its baseline, and one that
            // took over a slot counts from zero.
            if let (Some(before), Some(now)) = (slot.instructions, now) {
                retired += now.saturating_sub(before);
            }
            slot.instructions = now;
        }
        let per_second = u128::from(retired) * 1_000_000_000 / elapsed.as_nanos().max(1);
        self.worker.report_load(per_second as u64);
    }

    fn report_stats(&mut self) {
        let elapsed = self.stats_at.elapsed();
        if elapsed < STATS_PERIOD {
            return;
        }
        self.stats_at = Instant::now();
        if qdelay::on() {
            self.report_qdelay();
        }
        let now = self.worker.counters();
        if now != self.stats {
            self.emit(DmeshEvent::Stats {
                elapsed,
                copies: now.received_copies - self.stats.received_copies,
                bytes: now.received_bytes - self.stats.received_bytes,
            });
        }
        self.stats = now;
    }

    /// One line per slot that recorded queueing delays since the last report
    /// (`DMESH_QDELAY=1`), in microseconds. `rxh` and `txh` are the histograms, so
    /// that lines can be merged offline.
    fn report_qdelay(&self) {
        let worker = self.worker.index();
        let unix_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        for (index, slot) in self.slots.iter().enumerate() {
            let Some(delays) = slot.io.as_ref().and_then(DmeshIoHandle::take_qdelay) else {
                continue;
            };
            let Some(flow) = self.worker.flow(index) else {
                continue;
            };
            eprintln!(
                "[dmesh-qdelay] unix_ns={unix_ns} worker={worker} slot={index} flow={}/{} backend={} src={} dst={} rx {} tx {} rxh={} txh={}",
                flow.key.session_id,
                flow.key.flow_id,
                u8::from(flow.is_backend),
                flow.src,
                flow.dst,
                delays.rx.summary(),
                delays.tx.summary(),
                delays.rx.encode(),
                delays.tx.encode(),
            );
        }
    }
}
