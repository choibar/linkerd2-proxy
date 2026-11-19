//! Worker-owned node-H2 admission and RPC lifetime, independent of DOCA.
//!
//! A control owner prepares a lane before any RPC. The H2 adapter reserves each
//! initial request stream, resolves current authority/policy, and pins the
//! resulting local registration until body, reader and DMA references finish.
//! This crate does not turn a Pod-pair carrier into a node carrier: native
//! control/prewarm and the request-policy adapter must explicitly opt into its
//! wire mode. The existing per-Pod-pair runtime keeps its original contract.
mod h2;
pub mod wire;
pub use self::h2::{H2Permit, Settings};

use http::request::Parts;
use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, SocketAddr},
    num::{NonZeroU16, NonZeroU64, NonZeroUsize},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};
use wire::{Metadata, PodUid};

/* Setup-only allocation. IDs must also differ across worker registries, so an
 * accidentally misrouted late callback cannot match another worker's stream. */
static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Client,
    Server,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Contract {
    pub cluster: Arc<str>,
    pub local_node: Arc<str>,
    pub peer_node: Arc<str>,
    pub revision: NonZeroU64,
    pub workers: NonZeroU16,
    pub owner: u16,
    pub role: Role,
}
pub struct Negotiated(Contract);
impl Contract {
    pub fn validate(&self) -> Result<(), Error> {
        if self.cluster.is_empty()
            || self.local_node.is_empty()
            || self.peer_node.is_empty()
            || self.local_node == self.peer_node
            || self.workers.get() > 16
            || self.owner >= self.workers.get()
        {
            return Err(Error::Contract);
        }
        Ok(())
    }

    /// Pinned control must authenticate both node identities before calling.
    /// No min(worker) remapping, reverse lane creation, or wire downgrade.
    pub fn negotiate(&self, peer: &Self, alpn: &[u8], version: u16) -> Result<Negotiated, Error> {
        self.validate()?;
        peer.validate()?;
        if alpn != wire::ALPN
            || version != wire::VERSION
            || self.cluster != peer.cluster
            || self.local_node != peer.peer_node
            || self.peer_node != peer.local_node
            || self.revision != peer.revision
            || self.workers != peer.workers
            || self.owner != peer.owner
            || self.role == peer.role
        {
            return Err(Error::Contract);
        }
        Ok(Negotiated(self.clone()))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Contract,
    Owner,
    DuplicateLane,
    Capacity,
    NotReady,
    Direction,
    Stream,
    Stale,
    Cancelled,
    Active,
    UnknownWorkload,
    Placement,
    Registration,
    Denied,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "node-H2 admission: {self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Workload {
    pub uid: PodUid,
    pub node: Arc<str>,
    pub namespace: Arc<str>,
    pub service_account: Arc<str>,
    pub ip: IpAddr,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegistrationId {
    pub session: NonZeroU64,
    pub epoch: NonZeroU64,
    pub generation: NonZeroU64,
}

#[derive(Debug)]
pub struct LocalRegistration {
    pub uid: PodUid,
    pub address: SocketAddr,
    pub owner: u16,
    pub id: RegistrationId,
    active: AtomicBool,
}
impl LocalRegistration {
    pub fn new(uid: PodUid, address: SocketAddr, owner: u16, id: RegistrationId) -> Self {
        Self {
            uid,
            address,
            owner,
            id,
            active: AtomicBool::new(true),
        }
    }
    pub fn revoke(&self) {
        self.active.store(false, Ordering::Release);
    }
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }
}

#[derive(Clone, Debug)]
pub struct Binding {
    pub source: Workload,
    pub destination: Workload,
    pub registration: Arc<LocalRegistration>,
}

/// Lookups must read a verified, current topology and local registration view.
/// Policy uses the reconstructed caller identity AND source IP, the fixed
/// destination, and the actual method/path/headers. There is no source Service
/// membership prerequisite. A fake implementation is only a test fixture.
pub trait Authority {
    fn workload(&self, uid: PodUid) -> Option<Workload>;
    fn registration(
        &self,
        uid: PodUid,
        port: NonZeroU16,
        owner: u16,
    ) -> Option<Arc<LocalRegistration>>;
    fn authorize(&self, binding: &Binding, request: &Parts) -> Result<(), Error>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    Preparing,
    Ready,
    Draining,
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Ticket {
    instance: NonZeroU64,
    stream: u32,
}
impl Ticket {
    pub fn instance(self) -> NonZeroU64 {
        self.instance
    }
    pub fn stream(self) -> u32 {
        self.stream
    }
}

enum State {
    Pending,
    Active(Binding),
    Retiring(Option<Binding>),
}
struct Entry {
    metadata: Metadata,
    state: State,
}

pub struct Lane {
    contract: Contract,
    instance: NonZeroU64,
    phase: Phase,
    highest_stream: u32,
    h2_claimed: bool,
    h2_ready: Arc<AtomicBool>,
    entries: HashMap<u32, Entry>,
    by_pod: HashMap<PodUid, usize>,
    rpc_cap: NonZeroUsize,
    pod_cap: NonZeroUsize,
}
impl Lane {
    pub fn contract(&self) -> &Contract {
        &self.contract
    }
    pub fn instance(&self) -> NonZeroU64 {
        self.instance
    }
    pub fn phase(&self) -> Phase {
        self.phase
    }
    pub fn retained(&self) -> usize {
        self.entries.len()
    }

    /// A consumed permit can initialize exactly one H2 on this lane. A failed
    /// handshake requires drain/fence and a new lane/QP instance, never a
    /// second connection alongside an old parser or outstanding bytes.
    pub fn claim_h2(&mut self) -> Result<H2Permit, Error> {
        if self.phase != Phase::Preparing || self.h2_claimed {
            return Err(Error::DuplicateLane);
        }
        self.h2_claimed = true;
        Ok(H2Permit::new(
            self.instance,
            self.contract.role,
            self.h2_ready.clone(),
        ))
    }

    /// Call only after carrier protection/bootstrap and the single H2's
    /// preface/SETTINGS/ACK barrier. No request path calls this implicitly.
    pub fn ready(&mut self) -> Result<(), Error> {
        if self.phase != Phase::Preparing || !self.h2_ready.load(Ordering::Acquire) {
            return Err(Error::NotReady);
        }
        self.phase = Phase::Ready;
        Ok(())
    }
    pub fn drain(&mut self) {
        if self.phase != Phase::Closed {
            self.phase = Phase::Draining;
        }
    }

    /// H2 supplies its actual stream ID. Rejecting a request still consumes
    /// that ID; cancellation or async lookup completion cannot reuse it.
    pub fn reserve(
        &mut self,
        stream: u32,
        metadata: Metadata,
        role: Role,
    ) -> Result<Ticket, Error> {
        if !matches!(self.phase, Phase::Ready | Phase::Draining) {
            return Err(Error::NotReady);
        }
        if role != self.contract.role {
            return Err(Error::Direction);
        }
        if stream == 0
            || stream > 0x7fff_ffff
            || stream.is_multiple_of(2)
            || stream <= self.highest_stream
        {
            return Err(Error::Stream);
        }
        self.highest_stream = stream;
        if self.phase != Phase::Ready {
            return Err(Error::NotReady);
        }
        if self.entries.len() >= self.rpc_cap.get()
            || [metadata.source, metadata.destination]
                .iter()
                .any(|uid| self.by_pod.get(uid).copied().unwrap_or(0) >= self.pod_cap.get())
        {
            return Err(Error::Capacity);
        }
        for uid in pods(metadata) {
            *self.by_pod.entry(uid).or_default() += 1;
        }
        self.entries.insert(
            stream,
            Entry {
                metadata,
                state: State::Pending,
            },
        );
        Ok(Ticket {
            instance: self.instance,
            stream,
        })
    }

    /// Complete a pending inbound authorization against current snapshots.
    /// A late completion after cancellation/drain teardown cannot install a
    /// binding, and every RPC (even identical UID pairs) runs authorization.
    pub fn authorize(
        &mut self,
        ticket: Ticket,
        authority: &impl Authority,
        request: &Parts,
    ) -> Result<&Binding, Error> {
        if self.contract.role != Role::Server {
            return Err(Error::Direction);
        }
        let entry = self.entry(ticket)?;
        if !matches!(entry.state, State::Pending) {
            return Err(Error::Cancelled);
        }
        let metadata = entry.metadata;
        let result = self.resolve(metadata, authority, request);
        match result {
            Ok(binding) => {
                self.entries
                    .get_mut(&ticket.stream)
                    .expect("reserved")
                    .state = State::Active(binding)
            }
            Err(error) => {
                self.entries
                    .get_mut(&ticket.stream)
                    .expect("reserved")
                    .state = State::Retiring(None);
                return Err(error);
            }
        }
        self.binding(ticket)
    }

    fn resolve(
        &self,
        metadata: Metadata,
        authority: &impl Authority,
        request: &Parts,
    ) -> Result<Binding, Error> {
        let source = authority
            .workload(metadata.source)
            .ok_or(Error::UnknownWorkload)?;
        let destination = authority
            .workload(metadata.destination)
            .ok_or(Error::UnknownWorkload)?;
        if source.uid != metadata.source
            || destination.uid != metadata.destination
            || source.node != self.contract.peer_node
            || destination.node != self.contract.local_node
        {
            return Err(Error::Placement);
        }
        let registration = authority
            .registration(metadata.destination, metadata.port, self.contract.owner)
            .ok_or(Error::Registration)?;
        if !registration.is_active()
            || registration.uid != metadata.destination
            || registration.address != SocketAddr::new(destination.ip, metadata.port.get())
            || registration.owner != self.contract.owner
        {
            return Err(Error::Registration);
        }
        let binding = Binding {
            source,
            destination,
            registration,
        };
        authority.authorize(&binding, request)?;
        if !binding.registration.is_active() {
            return Err(Error::Registration);
        }
        Ok(binding)
    }

    fn entry(&self, ticket: Ticket) -> Result<&Entry, Error> {
        if ticket.instance != self.instance {
            return Err(Error::Stale);
        }
        self.entries.get(&ticket.stream).ok_or(Error::Stale)
    }
    pub fn binding(&self, ticket: Ticket) -> Result<&Binding, Error> {
        match &self.entry(ticket)?.state {
            State::Active(binding) if binding.registration.is_active() => Ok(binding),
            State::Active(_) => Err(Error::Registration),
            _ => Err(Error::Cancelled),
        }
    }
    /// RST, normal completion and revocation all stop admission to this RPC.
    /// Keep its quotas and registration pinned while external references drain.
    pub fn retire(&mut self, ticket: Ticket) -> Result<(), Error> {
        self.entry(ticket)?;
        let entry = self.entries.get_mut(&ticket.stream).expect("checked");
        let state = std::mem::replace(&mut entry.state, State::Retiring(None));
        entry.state = State::Retiring(match state {
            State::Active(binding) => Some(binding),
            State::Retiring(binding) => binding,
            State::Pending => None,
        });
        Ok(())
    }
    /// The adapter calls this only after body/reader/DMA references are fenced.
    /// Timeouts alone are not a fence and must leave the entry in quarantine.
    pub fn release(&mut self, ticket: Ticket) -> Result<(), Error> {
        if !matches!(self.entry(ticket)?.state, State::Retiring(_)) {
            return Err(Error::Active);
        }
        let entry = self.entries.remove(&ticket.stream).expect("checked");
        for uid in pods(entry.metadata) {
            let count = self.by_pod.get_mut(&uid).expect("charged");
            *count -= 1;
            if *count == 0 {
                self.by_pod.remove(&uid);
            }
        }
        Ok(())
    }
    pub fn close(&mut self) -> Result<(), Error> {
        if self.phase != Phase::Draining || !self.entries.is_empty() {
            return Err(Error::Active);
        }
        self.phase = Phase::Closed;
        Ok(())
    }
}
fn pods(metadata: Metadata) -> impl Iterator<Item = PodUid> {
    std::iter::once(metadata.source)
        .chain((metadata.destination != metadata.source).then_some(metadata.destination))
}

/// One registry per ARM worker, keyed only by authenticated peer node. Pods,
/// endpoints and RPC concurrency never add another H2 on an existing lane.
pub struct Pool {
    owner: u16,
    max_peers: NonZeroUsize,
    rpc_cap: NonZeroUsize,
    pod_cap: NonZeroUsize,
    lanes: HashMap<Arc<str>, Lane>,
    identity: Option<(Arc<str>, Arc<str>, NonZeroU16)>,
    required: Option<HashSet<Arc<str>>>,
}
impl Pool {
    pub fn new(
        owner: u16,
        max_peers: NonZeroUsize,
        rpc_cap: NonZeroUsize,
        pod_cap: NonZeroUsize,
    ) -> Result<Self, Error> {
        if owner >= 16 {
            return Err(Error::Owner);
        }
        Ok(Self {
            owner,
            max_peers,
            rpc_cap,
            pod_cap,
            lanes: HashMap::new(),
            identity: None,
            required: None,
        })
    }
    /// Control-plane operation, never lazy-created by an RPC. Instance IDs
    /// increase across lane replacement so stale async tickets cannot match.
    pub fn prepare(&mut self, negotiated: Negotiated) -> Result<&mut Lane, Error> {
        let contract = negotiated.0;
        if self
            .required
            .as_ref()
            .is_some_and(|required| !required.contains(&contract.peer_node))
        {
            return Err(Error::Contract);
        }
        if contract.owner != self.owner {
            return Err(Error::Owner);
        }
        let identity = (
            contract.cluster.clone(),
            contract.local_node.clone(),
            contract.workers,
        );
        if self.identity.as_ref().is_some_and(|held| *held != identity) {
            return Err(Error::Contract);
        }
        if self.lanes.contains_key(&contract.peer_node) {
            return Err(Error::DuplicateLane);
        }
        if self.lanes.len() >= self.max_peers.get() {
            return Err(Error::Capacity);
        }
        let instance = NonZeroU64::new(
            NEXT_INSTANCE
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
                .map_err(|_| Error::Capacity)?,
        )
        .expect("nonzero setup counter");
        self.identity = Some(identity);
        let peer = contract.peer_node.clone();
        self.lanes.insert(
            peer.clone(),
            Lane {
                contract,
                instance,
                phase: Phase::Preparing,
                highest_stream: 0,
                h2_claimed: false,
                h2_ready: Arc::new(AtomicBool::new(false)),
                entries: HashMap::new(),
                by_pod: HashMap::new(),
                rpc_cap: self.rpc_cap,
                pod_cap: self.pod_cap,
            },
        );
        Ok(self.lanes.get_mut(&peer).expect("inserted"))
    }
    pub fn lane(&mut self, peer: &str) -> Result<&mut Lane, Error> {
        self.lanes.get_mut(peer).ok_or(Error::NotReady)
    }

    /// Configure the deployment's entire required set before preparation.
    /// An unknown/unprepared required peer continues to hold readiness false.
    pub fn require_peers(
        &mut self,
        peers: impl IntoIterator<Item = Arc<str>>,
    ) -> Result<(), Error> {
        if self.required.is_some() || !self.lanes.is_empty() {
            return Err(Error::Contract);
        }
        let mut required = HashSet::new();
        for peer in peers {
            if peer.is_empty() || !required.insert(peer) || required.len() > self.max_peers.get() {
                return Err(Error::Contract);
            }
        }
        self.required = Some(required);
        Ok(())
    }

    pub fn transport_ready(&self) -> bool {
        self.required.as_ref().is_some_and(|required| {
            required.iter().all(|peer| {
                self.lanes
                    .get(peer)
                    .is_some_and(|lane| lane.phase == Phase::Ready)
            })
        })
    }
    pub fn len(&self) -> usize {
        self.lanes.len()
    }
    pub fn is_empty(&self) -> bool {
        self.lanes.is_empty()
    }
    /// Call after successful carrier/QP and parser fences. A closed H2 alone
    /// is insufficient evidence that NIC references are gone.
    pub fn remove_fenced(&mut self, peer: &str) -> Result<(), Error> {
        let lane = self.lanes.get(peer).ok_or(Error::NotReady)?;
        if lane.phase != Phase::Closed || !lane.entries.is_empty() {
            return Err(Error::Active);
        }
        self.lanes.remove(peer);
        Ok(())
    }
}
