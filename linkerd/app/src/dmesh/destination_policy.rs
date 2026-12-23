//! Finds the inbound policy of the Pod a DMA flow goes to.
//!
//! A sidecar asks the policy controller for the policy of the one Pod it runs
//! in. This proxy is the inbound enforcement point of every destination it
//! serves, so it learns each destination's Pod from the destination service and
//! keeps one policy store per destination.
use futures::StreamExt;
use linkerd_app_core::{
    profiles,
    proxy::{
        api_resolve::{ConcreteAddr, Metadata},
        core::{Resolve, Update},
    },
    transport::addrs::OrigDstAddr,
    Error,
};
use linkerd_app_inbound::policy::{AllowPolicy, GetPolicy};
use linkerd_app_outbound::http::labeled_pod_workload;
use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::watch;
use tracing::{debug, info, warn};

/// How long a flow waits for its destination's Pod to be learned.
const LOOKUP_TIMEOUT: Duration = Duration::from_millis(500);

/// How long the answer of an ended lookup is kept.
const LOOKUP_LIFETIME: Duration = Duration::from_secs(5);

/// Policy stores kept for node RPC bindings; past this, one is dropped.
const BOUND_STORES_MAX: usize = 128;

/// Looks up inbound policy by the endpoint outbound routing selected and its
/// Pod workload from discovery. Without a workload the address is a flow's
/// original destination, whose Pod is looked up first.
pub type DmeshGetPolicy =
    Arc<dyn Fn(OrigDstAddr, Option<DmeshPolicyWorkload>) -> DmeshPolicyFuture + Send + Sync>;

pub type DmeshPolicyFuture = Pin<Box<dyn Future<Output = DmeshInbound> + Send>>;

/// A selected Pod's policy workload. Node RPCs also carry the verified
/// Service/Pod binding, which keeps their policy watches apart when an identity
/// is replaced.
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

/// The inbound role a DMA connection gets from its destination.
pub enum DmeshInbound {
    /// The destination Pod's inbound policy.
    Policy(AllowPolicy),
    /// The destination is outside the mesh, which has no inbound policy.
    Unmeshed,
    /// The destination's Pod could not be learned: the connection is refused.
    Unknown,
}

/// The policies of one workload, by address.
pub type PolicyStore = Arc<dyn GetPolicy + Send + Sync>;

/// Builds the lookup. `new_store` makes the policy store of a workload.
pub fn destination_policies<P, R>(
    profiles: P,
    resolve: R,
    new_store: impl Fn(Arc<str>) -> PolicyStore + Send + Sync + 'static,
) -> DmeshGetPolicy
where
    P: profiles::GetProfile<Error = Error>,
    R: Resolve<ConcreteAddr, Endpoint = Metadata, Error = Error>,
{
    let policies = Arc::new(DestinationPolicies {
        listed_workloads: listed_workloads_from_env(),
        destinations: Destinations {
            profiles,
            resolve,
            lookups: Default::default(),
        },
        stores: PolicyStores {
            new_store,
            stores: Default::default(),
        },
    });
    Arc::new(move |dst, selected| {
        let policies = policies.clone();
        Box::pin(async move { policies.get(dst, selected).await })
    })
}

struct DestinationPolicies<P, R, F> {
    listed_workloads: HashMap<IpAddr, Arc<str>>,
    destinations: Destinations<P, R>,
    stores: PolicyStores<F>,
}

impl<P, R, F> DestinationPolicies<P, R, F>
where
    P: profiles::GetProfile<Error = Error>,
    R: Resolve<ConcreteAddr, Endpoint = Metadata, Error = Error>,
    F: Fn(Arc<str>) -> PolicyStore,
{
    async fn get(&self, dst: OrigDstAddr, selected: Option<DmeshPolicyWorkload>) -> DmeshInbound {
        // A binding is signed for one Pod: no list entry replaces its workload.
        let binding = selected.as_ref().and_then(|pod| pod.binding.clone());
        let listed = match binding {
            Some(_) => None,
            None => self.listed_workloads.get(&dst.ip()).cloned(),
        };
        let destination = match selected {
            // An endpoint chosen by routing already is one Pod and its port.
            Some(pod) => Destination::Pod(dst, pod.workload),
            None => self.destinations.find(dst).await,
        };
        let (address, workload) = match (destination, listed) {
            (Destination::Pod(address, workload), listed) => (address, listed.unwrap_or(workload)),
            (_, Some(listed)) => (dst, listed),
            (Destination::Unmeshed, None) => return DmeshInbound::Unmeshed,
            (Destination::Unknown, None) => return DmeshInbound::Unknown,
        };
        let store = self.stores.get((dst, binding), address, workload);
        DmeshInbound::Policy(store.get_policy(address))
    }
}

/// One store per destination, of its current workload: a rollout replaces the
/// store, so the policy watches of the old Pod end with it.
struct PolicyStores<F> {
    new_store: F,
    stores: Mutex<HashMap<StoreKey, (Arc<str>, PolicyStore)>>,
}

/// A destination, and the binding when a node RPC goes to it.
type StoreKey = (OrigDstAddr, Option<Arc<str>>);

impl<F: Fn(Arc<str>) -> PolicyStore> PolicyStores<F> {
    fn get(&self, key: StoreKey, address: OrigDstAddr, workload: Arc<str>) -> PolicyStore {
        let mut stores = self.stores.lock().expect("policy stores");
        if let Some((current, store)) = stores.get(&key) {
            if *current == workload {
                return store.clone();
            }
        }
        if key.1.is_some() && stores.len() >= BOUND_STORES_MAX {
            let bound = stores.keys().find(|(_, binding)| binding.is_some());
            if let Some(bound) = bound.cloned() {
                stores.remove(&bound);
            }
        }
        info!(
            policy_dst = %address,
            service_binding = ?key.1,
            policy_workload = %workload,
            "dmesh inbound policy watch"
        );
        let store = (self.new_store)(workload.clone());
        stores.insert(key, (workload, store.clone()));
        store
    }
}

/// The workloads given instead of the Pods discovery finds:
/// `DMESH_INBOUND_WORKLOADS` names a file with one
/// `<destination IPv4> <policy workload>` pair per line, the workload as the
/// policy controller takes it (`{"ns":"<namespace>","pod":"<pod>"}`).
fn listed_workloads_from_env() -> HashMap<IpAddr, Arc<str>> {
    let mut workloads = HashMap::new();
    let Some(path) = std::env::var_os("DMESH_INBOUND_WORKLOADS") else {
        return workloads;
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) => {
            warn!(
                ?path,
                %error,
                "DMESH_INBOUND_WORKLOADS is unreadable; no destination's workload is overridden"
            );
            return workloads;
        }
    };
    for line in text.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((ip, workload)) = line.split_once(char::is_whitespace) else {
            warn!(%line, "DMESH_INBOUND_WORKLOADS: expected '<ip> <workload>'");
            continue;
        };
        match ip.parse() {
            Ok(ip) => {
                workloads.insert(ip, workload.trim().into());
            }
            Err(error) => warn!(%line, %error, "DMESH_INBOUND_WORKLOADS: bad address"),
        }
    }
    info!(
        destinations = workloads.len(),
        "dmesh inbound policy workloads loaded"
    );
    workloads
}

/// What the destination service tells about a flow's destination.
#[derive(Clone)]
enum Destination {
    /// The address and workload a Pod's policy is kept under.
    Pod(OrigDstAddr, Arc<str>),
    /// An address outside the mesh.
    Unmeshed,
    /// Not known in time, or the lookup failed.
    Unknown,
}

/// `None` until the destination service first answered.
type Lookup = watch::Receiver<Option<Destination>>;

/// Maps a flow's original destination to its Pod: the workload and port the
/// policy controller keeps the Pod's inbound policy under.
///
/// A client dials a Service (`ClusterIP:port`). Its Pods serve the Service's
/// `targetPort`, which is the port of the endpoints the destination service
/// resolves for the Service's name (its profile's logical address), and each
/// endpoint is labelled with its Pod's namespace and name. An address without a
/// logical name is a Pod IP, whose profile endpoint is the Pod and which already
/// has the Pod's port, or an address outside the mesh.
struct Destinations<P, R> {
    profiles: P,
    resolve: R,
    /// Each destination is watched from the first flow to it.
    lookups: Mutex<HashMap<OrigDstAddr, (Instant, Lookup)>>,
}

impl<P, R> Destinations<P, R>
where
    P: profiles::GetProfile<Error = Error>,
    R: Resolve<ConcreteAddr, Endpoint = Metadata, Error = Error>,
{
    /// A lookup whose watch has ended is redone by a later flow: at once when it
    /// failed, after `LOOKUP_LIFETIME` otherwise, so a Service the destination
    /// service did not know yet is not taken for outside the mesh for good.
    async fn find(&self, dst: OrigDstAddr) -> Destination {
        let mut lookup = {
            let mut lookups = self.lookups.lock().expect("destination lookups");
            let (since, lookup) = lookups
                .entry(dst)
                .or_insert_with(|| (Instant::now(), self.watch(dst)));
            let has_ended = lookup.has_changed().is_err();
            let has_failed = matches!(*lookup.borrow(), Some(Destination::Unknown));
            if has_ended && (has_failed || since.elapsed() >= LOOKUP_LIFETIME) {
                *since = Instant::now();
                *lookup = self.watch(dst);
            }
            lookup.clone()
        };
        let answer = tokio::time::timeout(LOOKUP_TIMEOUT, lookup.wait_for(Option::is_some)).await;
        match answer {
            Ok(Ok(destination)) => destination.clone().unwrap_or(Destination::Unknown),
            _ => Destination::Unknown,
        }
    }

    fn watch(&self, dst: OrigDstAddr) -> Lookup {
        let (found, lookup) = watch::channel(None);
        let (profiles, resolve) = (self.profiles.clone(), self.resolve.clone());
        tokio::spawn(watch_destination(profiles, resolve, dst, found));
        lookup
    }
}

/// Reports `dst`'s Pod, and follows it while `dst` is a Service. Pods behind one
/// Service share their policy, so any one of them will do.
async fn watch_destination<P, R>(
    mut profiles: P,
    resolve: R,
    dst: OrigDstAddr,
    found: watch::Sender<Option<Destination>>,
) where
    P: profiles::GetProfile<Error = Error>,
    R: Resolve<ConcreteAddr, Endpoint = Metadata, Error = Error>,
{
    let at_port = |port, workload| match workload {
        Some(workload) => Destination::Pod(OrigDstAddr(SocketAddr::new(dst.ip(), port)), workload),
        None => Destination::Unmeshed,
    };

    let lookup = profiles::LookupAddr(dst.0.into());
    let profile = match profiles.get_profile(lookup).await {
        Ok(Some(profile)) => profile,
        // The destination service rejects the address.
        Ok(None) => {
            found.send_replace(Some(Destination::Unmeshed));
            return;
        }
        Err(_) => {
            found.send_replace(Some(Destination::Unknown));
            return;
        }
    };
    let Some(profiles::LogicalAddr(service)) = profile.logical_addr() else {
        let workload = profile
            .endpoint()
            .and_then(|(_, metadata)| labeled_pod_workload(&metadata.labels()));
        found.send_replace(Some(at_port(dst.port(), workload)));
        return;
    };
    let Ok(endpoints) = resolve.resolve(ConcreteAddr(service.clone())).await else {
        found.send_replace(Some(Destination::Unknown));
        return;
    };

    let mut endpoints = std::pin::pin!(endpoints);
    // Every current endpoint, so a removed Pod is not kept while others remain.
    let mut pods = BTreeMap::new();
    let with_workload = |(address, metadata): (SocketAddr, Metadata)| {
        (address, labeled_pod_workload(&metadata.labels()))
    };
    while let Some(Ok(update)) = endpoints.next().await {
        match update {
            Update::Reset(added) => {
                pods.clear();
                pods.extend(added.into_iter().map(with_workload));
            }
            Update::Add(added) => pods.extend(added.into_iter().map(with_workload)),
            Update::Remove(removed) => {
                for address in &removed {
                    pods.remove(address);
                }
            }
            Update::DoesNotExist => pods.clear(),
        }
        // With no endpoints left the last Pod stays: its successor most likely
        // shares its policy.
        if let Some((address, workload)) = pods.first_key_value() {
            debug!(%dst, %service, port = address.port(), ?workload, "dmesh inbound policy pod");
            found.send_replace(Some(at_port(address.port(), workload.clone())));
        }
    }
    if found.borrow().is_none() {
        found.send_replace(Some(Destination::Unknown));
    }
}
