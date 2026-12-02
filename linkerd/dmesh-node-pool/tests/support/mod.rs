#![allow(dead_code)]
use dmesh_node_pool::{
    wire::{self, Metadata, PodUid},
    *,
};
use http::{request::Parts, Request};
use std::{
    cell::Cell,
    collections::HashMap,
    num::{NonZeroU64, NonZeroUsize},
    sync::Arc,
};

pub fn uid(n: u32) -> PodUid {
    format!("00112233-4455-6677-8899-{n:012x}").parse().unwrap()
}
pub fn metadata(source: u32, destination: u32, port: u16) -> Metadata {
    Metadata {
        source: uid(source),
        destination: uid(destination),
        port: port.try_into().unwrap(),
        service: uid(10),
        service_ip: "10.96.0.1".parse().unwrap(),
        service_port: port.try_into().unwrap(),
    }
}
pub fn contract() -> Contract {
    Contract {
        cluster: "cluster".into(),
        local_node: "destination".into(),
        peer_node: "source".into(),
        revision: NonZeroU64::new(1).unwrap(),
        workers: 1.try_into().unwrap(),
        owner: 0,
        role: Role::Server,
    }
}
pub fn peer(c: &Contract) -> Contract {
    Contract {
        local_node: c.peer_node.clone(),
        peer_node: c.local_node.clone(),
        role: match c.role {
            Role::Client => Role::Server,
            Role::Server => Role::Client,
        },
        ..c.clone()
    }
}
pub fn negotiated(c: Contract) -> Negotiated {
    c.negotiate(&peer(&c), wire::ALPN, wire::VERSION).unwrap()
}
pub fn pool(rpcs: usize, per_pod: usize) -> Pool {
    Pool::new(
        0,
        NonZeroUsize::new(2).unwrap(),
        rpcs.try_into().unwrap(),
        per_pod.try_into().unwrap(),
    )
    .unwrap()
}
pub fn ready(lane: &mut Lane) {
    let permit = lane.claim_h2().unwrap();
    let mut remote = Pool::new(
        lane.contract().owner,
        2.try_into().unwrap(),
        4.try_into().unwrap(),
        4.try_into().unwrap(),
    )
    .unwrap();
    let other = remote
        .prepare(negotiated(peer(lane.contract())))
        .unwrap()
        .claim_h2()
        .unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let (a, b) = tokio::io::duplex(4096);
            match lane.contract().role {
                Role::Server => {
                    let (a, b) = tokio::join!(
                        permit.server(a, Default::default()),
                        other.client(b, Default::default())
                    );
                    let _a = a.unwrap();
                    let _b = b.unwrap();
                }
                Role::Client => {
                    let (a, b) = tokio::join!(
                        permit.client(a, Default::default()),
                        other.server(b, Default::default())
                    );
                    let _a = a.unwrap();
                    let _b = b.unwrap();
                }
            }
        });
    lane.ready().unwrap();
}
pub fn request(path: &str) -> Parts {
    Request::builder()
        .uri(path)
        .body(())
        .unwrap()
        .into_parts()
        .0
}
pub struct View {
    pub pods: HashMap<PodUid, Workload>,
    pub registrations: HashMap<(PodUid, u16, u16), Arc<LocalRegistration>>,
    pub policies: Cell<usize>,
}
impl View {
    pub fn new() -> Self {
        let mut view = Self {
            pods: HashMap::new(),
            registrations: HashMap::new(),
            policies: Cell::new(0),
        };
        for (id, node, ip) in [
            (1, "source", "10.0.1.1"),
            (2, "source", "10.0.1.2"),
            (3, "destination", "10.0.2.3"),
            (4, "destination", "10.0.2.4"),
        ] {
            view.pods.insert(
                uid(id),
                Workload {
                    uid: uid(id),
                    node: node.into(),
                    namespace: "test".into(),
                    service_account: format!("caller-{id}").into(),
                    ip: ip.parse().unwrap(),
                },
            );
        }
        view.register(3, 8080, 0, 1);
        view.register(4, 9090, 0, 1);
        view
    }
    pub fn register(
        &mut self,
        id: u32,
        port: u16,
        owner: u16,
        generation: u64,
    ) -> Arc<LocalRegistration> {
        let registration = Arc::new(LocalRegistration::new(
            uid(id),
            (self.pods[&uid(id)].ip, port).into(),
            owner,
            RegistrationId {
                session: 1.try_into().unwrap(),
                epoch: 1.try_into().unwrap(),
                generation: generation.try_into().unwrap(),
            },
        ));
        self.registrations
            .insert((uid(id), port, owner), registration.clone());
        registration
    }
}
impl Authority for View {
    fn workload(&self, uid: PodUid) -> Option<Workload> {
        self.pods.get(&uid).cloned()
    }
    fn registration(
        &self,
        uid: PodUid,
        port: std::num::NonZeroU16,
        owner: u16,
    ) -> Option<Arc<LocalRegistration>> {
        self.registrations.get(&(uid, port.get(), owner)).cloned()
    }
    fn authorize(&self, binding: &Binding, request: &Parts) -> Result<(), Error> {
        self.policies.set(self.policies.get() + 1);
        assert_eq!(binding.source.ip, self.pods[&binding.source.uid].ip);
        assert!(!request.headers.contains_key(wire::SOURCE));
        assert!(!request.headers.contains_key(wire::DESTINATION));
        if request.uri.path() == "/deny" {
            return Err(Error::Denied);
        }
        Ok(())
    }
}
