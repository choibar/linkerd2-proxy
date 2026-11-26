//! Active RPC budgets shared by every peer on one worker. Permits remain held
//! through body/IO retirement. Idle Pod/peer entries are removed on last drop.
use dmesh_node_pool::wire::PodUid;
use std::{
    cell::RefCell,
    collections::HashMap,
    sync::{Arc, Mutex},
};

const WORKER: usize = 128;
const PEER: usize = 64;
const POD: usize = 16;
#[derive(Default)]
struct Counts {
    total: usize,
    peers: HashMap<String, usize>,
    sources: HashMap<PodUid, usize>,
    destinations: HashMap<PodUid, usize>,
}
#[derive(Clone, Default)]
struct Budget(Arc<Mutex<Counts>>);
pub(crate) struct Permit {
    budget: Budget,
    peer: String,
    source: PodUid,
    destination: PodUid,
}
impl Budget {
    fn acquire(&self, peer: &str, source: PodUid, destination: PodUid) -> Option<Permit> {
        let mut c = self.0.lock().unwrap();
        if c.total >= WORKER
            || c.peers.get(peer).copied().unwrap_or(0) >= PEER
            || c.sources.get(&source).copied().unwrap_or(0) >= POD
            || c.destinations.get(&destination).copied().unwrap_or(0) >= POD
        {
            return None;
        }
        c.total += 1;
        *c.peers.entry(peer.into()).or_default() += 1;
        *c.sources.entry(source).or_default() += 1;
        *c.destinations.entry(destination).or_default() += 1;
        Some(Permit {
            budget: self.clone(),
            peer: peer.into(),
            source,
            destination,
        })
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        fn release<K: Eq + std::hash::Hash>(map: &mut HashMap<K, usize>, key: &K) {
            let count = map.get_mut(key).expect("live RPC budget");
            *count -= 1;
            if *count == 0 {
                map.remove(key);
            }
        }
        let mut c = self.budget.0.lock().unwrap();
        c.total -= 1;
        release(&mut c.peers, &self.peer);
        release(&mut c.sources, &self.source);
        release(&mut c.destinations, &self.destination);
    }
}
thread_local! { static LOCAL: RefCell<Budget> = RefCell::new(Budget::default()); }
pub(crate) fn acquire(peer: &str, source: PodUid, destination: PodUid) -> Option<Permit> {
    LOCAL.with(|b| b.borrow().acquire(peer, source, destination))
}
#[cfg(test)]
mod tests {
    use super::*;
    fn uid(n: usize) -> PodUid {
        format!("00000000-0000-0000-0000-{n:012x}").parse().unwrap()
    }
    #[test]
    fn saturated_peer_cannot_take_other_peers_worker_capacity() {
        let b = Budget::default();
        let mut permits = Vec::new();
        for i in 0..PEER {
            permits.push(b.acquire("a", uid(i), uid(i + 100)).unwrap());
        }
        assert!(b.acquire("a", uid(300), uid(400)).is_none());
        for i in 0..PEER {
            permits.push(b.acquire("b", uid(i + 500), uid(i + 600)).unwrap());
        }
        assert!(b.acquire("c", uid(800), uid(900)).is_none());
        permits.pop();
        assert!(b.acquire("c", uid(800), uid(900)).is_some());
        drop(permits);
        let counts = b.0.lock().unwrap();
        assert_eq!(counts.total, 0);
        assert!(
            counts.peers.is_empty() && counts.sources.is_empty() && counts.destinations.is_empty()
        );
    }
    #[test]
    fn pod_caps_span_peers_and_release_only_after_last_reference() {
        let b = Budget::default();
        let permits: Vec<_> = (0..POD)
            .map(|i| b.acquire("a", uid(1), uid(i + 100)).unwrap())
            .collect();
        assert!(b.acquire("b", uid(1), uid(300)).is_none());
        assert!(b.acquire("b", uid(2), uid(300)).is_some());
        let held = Arc::new(permits);
        let body = held.clone();
        drop(held);
        assert!(b.acquire("b", uid(1), uid(301)).is_none());
        drop(body);
        let permits: Vec<_> = (0..POD)
            .map(|i| b.acquire("a", uid(i + 100), uid(2)).unwrap())
            .collect();
        assert!(b.acquire("b", uid(400), uid(2)).is_none());
        assert!(b.acquire("b", uid(400), uid(3)).is_some());
        drop(permits);
    }
    #[test]
    fn workers_have_independent_capacity() {
        let a = Budget::default();
        let b = Budget::default();
        let _held: Vec<_> = (0..POD)
            .map(|_| a.acquire("peer", uid(1), uid(2)).unwrap())
            .collect();
        assert!(a.acquire("peer", uid(1), uid(2)).is_none());
        assert!(b.acquire("peer", uid(1), uid(2)).is_some());
    }
}
