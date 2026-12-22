//! The client connections' request counters, by worker and slot. The acceptor
//! registers them and the HTTP layer counts (`linkerd_proxy_http::flow_stats`);
//! the driver hands them to the dispatcher, whose placement uses them.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex, OnceLock,
    },
};

/// Cumulative, in the order of `struct dmesh_flow_counters`: requests, CPU ns,
/// residence ns, backend ns, instructions.
pub type Counters = [AtomicU64; 5];
pub(crate) const INSTRUCTIONS: usize = 4;

type Registry = Mutex<HashMap<(usize, usize), Arc<Counters>>>;

fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

pub fn register(worker: usize, slot: usize, counters: Arc<Counters>) {
    registry().lock().unwrap().insert((worker, slot), counters);
}

/// The connection closed. A later connection's counters on the slot stay.
pub fn unregister(worker: usize, slot: usize, counters: &Arc<Counters>) {
    let mut registry = registry().lock().unwrap();
    if registry
        .get(&(worker, slot))
        .is_some_and(|current| Arc::ptr_eq(current, counters))
    {
        registry.remove(&(worker, slot));
    }
}

/// The worker's slots with their counters' current values.
pub fn snapshot(worker: usize) -> Vec<(usize, [u64; 5])> {
    registry()
        .lock()
        .unwrap()
        .iter()
        .filter(|((owner, _), _)| *owner == worker)
        .map(|((_, slot), counters)| {
            let values = std::array::from_fn(|i| counters[i].load(Relaxed));
            (*slot, values)
        })
        .collect()
}
