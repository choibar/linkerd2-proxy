//! The proxy's end of the DMA data path: flows of host processes, which the DPU
//! library (`src/transport` of the DPUMesh repository) delivers, become
//! connections that Linkerd's stacks serve.
//!
//! - [`worker`](Worker): the C interface.
//! - [`driver`](Driver): the loop that serves one worker's flows.
//! - [`io`](DmeshIo): a flow as an `AsyncRead + AsyncWrite`.
//! - [`backend`]: the flows to services on this node, which the outbound
//!   connector takes instead of dialing TCP.
//! - [`origin`]: the verified identity of a flow's Pod.
//! - [`peer`], [`node_pool`], [`node_pool_http`], [`node_backend`]: requests
//!   between nodes over RDMA.
//! - [`flowstats`], [`pmu`], `qdelay`: what is counted for placement and
//!   measurements.

pub mod backend;
mod driver;
pub mod flowstats;
mod io;
pub mod node_backend;
pub mod node_pool;
pub mod node_pool_http;
pub mod origin;
pub mod peer;
pub mod pmu;
mod qdelay;
mod worker;

pub use driver::{DmeshEvent, Driver, Registrar, Registration};
pub use io::{dmesh_io_pair, DmeshIo, DmeshIoHandle};
pub use origin::PeerOrigin;
pub use worker::{Error, FlowId, FlowKey, Worker};

/// CPUs currently allowed for this thread, in ascending order. Respect taskset
/// and offline CPUs when assigning one sharded runtime per core. Node-H2
/// reserves DMESH_CONTROL_CPU (default 0) for the dispatcher/control session.
pub fn allowed_worker_cores() -> std::io::Result<Vec<usize>> {
    let control = if std::env::var("DPUMESH_PEER_POOL").as_deref() == Ok("node-h2") {
        let cpu = std::env::var("DMESH_CONTROL_CPU")
            .unwrap_or_else(|_| "0".into())
            .parse::<usize>()
            .ok()
            .filter(|&cpu| cpu < libc::CPU_SETSIZE as usize)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "invalid DMESH_CONTROL_CPU",
                )
            })?;
        Some(cpu)
    } else {
        None
    };
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok((0..libc::CPU_SETSIZE as usize)
            .filter(|&cpu| libc::CPU_ISSET(cpu, &set) && Some(cpu) != control)
            .collect())
    }
}

/// Pin the calling OS thread to a single CPU core (sharded worker runtimes).
/// Returns false if the affinity call failed.
pub fn pin_current_thread_to_core(core: usize) -> bool {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(core, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) == 0
    }
}
