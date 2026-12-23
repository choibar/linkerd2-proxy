//! The DPU library's worker, one method per function of
//! `src/transport/dpu/worker_api.h`, where each function is described.

use std::{
    ffi::{c_char, c_int, CStr, CString, NulError},
    fmt,
    net::{Ipv4Addr, SocketAddrV4},
    ptr::NonNull,
};

use crate::origin::{PeerOrigin, WireOrigin};

/// `struct dmesh_worker`
#[repr(C)]
pub(crate) struct RawWorker {
    _opaque: [u8; 0],
}

/// `struct dmesh_flow_key`: names one flow for as long as the process lives.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FlowKey {
    pub session_id: u64,
    pub session_epoch: u64,
    pub flow_id: u32,
    pub generation: u32,
}

/// `struct dmesh_flow_identity`
#[repr(C)]
struct RawIdentity {
    src_ip: u32,
    dst_ip: u32,
    src_port: u16,
    dst_port: u16,
    mode: u32,
    src_workload: [c_char; 64],
}
const FLOW_BACKEND: u32 = 1;

/// `struct dmesh_worker_counters`
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counters {
    pub received_copies: u64,
    pub received_bytes: u64,
}

const DOCA_SUCCESS: c_int = 0;
const DOCA_ERROR_SHUTDOWN: c_int = 10;

extern "C" {
    fn doca_error_get_name(error: c_int) -> *const c_char;
    fn doca_error_get_descr(error: c_int) -> *const c_char;

    fn dmesh_workers_create(
        device_pci: *const c_char,
        representor_pci: *const c_char,
        server_name: *const c_char,
        count: u32,
        workers: *mut *mut RawWorker,
    ) -> c_int;
    fn dmesh_worker_stop(worker: *mut RawWorker);
    fn dmesh_worker_start(worker: *mut RawWorker) -> c_int;
    fn dmesh_worker_index(worker: *const RawWorker) -> u32;
    fn dmesh_worker_fd(worker: *const RawWorker) -> c_int;
    fn dmesh_worker_arm(worker: *mut RawWorker) -> c_int;
    fn dmesh_worker_drain(worker: *mut RawWorker, budget: c_int) -> c_int;
    fn dmesh_worker_advance(worker: *mut RawWorker);
    fn dmesh_worker_get_counters(worker: *const RawWorker) -> Counters;
    fn dmesh_worker_request_backend(worker: *mut RawWorker, ip: u32, port: u16) -> c_int;
    fn dmesh_listener_known(ip: u32, port: u16) -> bool;

    fn dmesh_worker_slots() -> u32;
    fn dmesh_conn_get_state(worker: *const RawWorker, slot: u32) -> c_int;
    fn dmesh_conn_get_key(worker: *const RawWorker, slot: u32) -> FlowKey;
    fn dmesh_conn_get_identity(worker: *const RawWorker, slot: u32) -> *const RawIdentity;
    fn dmesh_conn_get_origin(worker: *mut RawWorker, slot: u32, origin: *mut WireOrigin) -> c_int;
    fn dmesh_conn_readers_detached(worker: *mut RawWorker, slot: u32);

    fn dmesh_conn_forward_staging(
        worker: *const RawWorker,
        slot: u32,
        bytes: *mut usize,
    ) -> *const u8;
    fn dmesh_conn_receive(
        worker: *mut RawWorker,
        slot: u32,
        offset: *mut u32,
        bytes: *mut u32,
    ) -> c_int;
    fn dmesh_conn_release(worker: *mut RawWorker, slot: u32, offset: u32);

    fn dmesh_conn_reverse_staging(
        worker: *const RawWorker,
        slot: u32,
        bytes: *mut usize,
    ) -> *mut u8;
    fn dmesh_conn_send(worker: *mut RawWorker, slot: u32, offset: u32, bytes: u32) -> i64;
    fn dmesh_conn_sent_bytes(worker: *mut RawWorker, slot: u32, bytes: *mut u64) -> c_int;
    fn dmesh_conn_end_stream(worker: *mut RawWorker, slot: u32) -> c_int;

    fn dmesh_conn_report_counters(worker: *mut RawWorker, slot: u32, counters: *const [u64; 5]);
    fn dmesh_worker_load_period_ms(worker: *const RawWorker) -> u64;
    fn dmesh_worker_report_load(worker: *mut RawWorker, instructions_per_second: u64);
    fn dmesh_worker_take_migration(worker: *mut RawWorker) -> i32;
}

/// `enum dmesh_conn_state`
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnState {
    Free,
    Opening,
    Running,
    Error,
    Closing,
}

impl ConnState {
    fn from_raw(state: c_int) -> Self {
        match state {
            0 => Self::Free,
            1 => Self::Opening,
            2 => Self::Running,
            3 => Self::Error,
            4 => Self::Closing,
            _ => unreachable!("dmesh_conn_state {state}"),
        }
    }
}

/// What the DMA path knows of a flow in place of a TCP connection's headers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlowId {
    pub key: FlowKey,
    pub worker: usize,
    pub src: SocketAddrV4,
    /// The original destination, which is what the outbound stack routes by.
    pub dst: SocketAddrV4,
    /// The workload the host process says it is; empty when `origin` is known.
    pub workload: String,
    /// The Pod whose registration the DPU verified, when it verifies them.
    pub origin: Option<PeerOrigin>,
    /// The host process provides the service at `dst`: the connector reaches it
    /// through this flow. Otherwise the proxy serves the flow.
    pub is_backend: bool,
}

/// What `Worker::receive` found.
pub(crate) enum Received {
    /// A range of the forward staging.
    Bytes {
        offset: u32,
        len: u32,
    },
    Nothing,
    EndOfStream,
}

/// A data worker. It belongs to one thread, which alone calls its methods.
#[derive(Debug)]
pub struct Worker(NonNull<RawWorker>);

// SAFETY: the C worker has no thread affinity before `start`, and afterwards all
// access goes through the one owner of this value.
unsafe impl Send for Worker {}

impl Worker {
    /// Opens the endpoints that host processes connect to, starts the dispatcher
    /// that places their flows, and returns `count` workers.
    pub fn create_all(
        device_pci: &str,
        representor_pci: &str,
        server_name: &str,
        count: usize,
    ) -> Result<Vec<Self>, Error> {
        let device_pci = CString::new(device_pci)?;
        let representor_pci = CString::new(representor_pci)?;
        let server_name = CString::new(server_name)?;
        let mut workers = vec![std::ptr::null_mut(); count];
        check(unsafe {
            dmesh_workers_create(
                device_pci.as_ptr(),
                representor_pci.as_ptr(),
                server_name.as_ptr(),
                count as u32,
                workers.as_mut_ptr(),
            )
        })?;
        Ok(workers
            .into_iter()
            .map(|worker| Self(NonNull::new(worker).expect("created worker")))
            .collect())
    }

    pub(crate) fn raw(&self) -> *mut RawWorker {
        self.0.as_ptr()
    }

    pub(crate) fn start(&mut self) -> Result<(), Error> {
        check(unsafe { dmesh_worker_start(self.raw()) })
    }

    pub(crate) fn index(&self) -> usize {
        unsafe { dmesh_worker_index(self.raw()) as usize }
    }

    pub(crate) fn fd(&self) -> c_int {
        unsafe { dmesh_worker_fd(self.raw()) }
    }

    pub(crate) fn arm(&mut self) -> Result<(), Error> {
        check(unsafe { dmesh_worker_arm(self.raw()) })
    }

    pub(crate) fn drain(&mut self, budget: i32) -> i32 {
        unsafe { dmesh_worker_drain(self.raw(), budget) }
    }

    pub(crate) fn advance(&mut self) {
        unsafe { dmesh_worker_advance(self.raw()) }
    }

    pub(crate) fn counters(&self) -> Counters {
        unsafe { dmesh_worker_get_counters(self.raw()) }
    }

    pub(crate) fn request_backend(&mut self, addr: SocketAddrV4) -> Result<(), Error> {
        check(unsafe {
            dmesh_worker_request_backend(self.raw(), network_order(addr.ip()), addr.port())
        })
    }

    pub(crate) fn load_period_ms(&self) -> u64 {
        unsafe { dmesh_worker_load_period_ms(self.raw()) }
    }

    pub(crate) fn report_load(&mut self, instructions_per_second: u64) {
        unsafe { dmesh_worker_report_load(self.raw(), instructions_per_second) }
    }

    /// The next slot whose client should reconnect, each returned once.
    pub(crate) fn take_migration(&mut self) -> Option<usize> {
        usize::try_from(unsafe { dmesh_worker_take_migration(self.raw()) }).ok()
    }

    pub(crate) fn slots() -> usize {
        unsafe { dmesh_worker_slots() as usize }
    }

    pub(crate) fn state(&self, slot: usize) -> ConnState {
        ConnState::from_raw(unsafe { dmesh_conn_get_state(self.raw(), slot as u32) })
    }

    pub(crate) fn key(&self, slot: usize) -> FlowKey {
        unsafe { dmesh_conn_get_key(self.raw(), slot as u32) }
    }

    /// `None` when the Pod's verified identity was revoked: its flow must not be
    /// served.
    pub(crate) fn flow(&self, slot: usize) -> Option<FlowId> {
        // SAFETY: a running slot has an identity until it is free.
        let identity = unsafe { &*dmesh_conn_get_identity(self.raw(), slot as u32) };
        let mut origin: WireOrigin = unsafe { std::mem::zeroed() };
        let origin = match unsafe { dmesh_conn_get_origin(self.raw(), slot as u32, &mut origin) } {
            0 => None,
            1 => Some(origin.decode()?),
            _ => return None,
        };
        // A Pod with a verified identity is not asked who it is.
        let workload = if origin.is_some() {
            String::new()
        } else {
            unsafe { c_string(identity.src_workload.as_ptr()) }
        };
        Some(FlowId {
            key: self.key(slot),
            worker: self.index(),
            src: SocketAddrV4::new(from_network_order(identity.src_ip), identity.src_port),
            dst: SocketAddrV4::new(from_network_order(identity.dst_ip), identity.dst_port),
            workload,
            origin,
            is_backend: identity.mode == FLOW_BACKEND,
        })
    }

    pub(crate) fn readers_detached(&mut self, slot: usize) {
        unsafe { dmesh_conn_readers_detached(self.raw(), slot as u32) }
    }

    /// Address and length.
    pub(crate) fn forward_staging(&self, slot: usize) -> (usize, usize) {
        let mut bytes = 0;
        let base = unsafe { dmesh_conn_forward_staging(self.raw(), slot as u32, &mut bytes) };
        (base as usize, bytes)
    }

    /// Address and length.
    pub(crate) fn reverse_staging(&self, slot: usize) -> (usize, usize) {
        let mut bytes = 0;
        let base = unsafe { dmesh_conn_reverse_staging(self.raw(), slot as u32, &mut bytes) };
        (base as usize, bytes)
    }

    pub(crate) fn receive(&mut self, slot: usize) -> Received {
        let (mut offset, mut len) = (0, 0);
        match unsafe { dmesh_conn_receive(self.raw(), slot as u32, &mut offset, &mut len) } {
            DOCA_SUCCESS => Received::Bytes { offset, len },
            DOCA_ERROR_SHUTDOWN => Received::EndOfStream,
            _ => Received::Nothing,
        }
    }

    pub(crate) fn release(&mut self, slot: usize, offset: u32) {
        unsafe { dmesh_conn_release(self.raw(), slot as u32, offset) }
    }

    /// How many of the staged bytes were accepted; none when the flow failed.
    pub(crate) fn send(&mut self, slot: usize, offset: u32, len: u32) -> u32 {
        unsafe { dmesh_conn_send(self.raw(), slot as u32, offset, len) }.max(0) as u32
    }

    /// The flow's bytes that reached the host, `None` when the flow failed.
    pub(crate) fn sent_bytes(&mut self, slot: usize) -> Option<u64> {
        let mut bytes = 0;
        let result = unsafe { dmesh_conn_sent_bytes(self.raw(), slot as u32, &mut bytes) };
        (result == DOCA_SUCCESS).then_some(bytes)
    }

    pub(crate) fn end_stream(&mut self, slot: usize) {
        // Only a slot that is no longer running refuses it.
        let _ = unsafe { dmesh_conn_end_stream(self.raw(), slot as u32) };
    }

    pub(crate) fn report_counters(&mut self, slot: usize, counters: &[u64; 5]) {
        unsafe { dmesh_conn_report_counters(self.raw(), slot as u32, counters) }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        unsafe { dmesh_worker_stop(self.raw()) }
    }
}

/// Whether a host process listens, or did until recently, on `addr`.
pub(crate) fn listener_known(addr: &SocketAddrV4) -> bool {
    unsafe { dmesh_listener_known(network_order(addr.ip()), addr.port()) }
}

/// An address as C keeps it: its bytes in network order.
pub(crate) fn network_order(ip: &Ipv4Addr) -> u32 {
    u32::from_ne_bytes(ip.octets())
}

pub(crate) fn from_network_order(ip: u32) -> Ipv4Addr {
    ip.to_ne_bytes().into()
}

/// SAFETY: `text` is NUL-terminated.
unsafe fn c_string(text: *const c_char) -> String {
    CStr::from_ptr(text).to_string_lossy().into_owned()
}

fn check(code: c_int) -> Result<(), Error> {
    if code == DOCA_SUCCESS {
        return Ok(());
    }
    // SAFETY: both return static strings for every code.
    let (name, description) = unsafe {
        (
            c_string(doca_error_get_name(code)),
            c_string(doca_error_get_descr(code)),
        )
    };
    Err(Error(format!("{name} ({description})")))
}

#[derive(Clone, Debug)]
pub struct Error(pub(crate) String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl From<NulError> for Error {
    fn from(error: NulError) -> Self {
        Self(error.to_string())
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self(error.to_string())
    }
}
