//! Verified source Pod identity. Native Host flow metadata is not its authority.
use std::ffi::c_char;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PeerOrigin {
    pub session_id: u64,
    pub session_epoch: u64,
    pub generation: u64,
    pub channel_slot: u32,
    pub pod_uid: String,
    pub namespace: String,
    pub service_account: String,
    pub service: String,
}

/// `struct peer_flow_origin`
#[repr(C)]
pub(crate) struct WireOrigin {
    session_id: u64,
    session_epoch: u64,
    generation: u64,
    channel_slot: u32,
    pod_uid: [c_char; 64],
    namespace: [c_char; 64],
    service_account: [c_char; 254],
    service: [c_char; 64],
}

impl WireOrigin {
    /// `None` when a field is not a terminated UTF-8 string.
    pub(crate) fn decode(&self) -> Option<PeerOrigin> {
        let text = |field: &[c_char]| -> Option<String> {
            let end = field.iter().position(|byte| *byte == 0)?;
            String::from_utf8(field[..end].iter().map(|byte| *byte as u8).collect()).ok()
        };
        Some(PeerOrigin {
            session_id: self.session_id,
            session_epoch: self.session_epoch,
            generation: self.generation,
            channel_slot: self.channel_slot,
            pod_uid: text(&self.pod_uid)?,
            namespace: text(&self.namespace)?,
            service_account: text(&self.service_account)?,
            service: text(&self.service)?,
        })
    }

    /// `None` when a string does not fit its field.
    pub(crate) fn encode(origin: &PeerOrigin) -> Option<Self> {
        fn copy(field: &mut [c_char], text: &str) -> Option<()> {
            if text.len() >= field.len() || text.as_bytes().contains(&0) {
                return None;
            }
            for (to, from) in field.iter_mut().zip(text.bytes()) {
                *to = from as c_char;
            }
            Some(())
        }
        // SAFETY: integers and byte arrays, for which zero is a value.
        let mut raw: Self = unsafe { std::mem::zeroed() };
        raw.session_id = origin.session_id;
        raw.session_epoch = origin.session_epoch;
        raw.generation = origin.generation;
        raw.channel_slot = origin.channel_slot;
        copy(&mut raw.pod_uid, &origin.pod_uid)?;
        copy(&mut raw.namespace, &origin.namespace)?;
        copy(&mut raw.service_account, &origin.service_account)?;
        copy(&mut raw.service, &origin.service)?;
        Some(raw)
    }
}

tokio::task_local! { static CURRENT: Option<PeerOrigin>; }
#[derive(Clone, Debug)]
pub struct OriginalDestination(
    pub std::net::SocketAddr,
    std::sync::Arc<std::sync::atomic::AtomicBool>,
);
impl OriginalDestination {
    pub fn new(address: std::net::SocketAddr) -> Self {
        let d = Self(address, std::sync::Arc::new(false.into()));
        let _ = d.managed();
        d
    }
    pub fn mark_managed(&self) {
        self.1.store(true, std::sync::atomic::Ordering::Release);
    }
    /// The live source context remembers classification across discovery
    /// updates. No process-global tombstone can block unrelated external TCP.
    pub fn managed(&self) -> bool {
        if crate::node_pool_http::enabled() && crate::node_pool_http::managed(self.0) {
            self.mark_managed();
        }
        self.1.load(std::sync::atomic::Ordering::Acquire)
    }
}
tokio::task_local! { static DESTINATION: OriginalDestination; }
pub fn original_destination() -> Option<OriginalDestination> {
    DESTINATION.try_with(Clone::clone).ok()
}
pub fn sync_destination<T>(address: std::net::SocketAddr, f: impl FnOnce() -> T) -> T {
    DESTINATION.sync_scope(OriginalDestination::new(address), f)
}
pub fn scope_destination<F: std::future::Future>(
    address: std::net::SocketAddr,
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    DESTINATION.scope(OriginalDestination::new(address), future)
}
pub fn current() -> Option<PeerOrigin> {
    CURRENT.try_with(Clone::clone).ok().flatten()
}
pub async fn scope<F: std::future::Future>(origin: Option<PeerOrigin>, future: F) -> F::Output {
    CURRENT.scope(origin, future).await
}
pub fn sync_scope<T>(origin: Option<PeerOrigin>, f: impl FnOnce() -> T) -> T {
    CURRENT.sync_scope(origin, f)
}
