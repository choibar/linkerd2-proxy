use std::sync::{Arc, OnceLock, Weak};

static TRANSPORT_CHECK: OnceLock<fn() -> bool> = OnceLock::new();

/// Tracks the processes's readiness to serve traffic.
///
/// Startup latches are monotonic; an optional transport check may revoke readiness.
#[derive(Clone, Debug)]
pub struct Readiness(Weak<()>);

/// When all latches are dropped, the process is considered ready.
#[derive(Clone, Debug)]
pub struct Latch(#[allow(dead_code)] Arc<()>);

impl Readiness {
    /// Install the process's transport readiness check before starting admin.
    pub fn set_transport_check(check: fn() -> bool) {
        let _ = TRANSPORT_CHECK.set(check);
    }
    pub fn new() -> (Readiness, Latch) {
        let r = Arc::new(());
        (Readiness(Arc::downgrade(&r)), Latch(r))
    }

    pub fn is_ready(&self) -> bool {
        self.0.upgrade().is_none() && TRANSPORT_CHECK.get().is_none_or(|check| check())
    }
}

/// ALways ready.
impl Default for Readiness {
    fn default() -> Self {
        Self::new().0
    }
}

impl Latch {
    /// Releases this readiness latch.
    pub fn release(self) {
        drop(self);
    }
}
