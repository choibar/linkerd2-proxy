//! Worker-local Host backend setup for an already authorized node-H2 RPC.
//! The caller supplies the exact pinned registration selected by its request
//! policy adapter. No address/UID fallback or cross-worker borrowing occurs.
use crate::{backend, DmeshIo};
use dmesh_node_pool::{Binding, LocalRegistration};
use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

fn lost() -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionAborted,
        "node-H2 local backend registration/route retired",
    )
}

/// Owns the local H2 transport lease, including its registration incarnation.
/// Drop the H2 parser/transport before releasing the registry's owner lease.
pub struct BackendIo {
    io: Option<DmeshIo>,
    route: backend::Route,
    address: SocketAddr,
    registration: Arc<LocalRegistration>,
    live: Arc<std::sync::atomic::AtomicBool>,
    thread: std::thread::ThreadId,
}
impl BackendIo {
    fn active(&self) -> bool {
        self.registration.is_active()
            && self.live.load(std::sync::atomic::Ordering::Acquire)
            && self.thread == std::thread::current().id()
    }
    pub fn route(&self) -> backend::Route {
        self.route
    }
}
impl Drop for BackendIo {
    fn drop(&mut self) {
        drop(self.io.take());
        backend::release_route(self.address, self.route);
    }
}

/// Use once per worker-local backend H2 owner; its request streams then share
/// the resulting connection. BACKEND_REQUEST is setup-only, bounded/idempotent
/// at the existing dispatcher. A newer registration never replaces `binding`.
pub async fn connect(binding: &Binding, timeout: Duration) -> io::Result<BackendIo> {
    let registration = binding.registration.clone();
    let worker = usize::from(registration.owner);
    let address = registration.address;
    if backend::current_worker() != worker
        || registration.uid != binding.destination.uid
        || address.ip() != binding.destination.ip
        || !registration.is_active()
    {
        return Err(lost());
    }
    tokio::time::timeout(timeout, async {
        let available = backend::availability_on_worker(worker, address);
        loop {
            if !registration.is_active() {
                return Err(lost());
            }
            if let Some((route, _runtime)) = backend::endpoint_runtime(worker, address) {
                if !backend::route_registration_matches(address, route, &registration) {
                    backend::release_route(address, route);
                    return Err(lost());
                }
                if let Some(io) = backend::take_on_worker(worker, &address) {
                    let result = BackendIo {
                        io: Some(io),
                        route,
                        address,
                        registration: registration.clone(),
                        live: backend::route_signal(address, route),
                        thread: std::thread::current().id(),
                    };
                    if !result.active() {
                        return Err(lost());
                    }
                    return Ok(result);
                }
                backend::release_route(address, route);
            }
            backend::request_connection(worker, address);
            tokio::select! {
                _ = available.wait_live(), if !available.is_live() => {},
                _ = tokio::time::sleep(Duration::from_millis(5)) => {},
            }
        }
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "worker-local Host backend setup timed out",
        )
    })?
}

impl AsyncRead for BackendIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.active() {
            return Poll::Ready(Err(lost()));
        }
        Pin::new(self.io.as_mut().expect("owned backend")).poll_read(cx, buf)
    }
}
impl AsyncWrite for BackendIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !self.active() {
            return Poll::Ready(Err(lost()));
        }
        Pin::new(self.io.as_mut().expect("owned backend")).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !self.active() {
            return Poll::Ready(Err(lost()));
        }
        Pin::new(self.io.as_mut().expect("owned backend")).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.io.as_mut().expect("owned backend")).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dmesh_node_pool::{RegistrationId, Workload};
    use tokio::io::AsyncReadExt;

    fn binding(worker: u16, address: SocketAddr, generation: u64) -> Binding {
        let uid = "00112233-4455-6677-8899-aabbccddeeff".parse().unwrap();
        let workload = Workload {
            uid,
            node: "local".into(),
            namespace: "test".into(),
            service_account: "backend".into(),
            ip: address.ip(),
        };
        Binding {
            source: workload.clone(),
            destination: workload,
            registration: Arc::new(LocalRegistration::new(
                uid,
                address,
                worker,
                RegistrationId {
                    session: 1.try_into().unwrap(),
                    epoch: 2.try_into().unwrap(),
                    generation: generation.try_into().unwrap(),
                },
            )),
        }
    }
    fn origin(binding: &Binding) -> crate::PeerOrigin {
        let r = &binding.registration;
        crate::PeerOrigin {
            session_id: r.id.session.get(),
            session_epoch: r.id.epoch.get(),
            generation: r.id.generation.get(),
            channel_slot: 1,
            pod_uid: r.uid.to_string(),
            namespace: "test".into(),
            service_account: "backend".into(),
            service: "service".into(),
        }
    }

    #[tokio::test]
    async fn cold_backend_requests_only_its_worker_and_pins_registration() {
        let worker = 7;
        let address = "10.253.0.1:8080".parse().unwrap();
        let binding = binding(worker, address, 3);
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        backend::register_requester(usize::from(worker), tx);
        backend::register_worker(usize::from(worker));
        let b = binding.clone();
        let connect = tokio::spawn(backend::on_worker(usize::from(worker), async move {
            super::connect(&b, Duration::from_secs(1)).await
        }));
        assert_eq!(rx.recv().await, Some(address));
        let owner = backend::new_owner();
        let (io, handle) = crate::dmesh_io_pair(address);
        backend::publish_with_origin_on_worker(
            owner,
            0,
            usize::from(worker),
            address,
            Some(origin(&binding)),
            io,
        );
        let mut connected = connect.await.unwrap().unwrap();
        handle.push_rx(b"new Host connection");
        let mut bytes = [0; 19];
        connected.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"new Host connection");
        assert_eq!(connected.route().worker, usize::from(worker));
        binding.registration.revoke();
        assert!(connected.read(&mut bytes).await.is_err());
        backend::unpublish(owner, 0, &address);
        drop(connected);
    }

    #[tokio::test]
    async fn wrong_worker_and_same_uid_new_generation_never_retarget_a_binding() {
        let worker = 8;
        let address = "10.253.0.2:9090".parse().unwrap();
        let old = binding(worker, address, 1);
        assert!(super::connect(&old, Duration::from_millis(20))
            .await
            .is_err());
        backend::register_worker(usize::from(worker));
        let owner = backend::new_owner();
        let (io, _) = crate::dmesh_io_pair(address);
        let new = binding(worker, address, 2);
        backend::publish_with_origin_on_worker(
            owner,
            0,
            usize::from(worker),
            address,
            Some(origin(&new)),
            io,
        );
        assert!(backend::on_worker(
            usize::from(worker),
            super::connect(&old, Duration::from_millis(20))
        )
        .await
        .is_err());
        let io = backend::on_worker(
            usize::from(worker),
            super::connect(&new, Duration::from_millis(20)),
        )
        .await
        .unwrap();
        backend::unpublish(owner, 0, &address);
        drop(io);
    }

    #[tokio::test]
    async fn missing_backend_and_revocation_have_bounded_pending() {
        let worker = 9;
        let address = "10.253.0.3:8080".parse().unwrap();
        let b = binding(worker, address, 1);
        let error = backend::on_worker(
            usize::from(worker),
            super::connect(&b, Duration::from_millis(10)),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        b.registration.revoke();
        let error = backend::on_worker(
            usize::from(worker),
            super::connect(&b, Duration::from_millis(10)),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
    }
}
