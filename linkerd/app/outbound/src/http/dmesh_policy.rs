//! Hands each request of a DMA connection to that connection's inbound policy
//! once routing and load balancing selected its endpoint. The connection's
//! acceptor put the policy on the request as an `EndpointPolicy` extension.
use linkerd_app_core::{
    proxy::{
        http::{self, conn_wrap},
        tap,
    },
    svc::{self, NewService, Param, Service, ServiceExt},
    transport::{Remote, ServerAddr},
    Error,
};
use std::{
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{ready, Context, Poll},
    time::{Duration, Instant},
};

/// The workload the policy controller keeps a Pod's inbound policy under, from
/// the labels the destination service gives the Pod's endpoints (Kubernetes
/// names need no JSON escaping). `None` for an endpoint that is no Pod.
pub fn labeled_pod_workload(labels: &tap::Labels) -> Option<Arc<str>> {
    Some(pod_workload(labels.get("namespace")?, labels.get("pod")?))
}

/// The name the policy controller knows a Pod by. Kubernetes names need no JSON
/// escaping.
pub fn pod_workload(namespace: &str, pod: &str) -> Arc<str> {
    format!(r#"{{"ns":"{namespace}","pod":"{pod}"}}"#).into()
}

/// How long an endpoint found local is taken as local before asking again: the
/// peer topology may arrive after the endpoint does. A remote one stays remote
/// (as `peer::is_remote` latches it).
const LOCAL_RECHECK: Duration = Duration::from_secs(1);

pub struct NewPolicy<T>(pub svc::ArcNewHttp<T>);

impl<T> NewService<T> for NewPolicy<T>
where
    T: Param<Remote<ServerAddr>> + tap::Inspect + Clone + Send + Sync + 'static,
{
    type Service = svc::BoxHttp;

    fn new_service(&self, target: T) -> Self::Service {
        let inner = SharedHttp::new(self.0.new_service(target.clone()));
        svc::BoxService::new(Policy {
            target,
            inner,
            node_mode: dmesh_doca::node_pool_http::enabled(),
            is_remote: false,
            local_until: None,
            workload: None,
        })
    }
}

#[derive(Clone)]
struct Policy<T> {
    target: T,
    inner: SharedHttp,
    node_mode: bool,
    /// Whether a remote peer serves the endpoint. This and the workload are found
    /// by the endpoint's first request rather than every one.
    is_remote: bool,
    /// Until when a finding that the endpoint is local holds.
    local_until: Option<Instant>,
    /// The endpoint's Pod workload from discovery, if it is a Pod.
    workload: Option<Option<Arc<str>>>,
}

impl<T> Policy<T> {
    fn is_remote(&mut self, address: SocketAddr) -> bool {
        if self.is_remote {
            return true;
        }
        let now = Instant::now();
        if self.local_until.is_some_and(|until| now < until) {
            return false;
        }
        self.is_remote = dmesh_doca::peer::is_remote(address);
        self.local_until = Some(now + LOCAL_RECHECK);
        self.is_remote
    }
}

impl<T> Service<http::Request<http::BoxBody>> for Policy<T>
where
    T: Param<Remote<ServerAddr>> + tap::Inspect,
{
    type Response = http::Response<http::BoxBody>;
    type Error = Error;
    type Future = conn_wrap::HttpFuture;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        let result = self.inner.poll_ready(cx);
        // The balancer may probe an idle endpoint again while a previous
        // request awaits policy discovery. Never park its mutex on Ready.
        if result.is_ready() {
            self.inner.release();
        }
        result
    }

    fn call(&mut self, mut request: http::Request<http::BoxBody>) -> Self::Future {
        let Remote(ServerAddr(address)) = self.target.param();
        let policy = request
            .extensions_mut()
            .remove::<conn_wrap::EndpointPolicy>();
        // Managed node-H2 requests are authorized by the verified destination
        // adapter, which also handles same-node delivery.
        let is_node_managed = self.node_mode
            && (request
                .extensions()
                .get::<dmesh_doca::origin::OriginalDestination>()
                .is_some_and(|original| original.managed())
                || dmesh_doca::node_pool_http::managed(address));
        // Do not hold a transport readiness reservation while policy discovery
        // waits. The authorized request re-acquires readiness before sending.
        self.inner.release();
        // The destination DPU enforces inbound policy for remote peer flows.
        // The source has already selected the exact Pod endpoint before here.
        let request = match policy {
            Some(policy) if !is_node_managed && !self.is_remote(address) => {
                let target = &self.target;
                let workload = self
                    .workload
                    .get_or_insert_with(|| labeled_pod_workload(&target.dst_labels(&request)?))
                    .clone();
                let inner = &self.inner;
                let transport = || conn_wrap::BoxHttp::new(inner.clone());
                match (policy.0)(address, workload, inner.id(), &transport, request) {
                    Ok(response) => return response,
                    Err(request) => request,
                }
            }
            _ => request,
        };
        // No inbound role here: this endpoint's transport, called in place when
        // it is ready now.
        match conn_wrap::call_now(&mut self.inner, request) {
            Ok(response) => response,
            Err(request) => {
                self.inner.release();
                Box::pin(self.inner.clone().oneshot(request))
            }
        }
    }
}

/// Clone a routing handle without cloning/recreating its transport service.
/// A readiness reservation owns the mutex until call, then releases it before
/// waiting for the response, so concurrent H2 streams remain concurrent.
struct SharedHttp {
    inner: Arc<tokio::sync::Mutex<svc::BoxHttp>>,
    locking:
        Option<Pin<Box<dyn Future<Output = tokio::sync::OwnedMutexGuard<svc::BoxHttp>> + Send>>>,
    ready: Option<tokio::sync::OwnedMutexGuard<svc::BoxHttp>>,
}

impl SharedHttp {
    fn new(inner: svc::BoxHttp) -> Self {
        Self {
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
            locking: None,
            ready: None,
        }
    }

    fn release(&mut self) {
        self.ready = None;
        self.locking = None;
    }

    /// The same for every handle of this transport service while it lives.
    fn id(&self) -> usize {
        Arc::as_ptr(&self.inner) as *const () as usize
    }
}

impl Clone for SharedHttp {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            locking: None,
            ready: None,
        }
    }
}

impl Service<http::Request<http::BoxBody>> for SharedHttp {
    type Response = http::Response<http::BoxBody>;
    type Error = Error;
    type Future = <svc::BoxHttp as Service<http::Request<http::BoxBody>>>::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        // An in-place probe has no waker and its handle may never be polled
        // again: it never waits in the lock's queue (where it could be granted
        // the lock and keep it) and lets the lock go if the transport is not
        // ready.
        let probe = conn_wrap::probing();
        if self.ready.is_none() {
            // Uncontended (the common case): no future to box.
            if self.locking.is_none() {
                if let Ok(guard) = self.inner.clone().try_lock_owned() {
                    self.ready = Some(guard);
                }
            }
            if self.ready.is_none() && probe {
                return Poll::Pending;
            }
            if self.ready.is_none() {
                let inner = self.inner.clone();
                let locking = self
                    .locking
                    .get_or_insert_with(|| Box::pin(inner.lock_owned()));
                self.ready = Some(ready!(locking.as_mut().poll(cx)));
                self.locking = None;
            }
        }
        let ready = self.ready.as_mut().expect("readiness lock").poll_ready(cx);
        if probe && ready.is_pending() {
            self.ready = None;
        }
        ready
    }

    fn call(&mut self, request: http::Request<http::BoxBody>) -> Self::Future {
        self.ready
            .take()
            .expect("poll_ready before call")
            .call(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_app_core::tls;

    struct Endpoint(SocketAddr);

    impl Param<Remote<ServerAddr>> for Endpoint {
        fn param(&self) -> Remote<ServerAddr> {
            Remote(ServerAddr(self.0))
        }
    }

    impl tap::Inspect for Endpoint {
        fn src_addr<B>(&self, _: &http::Request<B>) -> Option<SocketAddr> {
            None
        }
        fn src_tls<B>(&self, _: &http::Request<B>) -> tls::ConditionalServerTls {
            tls::ConditionalServerTls::None(tls::NoServerTls::Loopback)
        }
        fn dst_addr<B>(&self, _: &http::Request<B>) -> Option<SocketAddr> {
            Some(self.0)
        }
        fn dst_labels<B>(&self, _: &http::Request<B>) -> Option<tap::Labels> {
            None
        }
        fn dst_tls<B>(&self, _: &http::Request<B>) -> tls::ConditionalClientTls {
            tls::ConditionalClientTls::None(tls::NoClientTls::Loopback)
        }
        fn route_labels<B>(&self, _: &http::Request<B>) -> Option<tap::Labels> {
            None
        }
        fn is_outbound<B>(&self, _: &http::Request<B>) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn managed_node_rpc_defers_inbound_to_the_verified_destination_adapter() {
        let endpoint = "10.1.0.1:8080".parse().unwrap();
        let service = Policy {
            target: Endpoint(endpoint),
            node_mode: true,
            is_remote: false,
            local_until: None,
            workload: None,
            inner: SharedHttp::new(svc::BoxHttp::new(svc::mk(
                move |req: http::Request<http::BoxBody>| async move {
                    assert!(req
                        .extensions()
                        .get::<conn_wrap::EndpointPolicy>()
                        .is_none());
                    let original = req
                        .extensions()
                        .get::<dmesh_doca::origin::OriginalDestination>()
                        .unwrap();
                    assert_eq!(original.0, "10.96.0.1:80".parse().unwrap());
                    assert!(original.managed());
                    Ok(http::Response::new(http::BoxBody::default()))
                },
            ))),
        };
        let original =
            dmesh_doca::origin::OriginalDestination::new("10.96.0.1:80".parse().unwrap());
        original.mark_managed();
        let mut req = http::Request::new(http::BoxBody::default());
        req.extensions_mut().insert(original);
        req.extensions_mut()
            .insert(conn_wrap::EndpointPolicy(Arc::new(|_, _, _, _, _| {
                panic!("shared node requests must not query inbound policy at the source")
            })));
        service.oneshot(req).await.unwrap();
    }

    /// An in-place probe never waits in the lock's queue and never keeps the
    /// lock when the transport is not ready: nobody would poll that handle
    /// again to let it go.
    #[tokio::test]
    async fn an_in_place_probe_never_keeps_the_lock() {
        let (mock, mut backend) =
            tower_test::mock::pair::<http::Request<http::BoxBody>, http::Response<http::BoxBody>>();
        backend.allow(0);
        let shared = SharedHttp::new(svc::BoxService::new(mock));
        let mut probed = shared.clone();
        let request = || http::Request::new(http::BoxBody::default());
        // Not ready: the request comes back and the lock is free.
        assert!(conn_wrap::call_now(&mut probed, request()).is_err());
        assert!(shared.inner.try_lock().is_ok());
        // Held by another handle: the probe does not queue for it.
        let held = shared.inner.clone().try_lock_owned().unwrap();
        assert!(conn_wrap::call_now(&mut probed, request()).is_err());
        assert!(probed.locking.is_none() && probed.ready.is_none());
        drop(held);
        // Ready: called in place, and the lock is free again.
        backend.allow(1);
        let response = conn_wrap::call_now(&mut probed, request())
            .ok()
            .expect("ready transport is called in place");
        assert!(shared.inner.try_lock().is_ok());
        let (_, send) = backend.next_request().await.unwrap();
        send.send_response(http::Response::new(Default::default()));
        response.await.unwrap();
    }
}
