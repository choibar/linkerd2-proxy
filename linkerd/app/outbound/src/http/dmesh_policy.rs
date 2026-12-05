//! Apply DMA inbound policy to the endpoint actually selected by routing/LB.
//! Policy state lives on each request, never in the shared endpoint/H2 pool.
use linkerd_app_core::{
    proxy::{http, tap},
    svc::{self, NewService, Param, Service, ServiceExt},
    transport::{Remote, ServerAddr},
    Error,
};
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{ready, Context, Poll},
};

pub struct NewPolicy<T>(pub svc::ArcNewHttp<T>);

impl<T> NewService<T> for NewPolicy<T>
where
    T: Param<Remote<ServerAddr>> + tap::Inspect + Clone + Send + Sync + 'static,
{
    type Service = svc::BoxHttp;

    fn new_service(&self, target: T) -> Self::Service {
        let inner = SharedHttp::new(self.0.new_service(target.clone()));
        svc::BoxService::new(Policy { target, inner })
    }
}

#[derive(Clone)]
struct Policy<T> {
    target: T,
    inner: SharedHttp,
}

impl<T> Service<http::Request<http::BoxBody>> for Policy<T>
where
    T: Param<Remote<ServerAddr>> + tap::Inspect,
{
    type Response = http::Response<http::BoxBody>;
    type Error = Error;
    type Future = Pin<Box<dyn std::future::Future<Output = Result<Self::Response, Error>> + Send>>;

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
            .remove::<http::conn_wrap::EndpointPolicy>();
        // The destination DPU enforces inbound policy for remote peer flows.
        // The source has already selected the exact Pod endpoint before here.
        if dmesh_doca::peer::is_remote(address) {
            return Box::pin(self.inner.clone().oneshot(request));
        }
        let Some(policy) = policy else {
            return Box::pin(self.inner.clone().oneshot(request));
        };
        // Do not hold a transport readiness reservation while policy discovery
        // waits. The authorized request re-acquires readiness before sending.
        self.inner.release();
        let workload = self.target.dst_labels(&request).and_then(|labels| {
            let ns = labels.get("namespace")?;
            let pod = labels.get("pod")?;
            Some(Arc::from(format!(r#"{{"ns":"{ns}","pod":"{pod}"}}"#)))
        });
        Box::pin(
            (policy.0)(
                address,
                workload,
                http::conn_wrap::BoxHttp::new(self.inner.clone()),
            )
            .oneshot(request),
        )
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
        if self.ready.is_none() {
            let inner = self.inner.clone();
            let locking = self
                .locking
                .get_or_insert_with(|| Box::pin(inner.lock_owned()));
            self.ready = Some(ready!(locking.as_mut().poll(cx)));
            self.locking = None;
        }
        self.ready.as_mut().expect("readiness lock").poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<http::BoxBody>) -> Self::Future {
        self.ready
            .take()
            .expect("poll_ready before call")
            .call(request)
    }
}
