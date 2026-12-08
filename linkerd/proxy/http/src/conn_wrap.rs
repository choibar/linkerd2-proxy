//! A per-connection wrapper around the HTTP service a server runs, set by the
//! connection's acceptor. An acceptor runs a connection's future inside
//! [`scope`]; the HTTP server picks the wrapper up when it starts serving and
//! passes every request of that connection through the wrapped service.
//!
//! The DMA acceptor uses it to attach a request-local EndpointPolicy. Outbound
//! routing selects an endpoint before that policy wraps the backend service
//! with inbound authorization, rate limiting and access logging.

use crate::BoxBody;
use linkerd_error::Error;
use linkerd_stack::Service;
use std::{
    cell::Cell,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};
use tower::{util::BoxCloneService, ServiceExt};

/// The HTTP service of one connection, boxed.
pub type BoxHttp = BoxCloneService<http::Request<BoxBody>, http::Response<BoxBody>, Error>;

/// Wraps the HTTP service of one connection.
pub type Wrap = Arc<dyn Fn(BoxHttp) -> BoxHttp + Send + Sync + 'static>;

/// A response on its way.
pub type HttpFuture = Pin<Box<dyn Future<Output = Result<http::Response<BoxBody>, Error>> + Send>>;

/// Request-local DMA authorization, invoked after routing selects an endpoint,
/// with the endpoint's address, the workload from its discovery metadata, an id
/// of its transport service (the same for as long as that service lives, so a
/// caller may keep what it found for the endpoint), a maker of handles of that
/// transport (for a wrapper the caller keeps) and the request. It hands the
/// request back when the endpoint has no inbound role, for the caller to send
/// on its own transport, and otherwise answers it.
#[derive(Clone)]
pub struct EndpointPolicy(
    #[allow(clippy::type_complexity)]
    pub Arc<
        dyn Fn(
                SocketAddr,
                Option<Arc<str>>,
                usize,
                &dyn Fn() -> BoxHttp,
                http::Request<BoxBody>,
            ) -> Result<HttpFuture, http::Request<BoxBody>>
            + Send
            + Sync,
    >,
);

thread_local! {
    static PROBING: Cell<bool> = const { Cell::new(false) };
}

/// Whether the readiness poll under way comes from [`call_now`]: no waker is
/// behind it and the service may not be polled again, so a service shared
/// between handles must neither queue for nor keep its lock.
pub fn probing() -> bool {
    PROBING.with(Cell::get)
}

/// Calls `svc` in place when it is ready now, as the HTTP server calls a
/// connection's service, so a service kept across requests is used without
/// being cloned; otherwise hands the request back.
pub fn call_now<S, Req>(svc: &mut S, req: Req) -> Result<S::Future, Req>
where
    S: tower::Service<Req>,
{
    let ready = {
        struct Restore(bool);
        impl Drop for Restore {
            fn drop(&mut self) {
                PROBING.with(|p| p.set(self.0));
            }
        }
        let _restore = Restore(PROBING.with(|p| p.replace(true)));
        // Unconstrained, as the server's in-place call: a spent coop budget
        // must not read as not ready.
        let mut probe = std::pin::pin!(tokio::task::unconstrained(std::future::poll_fn(
            |cx| Poll::Ready(svc.poll_ready(cx))
        )));
        match probe.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(ready) => ready,
            Poll::Pending => unreachable!("poll_fn is always ready"),
        }
    };
    match ready {
        Poll::Ready(Ok(())) => Ok(svc.call(req)),
        _ => Err(req),
    }
}

pub type OpaqueAuthorization =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send>> + Send + Sync>;

tokio::task_local! {
    static WRAP: Wrap;
    static OPAQUE_AUTHORIZATION: OpaqueAuthorization;
}

/// Preserve connection authorization for non-HTTP DMA traffic. HTTP requests
/// use EndpointPolicy instead, after outbound routing and load balancing.
pub fn scope_opaque_authorization<F: Future>(
    authorize: OpaqueAuthorization,
    fut: F,
) -> impl Future<Output = F::Output> {
    OPAQUE_AUTHORIZATION.scope(authorize, fut)
}

#[derive(Clone)]
pub struct AuthorizeOpaque<S>(S);

impl<S> AuthorizeOpaque<S> {
    pub fn new(inner: S) -> Self {
        Self(inner)
    }
}

impl<I, S> Service<I> for AuthorizeOpaque<S>
where
    I: Send + 'static,
    S: Service<I, Response = (), Error = Error> + Clone + Send + 'static,
    S::Future: Send,
{
    type Response = ();
    type Error = Error;
    type Future = Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, io: I) -> Self::Future {
        let authorize = OPAQUE_AUTHORIZATION.try_with(Clone::clone).ok();
        let replacement = self.0.clone();
        let inner = std::mem::replace(&mut self.0, replacement);
        Box::pin(async move {
            if let Some(authorize) = authorize {
                authorize().await?;
            }
            inner.oneshot(io).await
        })
    }
}

/// Runs `fut`, a connection's future, with `wrap` around its HTTP service.
pub fn scope<F: Future>(wrap: Wrap, fut: F) -> impl Future<Output = F::Output> {
    WRAP.scope(wrap, fut)
}

pub(crate) fn current() -> Option<Wrap> {
    WRAP.try_with(Clone::clone).ok()
}

/// A connection's HTTP service: the wrapped one when the acceptor set a
/// wrapper, the inner one otherwise.
#[derive(Clone)]
pub(crate) struct Wrapped<S> {
    inner: S,
    wrapped: Option<BoxHttp>,
}

impl<S> Wrapped<S>
where
    S: Service<http::Request<BoxBody>, Response = http::Response<BoxBody>, Error = Error>,
    S: Clone + Send + 'static,
    S::Future: Send + 'static,
{
    pub(crate) fn new(inner: S, wrap: Option<Wrap>) -> Self {
        let wrapped = wrap.map(|wrap| wrap(BoxCloneService::new(inner.clone())));
        Self { inner, wrapped }
    }
}

impl<S> Service<http::Request<BoxBody>> for Wrapped<S>
where
    S: Service<http::Request<BoxBody>, Response = http::Response<BoxBody>, Error = Error>,
{
    type Response = http::Response<BoxBody>;
    type Error = Error;
    type Future =
        futures::future::Either<S::Future, <BoxHttp as Service<http::Request<BoxBody>>>::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        match self.wrapped.as_mut() {
            Some(wrapped) => wrapped.poll_ready(cx),
            None => self.inner.poll_ready(cx),
        }
    }

    fn call(&mut self, req: http::Request<BoxBody>) -> Self::Future {
        match self.wrapped.as_mut() {
            Some(wrapped) => futures::future::Either::Right(wrapped.call(req)),
            None => futures::future::Either::Left(self.inner.call(req)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn opaque_denial_stops_forwarding_and_context_is_scoped() {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let service = AuthorizeOpaque::new(tower::service_fn(move |_: ()| {
            count.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Ok::<_, Error>(()))
        }));
        let deny: OpaqueAuthorization = Arc::new(|| {
            Box::pin(async {
                Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied").into())
            })
        });
        assert!(
            scope_opaque_authorization(deny, service.clone().oneshot(()))
                .await
                .is_err()
        );
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        service.oneshot(()).await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
}
