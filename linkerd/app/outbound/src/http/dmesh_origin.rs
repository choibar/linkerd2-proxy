//! Carries a DMA connection's verified source identity past the points where the
//! connection's task ends: onto its requests ([`RequestOrigin`]), and into the
//! tasks that connect to a backend ([`Scoped`]). No HTTP header is accepted as
//! identity evidence.
use dmesh_doca::{
    origin::{self, OriginalDestination},
    PeerOrigin,
};
use linkerd_app_core::{
    proxy::http,
    svc::{NewService, Service},
};
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

#[derive(Clone)]
pub struct NewRequestOrigin<N>(N);

/// Puts the connection's origin and original destination on each request, in
/// place of any the request came with.
#[derive(Clone)]
pub struct RequestOrigin<S> {
    inner: S,
    origin: Option<Arc<PeerOrigin>>,
    original_destination: Option<OriginalDestination>,
}

impl<N> NewRequestOrigin<N> {
    pub fn new(inner: N) -> Self {
        Self(inner)
    }
}

impl<T, N: NewService<T>> NewService<T> for NewRequestOrigin<N> {
    type Service = RequestOrigin<N::Service>;

    fn new_service(&self, target: T) -> Self::Service {
        RequestOrigin {
            inner: self.0.new_service(target),
            origin: origin::current().map(Arc::new),
            original_destination: origin::original_destination(),
        }
    }
}

impl<B, S: Service<http::Request<B>>> Service<http::Request<B>> for RequestOrigin<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<B>) -> Self::Future {
        let extensions = request.extensions_mut();
        extensions.remove::<Arc<PeerOrigin>>();
        extensions.remove::<OriginalDestination>();
        if let Some(origin) = &self.origin {
            extensions.insert(origin.clone());
        }
        if let Some(destination) = &self.original_destination {
            extensions.insert(destination.clone());
        }
        self.inner.call(request)
    }
}

/// Runs the inner service under the origin that was current when it was made,
/// whichever task calls it.
#[derive(Clone)]
pub struct Scoped<S> {
    inner: S,
    origin: Option<PeerOrigin>,
}

impl<S> Scoped<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            origin: origin::current(),
        }
    }
}

impl<R, S> Service<R> for Scoped<S>
where
    S: Service<R>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        origin::sync_scope(self.origin.clone(), || self.inner.poll_ready(cx))
    }

    fn call(&mut self, request: R) -> Self::Future {
        let future = origin::sync_scope(self.origin.clone(), || self.inner.call(request));
        Box::pin(origin::scope(self.origin.clone(), future))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_app_core::svc;

    #[tokio::test]
    async fn connection_origin_survives_spawn_and_overwrites_untrusted_extension() {
        let trusted = PeerOrigin {
            session_id: 7,
            session_epoch: 3,
            generation: 2,
            channel_slot: 1,
            pod_uid: "verified-pod".into(),
            namespace: "bench".into(),
            service_account: "caller".into(),
            service: "client".into(),
        };
        let inner = svc::ArcNewService::new(|_: ()| {
            svc::mk(|request: http::Request<()>| async move {
                assert_eq!(
                    request.extensions().get::<OriginalDestination>().unwrap().0,
                    "10.96.0.1:8080".parse().unwrap()
                );
                Ok::<_, std::io::Error>(
                    request
                        .extensions()
                        .get::<Arc<PeerOrigin>>()
                        .cloned()
                        .unwrap(),
                )
            })
        });
        let mut service = origin::sync_destination("10.96.0.1:8080".parse().unwrap(), || {
            origin::sync_scope(Some(trusted.clone()), || {
                NewRequestOrigin::new(inner).new_service(())
            })
        });
        let mut untrusted = trusted.clone();
        untrusted.pod_uid = "wrong-pod".into();
        let mut request = http::Request::new(());
        request
            .extensions_mut()
            .insert(OriginalDestination::new("10.1.0.9:9090".parse().unwrap()));
        request.extensions_mut().insert(Arc::new(untrusted));
        let got = tokio::spawn(async move {
            assert!(origin::current().is_none());
            service.call(request).await.unwrap()
        })
        .await
        .unwrap();
        assert_eq!(got.as_ref(), &trusted);
    }
}
