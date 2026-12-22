//! Enforces the inbound policy of the Pod each request is routed to.
//!
//! A connection remembers, for each endpoint its requests were routed to (the
//! endpoint's address, Pod workload and transport service), what the first
//! request found there: that the endpoint is outside the mesh, or its Pod's
//! inbound policy and the backend wrapped with that policy's HTTP
//! authorization. Later requests to the endpoint reuse it and only check the
//! connection's authorization against the policy's current value, so the policy
//! lookup, the wait for its first discovery update and the wrapper are made
//! once per connection and endpoint, not per request.
use super::{DmeshGetPolicy, DmeshHttpWrap, DmeshInbound, DmeshTarget};
use linkerd_app_core::{
    proxy::http::{self, conn_wrap},
    svc::{self, Param, ServiceExt},
    tls,
    transport::{ClientAddr, OrigDstAddr, Remote},
    Error,
};
use linkerd_app_inbound::policy::{dmesh_connection_authorized, AllowPolicy};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

type Request = http::Request<http::BoxBody>;
type Response = http::Response<http::BoxBody>;

/// Endpoints a connection remembers; past this the oldest is forgotten.
const ENDPOINTS_MAX: usize = 32;

/// How long the first request to an endpoint waits for the policy controller's
/// first answer. The proxy's default policy holds after that.
const DISCOVERY_TIMEOUT: Duration = Duration::from_millis(500);

const POLICY_DENIED: &str = "dmesh selected Pod inbound policy denied";
const POD_UNKNOWN: &str = "dmesh selected destination Pod unknown";

/// The wrapper of a connection's HTTP service, and the authorization of a
/// connection that turns out not to be HTTP.
pub(super) fn wrappers(
    target: DmeshTarget,
    get_policy: DmeshGetPolicy,
    http_wrap: DmeshHttpWrap,
) -> (conn_wrap::Wrap, conn_wrap::OpaqueAuthorization) {
    let opaque: conn_wrap::OpaqueAuthorization = {
        let (target, get_policy) = (target.clone(), get_policy.clone());
        Arc::new(move || Box::pin(authorize_opaque(target.clone(), get_policy.clone())))
    };
    let connection = Arc::new(Connection {
        client: target.param(),
        source: target.param(),
        target,
        get_policy,
        http_wrap,
        endpoints: Mutex::new(Vec::new()),
    });
    let policy = conn_wrap::EndpointPolicy(Arc::new(
        move |address, workload, service_id, transport: &dyn Fn() -> _, request| {
            let endpoint = Endpoint {
                address,
                service_id,
                workload,
            };
            connection.call(endpoint, transport, request)
        },
    ));
    let wrap: conn_wrap::Wrap = Arc::new(move |inner| {
        conn_wrap::BoxHttp::new(WithEndpointPolicy {
            inner,
            policy: policy.clone(),
        })
    });
    (wrap, opaque)
}

#[derive(PartialEq)]
struct Endpoint {
    address: SocketAddr,
    /// Names the endpoint's transport service while that lives.
    service_id: usize,
    workload: Option<Arc<str>>,
}

/// What a connection's first request to an endpoint found there.
enum Found {
    /// Outside the mesh: no inbound role.
    Unmeshed,
    /// The Pod's inbound policy, and the backend wrapped with its HTTP
    /// authorization (which reads the policy's current value per request).
    Policy(AllowPolicy, conn_wrap::BoxHttp),
}

/// The source of a connection's requests, and what they found.
struct Connection {
    target: DmeshTarget,
    client: Remote<ClientAddr>,
    source: tls::ConditionalServerTls,
    get_policy: DmeshGetPolicy,
    http_wrap: DmeshHttpWrap,
    /// Oldest first.
    endpoints: Mutex<Vec<(Endpoint, Found)>>,
}

impl Connection {
    /// Answers a request routed to `endpoint`, or hands it back when the
    /// endpoint has no inbound role.
    fn call(
        self: &Arc<Self>,
        endpoint: Endpoint,
        transport: &dyn Fn() -> conn_wrap::BoxHttp,
        request: Request,
    ) -> Result<conn_wrap::HttpFuture, Request> {
        // The policy's current value decides, without looking it up again, and
        // the backend wrapped with the policy is called in place, not cloned.
        let mut endpoints = self.endpoints.lock().expect("endpoint policies");
        let found = endpoints.iter_mut().find(|(known, _)| *known == endpoint);
        match found.map(|(_, found)| found) {
            Some(Found::Unmeshed) => Err(request),
            Some(Found::Policy(policy, _)) if !self.is_authorized(policy) => {
                let refused = refusal(&request, POLICY_DENIED);
                Ok(Box::pin(futures::future::ready(Ok(refused))))
            }
            Some(Found::Policy(_, backend)) => Ok(match conn_wrap::call_now(backend, request) {
                Ok(response) => response,
                Err(request) => Box::pin(backend.clone().oneshot(request)),
            }),
            None => {
                let first = self.clone().call_first(endpoint, transport(), request);
                Ok(Box::pin(first))
            }
        }
    }

    /// The first request to an endpoint looks its policy up.
    async fn call_first(
        self: Arc<Self>,
        endpoint: Endpoint,
        backend: conn_wrap::BoxHttp,
        request: Request,
    ) -> Result<Response, Error> {
        let target = DmeshTarget {
            orig_dst: OrigDstAddr(endpoint.address),
            ..self.target.clone()
        };
        match inbound_role(&target, &self.get_policy, endpoint.workload.clone()).await {
            DmeshInbound::Policy(policy) => {
                let is_authorized = self.is_authorized(&policy);
                let backend = (self.http_wrap)(&target, policy.clone())(backend);
                self.remember(endpoint, Found::Policy(policy, backend.clone()));
                if is_authorized {
                    backend.oneshot(request).await
                } else {
                    Ok(refusal(&request, POLICY_DENIED))
                }
            }
            DmeshInbound::Unmeshed => {
                self.remember(endpoint, Found::Unmeshed);
                backend.oneshot(request).await
            }
            // Not remembered: the next request asks again.
            DmeshInbound::Unknown => Ok(refusal(&request, POD_UNKNOWN)),
        }
    }

    fn is_authorized(&self, policy: &AllowPolicy) -> bool {
        dmesh_connection_authorized(policy, self.client, &self.source)
    }

    /// Replaces what was found through the endpoint's earlier transport service,
    /// or by a concurrent first request.
    fn remember(&self, endpoint: Endpoint, found: Found) {
        let mut endpoints = self.endpoints.lock().expect("endpoint policies");
        endpoints.retain(|(known, _)| {
            known.address != endpoint.address || known.workload != endpoint.workload
        });
        if endpoints.len() >= ENDPOINTS_MAX {
            endpoints.remove(0);
        }
        endpoints.push((endpoint, found));
    }
}

/// A connection's HTTP service, which puts the connection's EndpointPolicy on
/// each request. It forwards readiness and calls in place: cloning the
/// connection's service per request would empty its outbound route memo, so
/// every request would rebuild its route (the HTTP server calls in place for the
/// same reason).
#[derive(Clone)]
struct WithEndpointPolicy {
    inner: conn_wrap::BoxHttp,
    policy: conn_wrap::EndpointPolicy,
}

impl svc::Service<Request> for WithEndpointPolicy {
    type Response = Response;
    type Error = Error;
    type Future = <conn_wrap::BoxHttp as svc::Service<Request>>::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request) -> Self::Future {
        request.extensions_mut().insert(self.policy.clone());
        self.inner.call(request)
    }
}

/// The destination's inbound role, with its policy as the controller first
/// answered it.
async fn inbound_role(
    target: &DmeshTarget,
    get_policy: &DmeshGetPolicy,
    workload: Option<Arc<str>>,
) -> DmeshInbound {
    let mut inbound = get_policy(target.param(), workload.map(Into::into)).await;
    if let DmeshInbound::Policy(policy) = &mut inbound {
        let _ = tokio::time::timeout(DISCOVERY_TIMEOUT, policy.changed()).await;
    }
    inbound
}

/// Authorizes a connection that is not HTTP by its original destination.
async fn authorize_opaque(target: DmeshTarget, get_policy: DmeshGetPolicy) -> Result<(), Error> {
    let refused = match inbound_role(&target, &get_policy, None).await {
        DmeshInbound::Unmeshed => return Ok(()),
        DmeshInbound::Policy(policy)
            if dmesh_connection_authorized(&policy, target.param(), &target.param()) =>
        {
            return Ok(())
        }
        DmeshInbound::Policy(_) => POLICY_DENIED,
        DmeshInbound::Unknown => POD_UNKNOWN,
    };
    Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, refused).into())
}

/// What a sidecar's inbound server answers an unauthorized request with: 403,
/// or on a gRPC request gRPC status 7 (PERMISSION_DENIED), which clients do not
/// retry.
fn refusal(request: &Request, message: &'static str) -> Response {
    tracing::info!(
        message,
        "Request refused by the selected Pod's inbound policy"
    );
    let is_grpc = request
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("application/grpc"));
    let response = http::Response::builder().version(request.version());
    let response = if is_grpc {
        response
            .status(http::StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header("grpc-status", "7")
            .header("grpc-message", message)
    } else {
        response
            .status(http::StatusCode::FORBIDDEN)
            .header(http::header::CONTENT_LENGTH, "0")
    };
    response
        .body(http::BoxBody::default())
        .expect("refusal response")
}

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_app_inbound::policy::{defaults, ServerPolicy};

    fn target(client: &str) -> DmeshTarget {
        DmeshTarget {
            orig_dst: OrigDstAddr("10.96.0.1:80".parse().unwrap()),
            client: Remote(ClientAddr(client.parse().unwrap())),
            client_id: None,
        }
    }

    fn policy(server: ServerPolicy, dst: OrigDstAddr) -> DmeshInbound {
        let (policy, _tx) = AllowPolicy::for_test(dst, server);
        DmeshInbound::Policy(policy)
    }

    /// What the outbound endpoint does with a routed request: the hook, or its
    /// own transport when the hook hands the request back.
    fn through(
        hook: http::conn_wrap::EndpointPolicy,
        endpoint: SocketAddr,
        workload: Option<Arc<str>>,
        id: usize,
        backend: http::conn_wrap::BoxHttp,
        request: http::Request<http::BoxBody>,
    ) -> http::conn_wrap::HttpFuture {
        let transport = || backend.clone();
        match (hook.0)(endpoint, workload, id, &transport, request) {
            Ok(response) => response,
            Err(request) => Box::pin(backend.oneshot(request)),
        }
    }

    fn inbound() -> DmeshHttpWrap {
        Arc::new(|target, policy| {
            linkerd_app_inbound::fused::http_wrap(target.clone(), policy, Default::default())
        })
    }

    #[tokio::test]
    async fn selected_pod_port_and_workload_control_each_request() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let calls = seen.clone();
        let get_policy: DmeshGetPolicy = Arc::new(move |dst, workload| {
            calls.lock().unwrap().push((dst, workload.clone()));
            Box::pin(async move {
                assert_eq!(dst.port(), 8080);
                if workload.as_ref().map(|w| w.workload.as_ref())
                    == Some(r#"{"ns":"server","pod":"allow"}"#)
                {
                    policy(defaults::all_unauthenticated(Duration::ZERO), dst)
                } else {
                    policy(ServerPolicy::invalid(Duration::ZERO), dst)
                }
            })
        });
        let (wrap, _) = wrappers(target("10.1.0.9:1234"), get_policy, inbound());
        assert!(
            seen.lock().unwrap().is_empty(),
            "no inbound lookup before routing"
        );
        let backend_calls = Arc::new(Mutex::new(0));
        let count = backend_calls.clone();
        let backend = http::conn_wrap::BoxHttp::new(svc::mk(move |_| {
            *count.lock().unwrap() += 1;
            std::future::ready(Ok(http::Response::new(http::BoxBody::default())))
        }));
        // Simulate two LB decisions on the same source connection. Policies
        // differ between replicas, even though both serve the same Service.
        for (pod, ip, allowed) in [
            ("deny", "10.2.0.1:8080", false),
            ("allow", "10.2.0.2:8080", true),
        ] {
            let backend = backend.clone();
            let endpoint: SocketAddr = ip.parse().unwrap();
            let workload: Arc<str> = format!(r#"{{"ns":"server","pod":"{pod}"}}"#).into();
            let routed = http::conn_wrap::BoxHttp::new(svc::mk(
                move |mut request: http::Request<http::BoxBody>| {
                    let hook = request
                        .extensions_mut()
                        .remove::<http::conn_wrap::EndpointPolicy>()
                        .unwrap();
                    through(
                        hook,
                        endpoint,
                        Some(workload.clone()),
                        endpoint.port() as usize,
                        backend.clone(),
                        request,
                    )
                },
            ));
            let response = wrap(routed)
                .oneshot(http::Request::new(Default::default()))
                .await
                .expect("a refusal is a response, not an error");
            assert_eq!(response.status() == http::StatusCode::FORBIDDEN, !allowed);
        }
        assert_eq!(*backend_calls.lock().unwrap(), 1);
        assert_eq!(seen.lock().unwrap().len(), 2);
        assert_eq!(
            seen.lock().unwrap()[1].0,
            OrigDstAddr("10.2.0.2:8080".parse().unwrap())
        );
    }

    #[tokio::test]
    async fn source_context_is_not_reused_by_a_shared_endpoint() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sources = seen.clone();
        let http_wrap: DmeshHttpWrap = Arc::new(move |target, policy| {
            let source: Remote<ClientAddr> = target.param();
            sources.lock().unwrap().push(source);
            linkerd_app_inbound::fused::http_wrap(target.clone(), policy, Default::default())
        });
        let get_policy: DmeshGetPolicy = Arc::new(|dst, _| {
            Box::pin(async move { policy(defaults::all_unauthenticated(Duration::ZERO), dst) })
        });
        let backend = http::conn_wrap::BoxHttp::new(svc::mk(|_| async {
            Ok(http::Response::new(http::BoxBody::default()))
        }));
        let routed = http::conn_wrap::BoxHttp::new(svc::mk(
            move |mut request: http::Request<http::BoxBody>| {
                let hook = request
                    .extensions_mut()
                    .remove::<http::conn_wrap::EndpointPolicy>()
                    .unwrap();
                through(
                    hook,
                    "10.2.0.1:8080".parse().unwrap(),
                    None,
                    1,
                    backend.clone(),
                    request,
                )
            },
        ));
        for source in ["10.1.0.1:1234", "10.1.0.2:5678"] {
            let (wrap, _) = wrappers(target(source), get_policy.clone(), http_wrap.clone());
            wrap(routed.clone())
                .oneshot(http::Request::new(Default::default()))
                .await
                .unwrap();
        }
        let seen = seen.lock().unwrap();
        assert_ne!(seen[0], seen[1]);
    }

    #[tokio::test]
    async fn unknown_is_denied_and_unmeshed_has_no_inbound_role() {
        let http_wrap: DmeshHttpWrap = Arc::new(|_, _| panic!("no policy to wrap"));
        for unknown in [true, false] {
            let get_policy: DmeshGetPolicy = Arc::new(move |_, _| {
                Box::pin(async move {
                    if unknown {
                        DmeshInbound::Unknown
                    } else {
                        DmeshInbound::Unmeshed
                    }
                })
            });
            let (_, opaque) = wrappers(target("10.1.0.1:1234"), get_policy, http_wrap.clone());
            assert_eq!(opaque().await.is_err(), unknown);
        }
    }

    /// One connection, one endpoint: the first request looks the policy up,
    /// later ones reuse it; a new transport service of the endpoint asks again.
    fn routed_to(
        endpoint: SocketAddr,
        id: usize,
        backend: http::conn_wrap::BoxHttp,
    ) -> http::conn_wrap::BoxHttp {
        http::conn_wrap::BoxHttp::new(svc::mk(move |mut request: http::Request<http::BoxBody>| {
            let hook = request
                .extensions_mut()
                .remove::<http::conn_wrap::EndpointPolicy>()
                .unwrap();
            let workload: Arc<str> = r#"{"ns":"server","pod":"p"}"#.into();
            through(hook, endpoint, Some(workload), id, backend.clone(), request)
        }))
    }

    #[tokio::test]
    async fn an_endpoint_is_looked_up_once_per_connection_and_service() {
        let lookups = Arc::new(Mutex::new(0));
        let count = lookups.clone();
        let get_policy: DmeshGetPolicy = Arc::new(move |dst, _| {
            *count.lock().unwrap() += 1;
            let (policy, tx) =
                AllowPolicy::for_test(dst, defaults::all_unauthenticated(Duration::ZERO));
            std::mem::forget(tx); // discovery stays up: the first update is the current value
            Box::pin(async move { DmeshInbound::Policy(policy) })
        });
        let backend_calls = Arc::new(Mutex::new(0));
        let calls = backend_calls.clone();
        let backend = http::conn_wrap::BoxHttp::new(svc::mk(move |_| {
            *calls.lock().unwrap() += 1;
            std::future::ready(Ok(http::Response::new(http::BoxBody::default())))
        }));
        let (wrap, _) = wrappers(target("10.1.0.9:1234"), get_policy, inbound());
        let endpoint: SocketAddr = "10.2.0.1:8080".parse().unwrap();
        for id in [1, 1, 1, 2, 2] {
            let response = wrap(routed_to(endpoint, id, backend.clone()))
                .oneshot(http::Request::new(Default::default()))
                .await
                .unwrap();
            assert_eq!(response.status(), http::StatusCode::OK);
        }
        assert_eq!(*backend_calls.lock().unwrap(), 5);
        assert_eq!(
            *lookups.lock().unwrap(),
            2,
            "once per transport service of the endpoint"
        );
    }

    #[tokio::test]
    async fn a_remembered_endpoint_follows_its_policy() {
        let (policy, tx) = AllowPolicy::for_test(
            OrigDstAddr("10.2.0.1:8080".parse().unwrap()),
            defaults::all_unauthenticated(Duration::ZERO),
        );
        let get_policy: DmeshGetPolicy = Arc::new(move |_, _| {
            let policy = policy.clone();
            Box::pin(async move { DmeshInbound::Policy(policy) })
        });
        let backend = http::conn_wrap::BoxHttp::new(svc::mk(|_| {
            std::future::ready(Ok(http::Response::new(http::BoxBody::default())))
        }));
        let (wrap, _) = wrappers(target("10.1.0.9:1234"), get_policy, inbound());
        let endpoint: SocketAddr = "10.2.0.1:8080".parse().unwrap();
        let send = |grpc: bool| {
            let mut request = http::Request::new(http::BoxBody::default());
            if grpc {
                request.headers_mut().insert(
                    http::header::CONTENT_TYPE,
                    http::HeaderValue::from_static("application/grpc"),
                );
            }
            wrap(routed_to(endpoint, 1, backend.clone())).oneshot(request)
        };
        assert_eq!(send(false).await.unwrap().status(), http::StatusCode::OK);
        // The destination's policy changes to deny: the next request on the
        // same connection and endpoint is refused without a new lookup.
        tx.send(ServerPolicy::invalid(Duration::ZERO)).unwrap();
        assert_eq!(
            send(false).await.unwrap().status(),
            http::StatusCode::FORBIDDEN
        );
        let refused = send(true).await.unwrap();
        assert_eq!(refused.status(), http::StatusCode::OK);
        assert_eq!(
            refused.headers()["grpc-status"],
            "7",
            "PERMISSION_DENIED, not retried"
        );
        tx.send(defaults::all_unauthenticated(Duration::ZERO))
            .unwrap();
        assert_eq!(send(false).await.unwrap().status(), http::StatusCode::OK);
    }
}
