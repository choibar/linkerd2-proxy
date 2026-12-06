//! Keep source identity per connection and authorize the selected Pod per RPC.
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
    proxy::http,
    svc::{self, Param, ServiceExt},
    tls,
    transport::{ClientAddr, OrigDstAddr, Remote},
    Error,
};
use linkerd_app_inbound::policy::{dmesh_connection_authorized, AllowPolicy};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};

/// Endpoints a connection remembers; past this the oldest is forgotten.
const ENDPOINTS: usize = 32;

/// What a connection's first request to an endpoint found there.
enum Found {
    /// Outside the mesh: no inbound role.
    Unmeshed,
    /// The Pod's inbound policy, and the backend wrapped with its HTTP
    /// authorization (which reads the policy's current value per request).
    Policy(AllowPolicy, http::conn_wrap::BoxHttp),
}

struct Seen {
    address: SocketAddr,
    workload: Option<Arc<str>>,
    endpoint: usize,
    found: Found,
}

type Remembered = Arc<Mutex<Vec<Seen>>>;

pub(super) fn wrappers(
    target: DmeshTarget,
    get_policy: DmeshGetPolicy,
    http_wrap: DmeshHttpWrap,
) -> (http::conn_wrap::Wrap, http::conn_wrap::OpaqueAuthorization) {
    let opaque_target = target.clone();
    let opaque_policy = get_policy.clone();
    let opaque: http::conn_wrap::OpaqueAuthorization = Arc::new(move || {
        let target = opaque_target.clone();
        let get_policy = opaque_policy.clone();
        Box::pin(async move { authorize(&target, &get_policy, None).await.map(|_| ()) })
    });
    // The source of every request on this connection.
    let client: Remote<ClientAddr> = target.param();
    let source: tls::ConditionalServerTls = target.param();
    let seen: Remembered = Arc::new(Mutex::new(Vec::new()));
    let endpoint = http::conn_wrap::EndpointPolicy(Arc::new(
        move |address, workload, id, transport: &dyn Fn() -> http::conn_wrap::BoxHttp, request| {
            // An endpoint this connection already reached: the policy's current
            // value decides, without looking it up again, and the backend wrapped
            // with the policy is called in place, not cloned.
            {
                let mut seen = seen.lock().expect("endpoint policies");
                let hit = seen
                    .iter_mut()
                    .find(|s| s.address == address && s.endpoint == id && s.workload == workload);
                match hit.map(|s| &mut s.found) {
                    Some(Found::Unmeshed) => return Err(request),
                    Some(Found::Policy(policy, wrapped)) => {
                        if !dmesh_connection_authorized(policy, client, &source) {
                            let refused = refusal(&request, "dmesh selected Pod inbound policy denied");
                            return Ok(Box::pin(futures::future::ready(Ok(refused))));
                        }
                        return Ok(match http::conn_wrap::call_now(wrapped, request) {
                            Ok(response) => response,
                            Err(request) => Box::pin(wrapped.clone().oneshot(request)),
                        });
                    }
                    None => {}
                }
            }
            // The first request to this endpoint: look its policy up.
            let target = DmeshTarget {
                orig_dst: OrigDstAddr(address),
                ..target.clone()
            };
            let get_policy = get_policy.clone();
            let http_wrap = http_wrap.clone();
            let seen = seen.clone();
            let source = source.clone();
            let inner = transport();
            Ok(Box::pin(async move {
                match lookup(&target, &get_policy, workload.clone()).await {
                    DmeshInbound::Policy(policy) => {
                        let wrapped = http_wrap(&target, policy.clone())(inner);
                        let allowed = dmesh_connection_authorized(&policy, client, &source);
                        remember(&seen, address, workload, id, Found::Policy(policy, wrapped.clone()));
                        if allowed {
                            wrapped.oneshot(request).await
                        } else {
                            Ok(refusal(&request, "dmesh selected Pod inbound policy denied"))
                        }
                    }
                    DmeshInbound::Unmeshed => {
                        remember(&seen, address, workload, id, Found::Unmeshed);
                        inner.oneshot(request).await
                    }
                    // Not remembered: the next request asks again.
                    DmeshInbound::Unknown => {
                        Ok(refusal(&request, "dmesh selected destination Pod unknown"))
                    }
                }
            }))
        },
    ));
    let wrap: http::conn_wrap::Wrap = Arc::new(move |inner| {
        http::conn_wrap::BoxHttp::new(WithEndpointPolicy {
            inner,
            endpoint: endpoint.clone(),
        })
    });
    (wrap, opaque)
}

/// The connection's HTTP service with its EndpointPolicy put on each request.
/// It forwards readiness and calls in place: cloning the connection's service
/// per request would empty its outbound route memo, so every request would
/// rebuild its route (the HTTP server calls in place for the same reason).
#[derive(Clone)]
struct WithEndpointPolicy {
    inner: http::conn_wrap::BoxHttp,
    endpoint: http::conn_wrap::EndpointPolicy,
}

impl svc::Service<http::Request<http::BoxBody>> for WithEndpointPolicy {
    type Response = http::Response<http::BoxBody>;
    type Error = Error;
    type Future = <http::conn_wrap::BoxHttp as svc::Service<http::Request<http::BoxBody>>>::Future;

    fn poll_ready(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<http::BoxBody>) -> Self::Future {
        request.extensions_mut().insert(self.endpoint.clone());
        self.inner.call(request)
    }
}

fn remember(seen: &Remembered, address: SocketAddr, workload: Option<Arc<str>>, endpoint: usize, found: Found) {
    let mut seen = seen.lock().expect("endpoint policies");
    // The endpoint's earlier service (or a concurrent first request's finding) goes.
    seen.retain(|s| !(s.address == address && s.workload == workload));
    if seen.len() >= ENDPOINTS {
        seen.remove(0);
    }
    seen.push(Seen {
        address,
        workload,
        endpoint,
        found,
    });
}

/// The destination's inbound policy, once its first discovery update came
/// (bounded, so a request never waits long).
async fn lookup(
    target: &DmeshTarget,
    get_policy: &DmeshGetPolicy,
    workload: Option<Arc<str>>,
) -> DmeshInbound {
    match get_policy(target.param(), workload.map(Into::into)).await {
        DmeshInbound::Policy(mut policy) => {
            let _ =
                tokio::time::timeout(std::time::Duration::from_millis(500), policy.changed()).await;
            DmeshInbound::Policy(policy)
        }
        other => other,
    }
}

/// Connection authorization for opaque (non-HTTP) traffic.
async fn authorize(
    target: &DmeshTarget,
    get_policy: &DmeshGetPolicy,
    workload: Option<Arc<str>>,
) -> Result<Option<AllowPolicy>, Error> {
    match lookup(target, get_policy, workload).await {
        DmeshInbound::Policy(policy) => {
            if !dmesh_connection_authorized(&policy, target.param(), &target.param()) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "dmesh selected Pod inbound policy denied",
                )
                .into());
            }
            Ok(Some(policy))
        }
        DmeshInbound::Unmeshed => Ok(None),
        DmeshInbound::Unknown => Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "dmesh selected destination Pod unknown",
        )
        .into()),
    }
}

/// What a sidecar's inbound server answers an unauthorized request with: 403,
/// or on a gRPC request gRPC status 7 (PERMISSION_DENIED), which clients do not
/// retry.
fn refusal(request: &http::Request<http::BoxBody>, message: &'static str) -> http::Response<http::BoxBody> {
    tracing::info!(message, "Request refused by the selected Pod's inbound policy");
    let grpc = request
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/grpc"));
    let rsp = http::Response::builder().version(request.version());
    let rsp = if grpc {
        rsp.status(http::StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header("grpc-status", "7")
            .header("grpc-message", message)
    } else {
        rsp.status(http::StatusCode::FORBIDDEN)
            .header(http::header::CONTENT_LENGTH, "0")
    };
    rsp.body(http::BoxBody::default()).expect("refusal response")
}

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_app_core::transport::{ClientAddr, Remote};
    use linkerd_app_inbound::policy::{defaults, ServerPolicy};
    use std::{net::SocketAddr, sync::Mutex, time::Duration};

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
                    through(hook, endpoint, Some(workload.clone()), endpoint.port() as usize, backend.clone(), request)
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
                through(hook, "10.2.0.1:8080".parse().unwrap(), None, 1, backend.clone(), request)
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
            let (policy, tx) = AllowPolicy::for_test(dst, defaults::all_unauthenticated(Duration::ZERO));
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
        assert_eq!(*lookups.lock().unwrap(), 2, "once per transport service of the endpoint");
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
        assert_eq!(send(false).await.unwrap().status(), http::StatusCode::FORBIDDEN);
        let refused = send(true).await.unwrap();
        assert_eq!(refused.status(), http::StatusCode::OK);
        assert_eq!(refused.headers()["grpc-status"], "7", "PERMISSION_DENIED, not retried");
        tx.send(defaults::all_unauthenticated(Duration::ZERO)).unwrap();
        assert_eq!(send(false).await.unwrap().status(), http::StatusCode::OK);
    }
}
