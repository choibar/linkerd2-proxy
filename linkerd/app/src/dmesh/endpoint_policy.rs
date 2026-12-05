//! Keep source identity per connection and authorize the selected Pod per RPC.
use super::{DmeshGetPolicy, DmeshHttpWrap, DmeshInbound, DmeshTarget};
use linkerd_app_core::{
    proxy::http,
    svc::{self, Param, ServiceExt},
    transport::OrigDstAddr,
    Error,
};
use linkerd_app_inbound::policy::{dmesh_connection_authorized, AllowPolicy};
use std::sync::Arc;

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
    let endpoint = http::conn_wrap::EndpointPolicy(Arc::new(move |address, workload, inner| {
        let target = DmeshTarget {
            orig_dst: OrigDstAddr(address),
            ..target.clone()
        };
        let get_policy = get_policy.clone();
        let http_wrap = http_wrap.clone();
        http::conn_wrap::BoxHttp::new(svc::mk(move |request| {
            let target = target.clone();
            let get_policy = get_policy.clone();
            let http_wrap = http_wrap.clone();
            let workload = workload.clone();
            let inner = inner.clone();
            async move {
                match authorize(&target, &get_policy, workload).await? {
                    Some(policy) => http_wrap(&target, policy)(inner).oneshot(request).await,
                    None => inner.oneshot(request).await,
                }
            }
        }))
    }));
    let wrap: http::conn_wrap::Wrap = Arc::new(move |inner| {
        let endpoint = endpoint.clone();
        http::conn_wrap::BoxHttp::new(svc::mk(move |mut request: http::Request<http::BoxBody>| {
            request.extensions_mut().insert(endpoint.clone());
            inner.clone().oneshot(request)
        }))
    });
    (wrap, opaque)
}

async fn authorize(
    target: &DmeshTarget,
    get_policy: &DmeshGetPolicy,
    workload: Option<Arc<str>>,
) -> Result<Option<AllowPolicy>, Error> {
    match get_policy(target.param(), workload.map(Into::into)).await {
        DmeshInbound::Policy(mut policy) => {
            let _ =
                tokio::time::timeout(std::time::Duration::from_millis(500), policy.changed()).await;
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
                    (hook.0)(endpoint, Some(workload.clone()), backend.clone()).oneshot(request)
                },
            ));
            let result = wrap(routed)
                .oneshot(http::Request::new(Default::default()))
                .await;
            assert_eq!(result.is_ok(), allowed);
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
                (hook.0)("10.2.0.1:8080".parse().unwrap(), None, backend.clone()).oneshot(request)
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
}
