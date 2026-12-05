use super::*;
use linkerd_app_core::proxy::core::Update;

fn passthrough_policy() -> http::conn_wrap::EndpointPolicy {
    http::conn_wrap::EndpointPolicy(Arc::new(|_, _, inner| inner))
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn retry_keeps_dma_policy_and_verified_origin() {
    let (svc, mut handle) = mock_http(client_policy::http::RouteParams {
        retry: Some(client_policy::http::Retry {
            max_retries: 1,
            max_request_bytes: 1000,
            status_ranges: Default::default(),
            timeout: None,
            backoff: None,
        }),
        ..Default::default()
    });
    let origin = Arc::new(dmesh_doca::PeerOrigin {
        session_id: 1,
        session_epoch: 2,
        generation: 3,
        channel_slot: 4,
        pod_uid: "source-uid".into(),
        namespace: "source-ns".into(),
        service_account: "source-sa".into(),
        service: "source-service".into(),
    });
    let expected = origin.clone();
    let server = tokio::spawn(async move {
        handle.allow(2);
        for status in [StatusCode::INTERNAL_SERVER_ERROR, StatusCode::OK] {
            let (req, tx) = handle.next_request().await.unwrap();
            assert!(req
                .extensions()
                .get::<http::conn_wrap::EndpointPolicy>()
                .is_none());
            assert_eq!(
                req.extensions().get::<Arc<dmesh_doca::PeerOrigin>>(),
                Some(&expected)
            );
            let original = req
                .extensions()
                .get::<dmesh_doca::origin::OriginalDestination>()
                .expect("retries retain the Service binding for shared node RPCs");
            assert_eq!(original.0, "10.96.0.1:80".parse().unwrap());
            assert!(original.managed());
            tx.send_response(
                http::Response::builder()
                    .status(status)
                    .body(BoxBody::default())
                    .unwrap(),
            );
        }
    });
    let mut req = http_get();
    let checks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let attempts = checks.clone();
    req.extensions_mut()
        .insert(http::conn_wrap::EndpointPolicy(Arc::new(
            move |_, _, inner| {
                attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                inner
            },
        )));
    req.extensions_mut().insert(origin);
    let original = dmesh_doca::origin::OriginalDestination::new("10.96.0.1:80".parse().unwrap());
    original.mark_managed();
    req.extensions_mut().insert(original);
    let rsp = tokio::time::timeout(Duration::from_secs(5), send_req(svc, req))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rsp.status(), StatusCode::OK);
    server.await.unwrap();
    assert_eq!(checks.load(std::sync::atomic::Ordering::Relaxed), 2);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn pending_response_does_not_serialize_authorized_requests() {
    let dest: NameAddr = "concurrent.test:80".parse().unwrap();
    let addr: SocketAddr = "192.0.2.3:8080".parse().unwrap();
    let (mock, mut backend) = tower_test::mock::pair();
    backend.allow(2);
    let connect = HttpConnect::default().service(addr, mock);
    let resolver = support::resolver().endpoint_exists(dest.clone(), addr, Default::default());
    let (rt, _shutdown) = runtime();
    let stack = Outbound::new(default_config(), rt, &mut Default::default())
        .with_stack(svc::ArcNewService::new(connect))
        .push_http_cached(resolver)
        .into_inner();
    let backend_config = default_backend(&dest);
    let (_tx, routes) = watch::channel(Routes::Policy(policy::Params::Http(policy::HttpParams {
        addr: dest.into(),
        meta: ParentRef(client_policy::Meta::new_default("parent")),
        backends: Arc::new([backend_config.clone()]),
        routes: Arc::new([default_route(backend_config)]),
        failure_accrual: None,
    })));
    let svc = stack.new_service(Target {
        num: 1,
        version: http::Variant::H2,
        routes,
    });
    let request = || {
        let mut request = http_get();
        request.extensions_mut().insert(passthrough_policy());
        request
    };
    let first = send_req(svc.clone(), request());
    let (_, first_response) = tokio::time::timeout(Duration::from_secs(5), backend.next_request())
        .await
        .unwrap()
        .unwrap();
    let second = send_req(svc, request());
    let (_, second_response) = tokio::time::timeout(Duration::from_secs(5), backend.next_request())
        .await
        .expect("second request must not wait for first response")
        .unwrap();
    first_response.send_response(http::Response::new(Default::default()));
    second_response.send_response(http::Response::new(Default::default()));
    first.await.unwrap();
    second.await.unwrap();
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn outbound_filters_then_lb_then_selected_endpoint_policy() {
    let dest: NameAddr = "service.test:80".parse().unwrap();
    let denied: SocketAddr = "192.0.2.1:8080".parse().unwrap();
    let allowed: SocketAddr = "192.0.2.2:9090".parse().unwrap();
    let (deny_svc, mut deny_backend) = tower_test::mock::pair();
    let (allow_svc, mut allow_backend) = tower_test::mock::pair();
    deny_backend.allow(10);
    allow_backend.allow(10);
    let connect = HttpConnect::default()
        .service(denied, deny_svc)
        .service(allowed, allow_svc);
    let resolver = support::resolver();
    let mut updates = resolver.endpoint_tx(dest.clone());
    updates.add(vec![(denied, Default::default())]).unwrap();
    let (rt, _shutdown) = runtime();
    let stack = Outbound::new(default_config(), rt, &mut Default::default())
        .with_stack(svc::ArcNewService::new(connect))
        .push_http_cached(resolver)
        .into_inner();
    let backend = default_backend(&dest);
    let (route_tx, routes) =
        watch::channel(Routes::Policy(policy::Params::Http(policy::HttpParams {
            addr: dest.clone().into(),
            meta: ParentRef(client_policy::Meta::new_default("parent")),
            backends: Arc::new([backend.clone()]),
            routes: Arc::new([default_route(backend.clone())]),
            failure_accrual: None,
        })));
    let svc = stack.new_service(Target {
        num: 1,
        version: http::Variant::H2,
        routes,
    });
    let seen = Arc::new(Mutex::new(Vec::new()));
    let lookups = seen.clone();
    let hook = http::conn_wrap::EndpointPolicy(Arc::new(move |addr, _, inner| {
        lookups.lock().push(addr);
        assert_ne!(addr.port(), 80, "policy uses endpoint, not Service port");
        http::conn_wrap::BoxHttp::new(svc::mk(move |request| {
            let inner = inner.clone();
            async move {
                if addr == denied {
                    Ok(http::Response::builder()
                        .status(StatusCode::FORBIDDEN)
                        .body(Default::default())
                        .unwrap())
                } else {
                    inner.oneshot(request).await
                }
            }
        }))
    }));
    let request = || {
        let mut req = http_get();
        req.extensions_mut().insert(hook.clone());
        req
    };
    let rsp = tokio::time::timeout(Duration::from_secs(5), send_req(svc.clone(), request()))
        .await
        .expect("deny policy completes")
        .unwrap();
    assert_eq!(rsp.status(), StatusCode::FORBIDDEN);
    assert_eq!(&*seen.lock(), &[denied]);
    assert!(deny_backend.next_request().now_or_never().is_none());

    // A discovery change changes the actual LB decision; the old endpoint's
    // deny policy must not follow the new request or the cached logical stack.
    updates
        .update(Update::Reset(vec![(allowed, Default::default())]))
        .unwrap();
    let backend_task = tokio::spawn(async move {
        serve(
            &mut allow_backend,
            mk_rsp(StatusCode::OK, "allowed replica"),
        )
        .await;
    });
    let mut reached_new_replica = false;
    for _ in 0..100 {
        tokio::task::yield_now().await;
        let response =
            tokio::time::timeout(Duration::from_secs(5), send_req(svc.clone(), request()))
                .await
                .expect("new replica responds")
                .unwrap();
        if response.status() == StatusCode::OK {
            reached_new_replica = true;
            break;
        }
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    assert!(
        reached_new_replica,
        "discovery update must change the selected replica"
    );
    backend_task.await.unwrap();
    assert_eq!(seen.lock().last(), Some(&allowed));

    // An outbound rejection must happen before any endpoint/inbound lookup.
    let mut route = default_route(backend.clone());
    route.rules[0].policy.filters = Arc::new([client_policy::http::Filter::InternalError(
        "outbound denied",
    )]);
    route_tx.send_replace(Routes::Policy(policy::Params::Http(policy::HttpParams {
        addr: dest.into(),
        meta: ParentRef(client_policy::Meta::new_default("parent")),
        backends: Arc::new([backend]),
        routes: Arc::new([route]),
        failure_accrual: None,
    })));
    tokio::task::yield_now().await;
    let before = seen.lock().len();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), send_req(svc, request()))
            .await
            .expect("outbound denial completes")
            .is_err()
    );
    assert_eq!(seen.lock().len(), before);
}
