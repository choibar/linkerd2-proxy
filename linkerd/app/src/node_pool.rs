//! Request-specific inbound role for a shared native node H2. The destination
//! is fixed by signed UID placement; this adapter never runs replica discovery.
use crate::dmesh::{DmeshGetPolicy, DmeshHttpWrap, DmeshTarget};
use dmesh_doca::{
    node_pool::Incoming,
    node_pool_http::{self, HostBackends, Verified},
};
use linkerd_app_core::{
    proxy::http,
    svc::{self, ServiceExt},
    transport::OrigDstAddr,
    Error,
};
use std::{sync::Arc, time::Duration};

pub(crate) fn install(worker: usize, get_policy: DmeshGetPolicy, wrap: DmeshHttpWrap) {
    tracing::info!(worker, "node RPC policy/Host adapter ready");
    let backends = HostBackends::default();
    node_pool_http::install(
        worker,
        Arc::new(
            move |verified: Verified, request: http::Request<http::BoxBody>| {
                let get_policy = get_policy.clone();
                let wrap = wrap.clone();
                let backends = backends.clone();
                Box::pin(async move {
                    verified.check()?;
                    tracing::debug!(worker,source_uid=%verified.source.uid,source_ip=%verified.source.ip,destination_uid=%verified.destination.uid,service_uid=%verified.service_uid,service=%verified.service_addr,"node RPC request policy bridge");
                    let target = DmeshTarget::from_node(&verified)?;
                    let workload = format!(
                        "{{\"ns\":\"{}\",\"pod\":\"{}\"}}",
                        verified.destination.namespace, verified.destination_name
                    );
                    let mut policy = get_policy(
                        OrigDstAddr(verified.service_addr),
                        // Service IP is the policy address and Service UID scopes
                        // its lifetime. The controller's inbound API still needs
                        // the actual selected Pod's namespace/name and port.
                        Some((
                            format!(
                                "{}:{}:{}",
                                verified.service_uid,
                                verified.service_addr,
                                verified.destination.uid
                            ),
                            workload,
                        )),
                    );
                    // Node stores start denied. A real destination policy must arrive;
                    // the proxy's own startup/default policy never authorizes this RPC.
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while !policy.http_ready() {
                            verified.check()?;
                            policy.changed().await;
                        }
                        Ok::<_, Error>(())
                    })
                    .await??;
                    verified.check()?;
                    let mut invalidated = Box::pin(policy.clone().invalidated());
                    let v = verified.clone();
                    let service = http::conn_wrap::BoxHttp::new(svc::mk(move |request| {
                        let backends = backends.clone();
                        let v = v.clone();
                        async move { backends.call(v, request).await }
                    }));
                    // New wrapper per RPC: client IP/TLS and destination policy cannot
                    // leak from the first stream or from a cached Host H2 connection.
                    let response = tokio::select! {
                        biased;
                        _=&mut invalidated=>return Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied,"node RPC policy changed").into()),
                        response=wrap(&target,policy)(service).oneshot(request)=>response?,
                    };
                    verified.check()?;
                    Ok(node_pool_http::hold_response(response, invalidated))
                })
            },
        ),
    );
}
pub(crate) fn receive(worker: usize, mut incoming: Incoming) {
    tokio::spawn(async move {
        let result = tokio::time::timeout(node_pool_http::RPC_TIMEOUT, async move {
            let verified = incoming.verify()?;
            let (parts, body) = incoming.request.into_parts();
            let request = http::Request::from_parts(parts, verified.request_body(body));
            let response = node_pool_http::deliver(worker, verified.clone(), request).await?;
            node_pool_http::respond(incoming.respond, response, verified).await
        })
        .await;
        match result {
            Ok(Ok(())) => {}
            other => tracing::debug!(worker, ?other, "node RPC refused/closed"),
        }
    });
}
