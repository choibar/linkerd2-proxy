//! Serves the RPCs that other nodes' DPUs send over their shared HTTP/2
//! connection: the destination Pod's inbound policy authorizes each one, and it
//! goes to that Pod's host. The signed binding of the RPC fixes the Pod, so no
//! replica is chosen here.
use crate::dmesh::{DmeshGetPolicy, DmeshHttpWrap, DmeshInbound, DmeshPolicyWorkload, DmeshTarget};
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
use linkerd_app_inbound::policy::AllowPolicy;
use linkerd_app_outbound::http::pod_workload;
use std::{io, sync::Arc, time::Duration};

/// How long an RPC waits for the policy of a Pod not seen before.
const POLICY_TIMEOUT: Duration = Duration::from_secs(5);

type Request = http::Request<http::BoxBody>;
type Response = http::Response<http::BoxBody>;

pub(crate) fn install(worker: usize, get_policy: DmeshGetPolicy, wrap: DmeshHttpWrap) {
    tracing::info!(worker, "node RPC policy/Host adapter ready");
    let backends = HostBackends::default();
    node_pool_http::install(
        worker,
        Arc::new(move |rpc: Verified, request: Request| {
            tracing::debug!(
                worker,
                source_uid = %rpc.source.uid,
                source_ip = %rpc.source.ip,
                destination_uid = %rpc.destination.uid,
                service_uid = %rpc.service_uid,
                service = %rpc.service_addr,
                "node RPC request policy bridge"
            );
            Box::pin(serve(
                rpc,
                request,
                get_policy.clone(),
                wrap.clone(),
                backends.clone(),
            ))
        }),
    );
}

/// `rpc.check()` fails once the source, the destination or the binding between
/// them is no longer valid, so it follows every wait.
async fn serve(
    rpc: Verified,
    request: Request,
    get_policy: DmeshGetPolicy,
    wrap: DmeshHttpWrap,
    backends: HostBackends,
) -> Result<Response, Error> {
    rpc.check()?;
    let target = DmeshTarget::from_node(&rpc)?;
    let policy =
        tokio::time::timeout(POLICY_TIMEOUT, destination_policy(&rpc, get_policy)).await??;
    rpc.check()?;

    let mut invalidated = Box::pin(policy.clone().invalidated());
    let host = {
        let rpc = rpc.clone();
        http::conn_wrap::BoxHttp::new(svc::mk(move |request| {
            let (backends, rpc) = (backends.clone(), rpc.clone());
            async move { backends.call(rpc, request).await }
        }))
    };
    // One wrapper per RPC: the host's connection is shared, and neither the
    // client's identity nor the policy may stay with it.
    let response = tokio::select! {
        biased;
        _ = &mut invalidated => return Err(denied("node RPC policy changed")),
        response = wrap(&target, policy)(host).oneshot(request) => response?,
    };
    rpc.check()?;
    Ok(node_pool_http::hold_response(response, invalidated))
}

/// The inbound policy of the RPC's Pod, at the port it serves. The policy starts
/// as a denial; the policy controller's answer must arrive, and the proxy's own
/// default policy never stands in for it.
async fn destination_policy(
    rpc: &Verified,
    get_policy: DmeshGetPolicy,
) -> Result<AllowPolicy, Error> {
    let pod = DmeshPolicyWorkload {
        workload: pod_workload(&rpc.destination.namespace, &rpc.destination_name),
        binding: Some(
            format!(
                "{}:{}:{}",
                rpc.service_uid, rpc.service_addr, rpc.destination.uid
            )
            .into(),
        ),
    };
    let address = OrigDstAddr(rpc.binding.registration.address);
    let DmeshInbound::Policy(mut policy) = get_policy(address, Some(pod)).await else {
        return Err(denied(
            "verified node destination has no Pod inbound policy",
        ));
    };
    while !policy.http_ready() {
        rpc.check()?;
        policy.changed().await;
    }
    Ok(policy)
}

fn denied(reason: &'static str) -> Error {
    io::Error::new(io::ErrorKind::PermissionDenied, reason).into()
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
