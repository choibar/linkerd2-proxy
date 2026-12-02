mod support;
use bytes::Bytes;
use dmesh_node_pool::{
    wire::{self, Metadata},
    *,
};
use http::{HeaderMap, HeaderValue, Request, Response};
use std::{
    cell::{Cell, RefCell},
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};
use support::*;
use tokio::{
    io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf},
    sync::mpsc,
};

/// A fake byte carrier, not an H2 frame carrier. Every write is split into
/// 1..3B chunks, including preface, frame headers, HPACK blocks and body data.
struct Fragmented {
    io: DuplexStream,
    wire: Rc<RefCell<Vec<u8>>>,
    writes: usize,
}
impl AsyncRead for Fragmented {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, out)
    }
}
impl AsyncWrite for Fragmented {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let length = data.len().min(1 + self.writes % 3);
        match Pin::new(&mut self.io).poll_write(cx, &data[..length]) {
            Poll::Ready(Ok(n)) => {
                self.wire.borrow_mut().extend_from_slice(&data[..n]);
                self.writes += 1;
                Poll::Ready(Ok(n))
            }
            other => other,
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn shared_h2_demux_policy_hpack_eviction_fragmentation_and_stream_cancellation() {
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tokio::task::LocalSet::new().run_until(async {
            let (client_io, server_io) = tokio::io::duplex(128);
            let trace = Rc::new(RefCell::new(Vec::new()));
            let client_io = Fragmented {
                io: client_io,
                wire: trace.clone(),
                writes: 0,
            };
            let mut registry = pool();
            registry.prepare(negotiated(contract())).unwrap();
            let server_permit = registry.lane("source").unwrap().claim_h2().unwrap();
            assert!(registry.lane("source").unwrap().claim_h2().is_err());
            let mut client_registry = pool();
            let client_permit = client_registry
                .prepare(negotiated(peer(&contract())))
                .unwrap()
                .claim_h2()
                .unwrap();
            let settings = Settings {
                header_table_bytes: 128,
                header_list_bytes: 4096,
                ..Settings::default()
            };
            let registry = Rc::new(RefCell::new(registry));
            let view = Rc::new(View::new());
            let accepted_connections = Rc::new(Cell::new(0));
            let (accepted, mut accepted_rx) = mpsc::unbounded_channel();
            let (finished, mut finished_rx) = mpsc::unbounded_channel();
            let server_pool = registry.clone();
            let server_view = view.clone();
            let connections = accepted_connections.clone();
            let server = tokio::task::spawn_local(async move {
                // The production single-use permit initializes this one H2.
                let mut connection = server_permit.server(server_io, settings).await.unwrap();
                connections.set(connections.get() + 1);
                server_pool
                    .borrow_mut()
                    .lane("source")
                    .unwrap()
                    .ready()
                    .unwrap();
                while let Some(request) = connection.accept().await {
                    let (request, mut response) = request.unwrap();
                    let id = response.stream_id().as_u32();
                    let (mut parts, mut body) = request.into_parts();
                    assert_eq!(parts.uri.authority().unwrap(), "original.test");
                    let Ok(metadata) = Metadata::take(&mut parts.headers) else {
                        response.send_reset(h2::Reason::PROTOCOL_ERROR);
                        finished.send((id, false)).unwrap();
                        continue;
                    };
                    let ticket = server_pool
                        .borrow_mut()
                        .lane("source")
                        .unwrap()
                        .reserve(id, metadata, Role::Server)
                        .unwrap();
                    let binding = server_pool
                        .borrow_mut()
                        .lane("source")
                        .unwrap()
                        .authorize(ticket, &*server_view, &parts)
                        .cloned();
                    let Ok(binding) = binding else {
                        response.send_reset(h2::Reason::REFUSED_STREAM);
                        server_pool
                            .borrow_mut()
                            .lane("source")
                            .unwrap()
                            .release(ticket)
                            .unwrap();
                        finished.send((id, false)).unwrap();
                        continue;
                    };
                    accepted.send(id).unwrap();
                    let pool = server_pool.clone();
                    let finished = finished.clone();
                    tokio::task::spawn_local(async move {
                        let mut bytes = Vec::new();
                        let mut cancelled = false;
                        while let Some(data) = body.data().await {
                            match data {
                                Ok(data) => {
                                    bytes.extend_from_slice(&data);
                                    body.flow_control().release_capacity(data.len()).unwrap();
                                }
                                Err(_) => {
                                    cancelled = true;
                                    break;
                                }
                            }
                        }
                        if !cancelled {
                            cancelled = match body.trailers().await {
                                Ok(Some(trailers)) => wire::check_no_metadata(&trailers).is_err(),
                                Ok(None) => false,
                                Err(_) => true,
                            };
                        }
                        if cancelled {
                            response.send_reset(h2::Reason::CANCEL);
                        } else {
                            let reply = Response::builder()
                                .header("verified-caller", binding.source.uid.to_string())
                                .header(
                                    "selected-backend",
                                    binding.registration.address.to_string(),
                                )
                                .body(())
                                .unwrap();
                            response
                                .send_response(reply, false)
                                .unwrap()
                                .send_data(Bytes::from(bytes), true)
                                .unwrap();
                        }
                        let mut pool = pool.borrow_mut();
                        let lane = pool.lane("source").unwrap();
                        lane.retire(ticket).unwrap();
                        lane.release(ticket).unwrap(); // In-memory fixture has no DMA references.
                        finished.send((id, !cancelled)).unwrap();
                    });
                }
            });
            let (mut client, connection) = client_permit.client(client_io, settings).await.unwrap();
            let driver = tokio::task::spawn_local(connection);

            // Ensure this stream reached authorization before resetting it. Other
            // streams continue on exactly the same byte carrier and H2 instance.
            let mut request = Request::builder()
                .uri("http://original.test/cancel")
                .body(())
                .unwrap();
            metadata(1, 3, 8080).insert(request.headers_mut());
            client = client.ready().await.unwrap();
            let (cancelled, mut body) = client.send_request(request, false).unwrap();
            body.send_data(Bytes::from_static(b"partial"), false)
                .unwrap();
            assert_eq!(accepted_rx.recv().await, Some(1));
            body.send_reset(h2::Reason::CANCEL);
            assert!(cancelled.await.is_err());
            assert_eq!(finished_rx.recv().await, Some((1, false)));

            let mut pending = Vec::new();
            for n in 0..12 {
                let meta = if n % 2 == 0 {
                    metadata(1, 3, 8080)
                } else {
                    metadata(2, 4, 9090)
                };
                let mut request = Request::builder()
                    .uri("http://original.test/ok")
                    .body(())
                    .unwrap();
                request
                    .headers_mut()
                    .append(wire::SOURCE, HeaderValue::from_static("forged"));
                meta.insert(request.headers_mut());
                client = client.ready().await.unwrap();
                let (response, mut body) = client.send_request(request, false).unwrap();
                let payload = format!(
                    "request-{n}: source={} destination={}",
                    meta.source, meta.destination
                );
                for chunk in payload.as_bytes().chunks(3) {
                    body.send_data(Bytes::copy_from_slice(chunk), false)
                        .unwrap();
                }
                body.send_data(Bytes::new(), true).unwrap();
                pending.push((response, meta, payload));
            }
            for (response, meta, payload) in pending {
                let response = response.await.unwrap();
                assert_eq!(
                    response.headers()["verified-caller"],
                    meta.source.to_string()
                );
                assert_eq!(
                    response.headers()["selected-backend"],
                    format!("{}:{}", view.pods[&meta.destination].ip, meta.port)
                );
                wire::check_no_metadata(response.headers()).unwrap();
                let mut body = response.into_body();
                let mut received = Vec::new();
                while let Some(data) = body.data().await {
                    let data = data.unwrap();
                    received.extend_from_slice(&data);
                    body.flow_control().release_capacity(data.len()).unwrap();
                }
                assert_eq!(received, payload.as_bytes());
            }
            for _ in 0..12 {
                assert!(finished_rx.recv().await.unwrap().1);
            }

            // Bad request policy, duplicate internal fields, and attempts to
            // change identity in trailers are isolated to their own H2 streams.
            for case in 0..3 {
                let path = if case == 0 {
                    "http://original.test/deny"
                } else {
                    "http://original.test/bad"
                };
                let mut request = Request::builder().uri(path).body(()).unwrap();
                metadata(1, 3, 8080).insert(request.headers_mut());
                if case == 1 {
                    let value = request.headers()[wire::SOURCE].clone();
                    request.headers_mut().append(wire::SOURCE, value);
                }
                client = client.ready().await.unwrap();
                let (response, mut body) = client.send_request(request, case != 2).unwrap();
                if case == 2 {
                    let mut trailers = HeaderMap::new();
                    metadata(2, 4, 9090).insert(&mut trailers);
                    body.send_trailers(trailers).unwrap();
                }
                assert!(response.await.is_err());
                assert!(!finished_rx.recv().await.unwrap().1);
            }
            let mut request = Request::builder()
                .uri("http://original.test/after-errors")
                .body(())
                .unwrap();
            metadata(2, 4, 9090).insert(request.headers_mut());
            client = client.ready().await.unwrap();
            let (response, _) = client.send_request(request, true).unwrap();
            assert_eq!(
                response.await.unwrap().headers()["selected-backend"],
                "10.0.2.4:9090"
            );
            assert!(finished_rx.recv().await.unwrap().1);
            assert_eq!(view.policies.get(), 16); // Cancellation + 13 successes + deny + trailers.
            assert_eq!(registry.borrow().len(), 1);
            assert_eq!(registry.borrow_mut().lane("source").unwrap().retained(), 0);
            assert_eq!(accepted_connections.get(), 1);
            assert!(trace
                .borrow()
                .starts_with(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"));
            // Standard H2 framing begins immediately after the preface: no dmesh
            // DATA header, 64B prefix, context registration, or per-RPC carrier.
            assert_eq!(trace.borrow()[24 + 3], 4); // First frame is SETTINGS.
            driver.abort();
            server.abort();
            let _ = driver.await;
            let _ = server.await;
        }),
    )
    .await
    .expect("shared H2 fixture timed out");
}

#[tokio::test]
async fn one_h2_keeps_512_streams_open_until_the_server_responds() {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut server_pool = pool();
        let server_permit = server_pool
            .prepare(negotiated(contract()))
            .unwrap()
            .claim_h2()
            .unwrap();
        let mut client_pool = pool();
        let client_permit = client_pool
            .prepare(negotiated(peer(&contract())))
            .unwrap()
            .claim_h2()
            .unwrap();
        let (client_io, server_io) = tokio::io::duplex(8192);
        let (accepted, all_accepted) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut connection = server_permit
                .server(server_io, Settings::default())
                .await
                .unwrap();
            let mut responses = Vec::new();
            // No stream completes until all512 have arrived on this one H2.
            for _ in 0..512 {
                let (_, respond) = connection.accept().await.unwrap().unwrap();
                responses.push(respond);
            }
            accepted.send(()).unwrap();
            for mut respond in responses {
                respond.send_response(Response::new(()), true).unwrap();
            }
            while connection.accept().await.is_some() {}
        });
        let (mut client, connection) = client_permit
            .client(client_io, Settings::default())
            .await
            .unwrap();
        let driver = tokio::spawn(connection);
        let mut responses = Vec::new();
        for _ in 0..512 {
            client = client.ready().await.unwrap();
            let (response, _) = client
                .send_request(
                    Request::builder()
                        .uri("http://same-pod/echo")
                        .body(())
                        .unwrap(),
                    true,
                )
                .unwrap();
            responses.push(response);
        }
        all_accepted.await.unwrap();
        for response in responses {
            assert_eq!(response.await.unwrap().status(), http::StatusCode::OK);
        }
        driver.abort();
        server.abort();
    })
    .await
    .expect("all512 RPC streams must coexist on the pre-established H2");
}
