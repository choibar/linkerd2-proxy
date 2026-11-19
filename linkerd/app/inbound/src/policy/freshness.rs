//! Strict node-RPC watches stop granting when their controller stream ends.
use super::ServerPolicy;
use futures::Stream;
use std::{
    collections::HashMap,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};
use tokio::sync::watch;
#[derive(Clone, Debug, Default)]
pub(super) struct Flags(Arc<Mutex<HashMap<u16, watch::Sender<bool>>>>);
impl Flags {
    pub(super) fn sender(&self, port: u16) -> watch::Sender<bool> {
        self.0
            .lock()
            .expect("policy freshness")
            .entry(port)
            .or_insert_with(|| watch::channel(false).0)
            .clone()
    }
}
pub(super) struct Watched<S> {
    stream: S,
    live: Option<watch::Sender<bool>>,
}
impl<S> Watched<S> {
    pub(super) fn new(stream: S, live: Option<watch::Sender<bool>>) -> Self {
        Self { stream, live }
    }
}
impl<S: Stream<Item = Result<ServerPolicy, tonic::Status>> + Unpin> Stream for Watched<S> {
    type Item = Result<ServerPolicy, tonic::Status>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = Pin::new(&mut self.stream).poll_next(cx);
        if let Some(live) = &self.live {
            match &next {
                Poll::Ready(Some(Ok(_))) => {
                    live.send_replace(true);
                }
                Poll::Ready(_) => {
                    live.send_replace(false);
                }
                Poll::Pending => {}
            }
        }
        next
    }
}
impl<S> Drop for Watched<S> {
    fn drop(&mut self) {
        if let Some(live) = &self.live {
            live.send_replace(false);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    #[tokio::test]
    async fn node_policy_is_unready_until_data_and_retires_on_stream_drop() {
        let flags = Flags::default();
        let live = flags.sender(8080);
        let rx = live.subscribe();
        assert!(!*rx.borrow());
        let policy = ServerPolicy::invalid(std::time::Duration::from_secs(1));
        let stream = futures::stream::once(async { Ok(policy) })
            .chain(futures::stream::pending())
            .boxed();
        let mut watched = Watched::new(stream, Some(live));
        assert!(watched.next().await.unwrap().is_ok());
        assert!(*rx.borrow());
        drop(watched);
        assert!(!*rx.borrow());
        assert!(!*flags.sender(9090).borrow());
    }
    #[tokio::test]
    async fn controller_error_and_eof_revoke_a_node_grant() {
        for error in [false, true] {
            let flags = Flags::default();
            let live = flags.sender(8080);
            let rx = live.subscribe();
            live.send_replace(true);
            let stream = futures::stream::iter(if error {
                vec![Err(tonic::Status::unavailable("lost"))]
            } else {
                vec![]
            });
            let mut watched = Watched::new(stream, Some(live));
            let _ = watched.next().await;
            assert!(!*rx.borrow());
        }
    }
}
