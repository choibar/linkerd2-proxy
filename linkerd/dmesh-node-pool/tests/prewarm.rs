mod support;
use dmesh_node_pool::*;
use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn frame(io: &mut tokio::io::DuplexStream) -> (u8, u8) {
    let mut header = [0; 9];
    io.read_exact(&mut header).await.unwrap();
    let len =
        (usize::from(header[0]) << 16) | (usize::from(header[1]) << 8) | usize::from(header[2]);
    let mut payload = vec![0; len];
    io.read_exact(&mut payload).await.unwrap();
    (header[3], header[4])
}

#[tokio::test]
async fn no_rpc_and_no_ready_until_both_settings_and_ack_are_received() {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut pool = pool(4, 4);
        let c = peer(&contract());
        pool.require_peers([c.peer_node.clone()]).unwrap();
        assert!(!pool.transport_ready());
        let lane = pool.prepare(negotiated(c)).unwrap();
        let permit = lane.claim_h2().unwrap();
        let (local, mut remote) = tokio::io::duplex(4096);
        let setup = tokio::spawn(permit.client(local, Default::default()));
        let mut preface = [0; 24];
        remote.read_exact(&mut preface).await.unwrap();
        assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
        assert_eq!(frame(&mut remote).await, (4, 0));
        remote
            .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
            .await
            .unwrap();
        loop {
            let (kind, flags) = frame(&mut remote).await;
            assert!(kind == 4 || kind == 8, "prewarm must not send a request");
            if kind == 4 && flags == 1 {
                break;
            }
        }
        assert!(!setup.is_finished());
        assert_eq!(lane.ready(), Err(Error::NotReady));
        remote
            .write_all(&[0, 0, 0, 4, 1, 0, 0, 0, 0])
            .await
            .unwrap();
        let _connection = setup.await.unwrap().unwrap();
        lane.ready().unwrap();
        assert_eq!(lane.retained(), 0);
        assert!(pool.transport_ready());
    })
    .await
    .expect("SETTINGS prewarm stalled");
}

#[tokio::test]
async fn lost_carrier_never_publishes_h2_ready_and_cannot_retry_on_same_lane() {
    let mut pool = pool(4, 4);
    let lane = pool.prepare(negotiated(peer(&contract()))).unwrap();
    let permit = lane.claim_h2().unwrap();
    let (a, b) = tokio::io::duplex(128);
    drop(b);
    assert!(permit.client(a, Default::default()).await.is_err());
    assert_eq!(lane.ready(), Err(Error::NotReady));
    assert!(matches!(lane.claim_h2(), Err(Error::DuplicateLane)));
}

#[tokio::test]
async fn unresponsive_peer_times_out_without_readiness_or_another_h2_attempt() {
    for role in [Role::Client, Role::Server] {
        let mut pool = pool(4, 4);
        let mut contract = contract();
        contract.role = role;
        let lane = pool.prepare(negotiated(contract)).unwrap();
        let permit = lane.claim_h2().unwrap();
        let (local, _silent_peer) = tokio::io::duplex(4096);
        let settings = Settings {
            setup_timeout: std::time::Duration::from_millis(10),
            ..Default::default()
        };
        let error = match role {
            Role::Client => permit.client(local, settings).await.err().unwrap(),
            Role::Server => permit.server(local, settings).await.err().unwrap(),
        };
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert_eq!(lane.ready(), Err(Error::NotReady));
        assert!(matches!(lane.claim_h2(), Err(Error::DuplicateLane)));
    }
}

#[test]
fn every_configured_peer_remains_required_without_pods_or_requests() {
    let mut pool = pool(4, 4);
    pool.require_peers(["source".into(), "second-source".into()])
        .unwrap();
    assert!(!pool.transport_ready());
    let lane = pool.prepare(negotiated(contract())).unwrap();
    ready(lane);
    assert!(!pool.transport_ready());
    let mut second = contract();
    second.peer_node = "second-source".into();
    ready(pool.prepare(negotiated(second)).unwrap());
    assert!(pool.transport_ready());
    pool.lane("source").unwrap().drain();
    assert!(!pool.transport_ready());
    assert!(pool.require_peers(["second-source".into()]).is_err());
}
