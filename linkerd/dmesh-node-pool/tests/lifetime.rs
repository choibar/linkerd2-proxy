mod support;
use dmesh_node_pool::{wire, *};
use std::sync::Arc;
use support::*;

#[test]
fn contract_rejects_worker_direction_version_and_owner_mismatch() {
    let c = contract();
    for change in 0..6 {
        let mut p = peer(&c);
        match change {
            0 => p.workers = 2.try_into().unwrap(),
            1 => p.role = c.role,
            2 => p.revision = 2.try_into().unwrap(),
            3 => p.local_node = "wrong-node".into(),
            4 => p.cluster = "wrong-cluster".into(),
            _ => {
                p.workers = 2.try_into().unwrap();
                p.owner = 1;
            }
        }
        assert!(matches!(
            c.negotiate(&p, wire::ALPN, wire::VERSION),
            Err(Error::Contract)
        ));
    }
    assert!(c.negotiate(&peer(&c), b"dmesh4/1", wire::VERSION).is_err());
    assert!(c.negotiate(&peer(&c), wire::ALPN, 0).is_err());
    assert!(c.negotiate(&peer(&c), b"dmesh-node-h2/1", 1).is_err());
    assert!(c.negotiate(&peer(&c), wire::ALPN, 1).is_err());
    let mut c = c;
    c.workers = 16.try_into().unwrap();
    c.owner = 7;
    assert!(c.negotiate(&peer(&c), wire::ALPN, wire::VERSION).is_ok());
    assert!(matches!(pool().prepare(negotiated(c)), Err(Error::Owner)));
}

#[test]
fn one_lane_per_peer_and_no_request_triggered_preparation() {
    let mut p = pool();
    assert!(matches!(p.lane("source"), Err(Error::NotReady)));
    let lane = p.prepare(negotiated(contract())).unwrap();
    assert_eq!(lane.ready(), Err(Error::NotReady));
    assert_eq!(
        lane.reserve(1, metadata(1, 3, 8080), Role::Server),
        Err(Error::NotReady)
    );
    ready(lane);
    assert!(matches!(lane.claim_h2(), Err(Error::DuplicateLane)));
    assert!(matches!(
        p.prepare(negotiated(contract())),
        Err(Error::DuplicateLane)
    ));
    assert_eq!(p.len(), 1);
    assert_eq!(
        p.lane("source")
            .unwrap()
            .reserve(1, metadata(1, 3, 8080), Role::Client),
        Err(Error::Direction)
    );
    assert_eq!(p.len(), 1);
}

#[test]
fn per_rpc_policy_and_fixed_identity_destination_and_generation() {
    let mut view = View::new();
    let mut p = pool();
    let lane = p.prepare(negotiated(contract())).unwrap();
    ready(lane);
    let one = lane.reserve(1, metadata(1, 3, 8080), Role::Server).unwrap();
    let two = lane.reserve(3, metadata(2, 4, 9090), Role::Server).unwrap();
    let three = lane.reserve(5, metadata(1, 3, 8080), Role::Server).unwrap();
    lane.authorize(two, &view, &request("/two")).unwrap();
    lane.authorize(one, &view, &request("/one")).unwrap();
    assert_eq!(
        lane.authorize(three, &view, &request("/deny")).unwrap_err(),
        Error::Denied
    );
    assert_eq!(view.policies.get(), 3);
    assert_eq!(
        lane.binding(one).unwrap().source.service_account.as_ref(),
        "caller-1"
    );
    assert_eq!(lane.binding(two).unwrap().registration.address.port(), 9090);
    let old = lane.binding(one).unwrap().registration.clone();
    old.revoke();
    view.register(3, 8080, 0, 2);
    assert_eq!(lane.binding(one).unwrap_err(), Error::Registration);
    assert_eq!(old.id.generation.get(), 1);
    assert_eq!(lane.binding(two).unwrap().source.uid, uid(2));
    assert_eq!(lane.release(two), Err(Error::Active));
    lane.retire(one).unwrap();
    assert_eq!(Arc::strong_count(&old), 2); // Binding pins the old generation through its fence.
    lane.release(one).unwrap();
    assert_eq!(Arc::strong_count(&old), 1);
    lane.retire(two).unwrap();
    lane.release(two).unwrap();
    lane.release(three).unwrap();
    assert_eq!(lane.retained(), 0);
}

#[test]
fn pending_cancellation_quarantine_and_late_completion() {
    let view = View::new();
    let mut p = pool();
    let lane = p.prepare(negotiated(contract())).unwrap();
    ready(lane);
    let t = lane.reserve(1, metadata(1, 3, 8080), Role::Server).unwrap();
    lane.retire(t).unwrap();
    assert_eq!(
        lane.authorize(t, &view, &request("/late")).unwrap_err(),
        Error::Cancelled
    );
    let concurrent = lane.reserve(3, metadata(1, 3, 8080), Role::Server).unwrap();
    let other = lane.reserve(5, metadata(2, 4, 9090), Role::Server).unwrap();
    lane.authorize(other, &view, &request("/other")).unwrap();
    lane.release(t).unwrap();
    assert_eq!(
        lane.reserve(3, metadata(1, 3, 8080), Role::Server),
        Err(Error::Stream)
    );
    let new = lane.reserve(7, metadata(1, 3, 8080), Role::Server).unwrap();
    lane.authorize(new, &view, &request("/new")).unwrap();
    assert_eq!(
        lane.authorize(t, &view, &request("/late")).unwrap_err(),
        Error::Stale
    );
    lane.drain();
    assert_eq!(lane.close(), Err(Error::Active));
    assert_eq!(
        lane.reserve(9, metadata(1, 3, 8080), Role::Server),
        Err(Error::NotReady)
    );
    for t in [concurrent, other, new] {
        lane.retire(t).unwrap();
        lane.release(t).unwrap();
    }
    lane.close().unwrap();
    p.remove_fenced("source").unwrap();
    let lane = p.prepare(negotiated(contract())).unwrap();
    ready(lane);
    let replacement = lane.reserve(1, metadata(1, 3, 8080), Role::Server).unwrap();
    assert_ne!(replacement.instance(), t.instance());
    assert_eq!(
        lane.authorize(t, &view, &request("/late")).unwrap_err(),
        Error::Stale
    );
    lane.authorize(replacement, &view, &request("/replacement"))
        .unwrap();
}

#[test]
fn unknown_wrong_node_nonlocal_or_revoked_workloads_never_deliver() {
    for case in 0..7 {
        let mut view = View::new();
        match case {
            0 => {
                view.pods.remove(&uid(1));
            }
            1 => view.pods.get_mut(&uid(1)).unwrap().node = "third-node".into(),
            2 => view.pods.get_mut(&uid(3)).unwrap().node = "third-node".into(),
            3 => {
                view.registrations.clear();
            }
            4 => view.registrations[&(uid(3), 8080, 0)].revoke(),
            5 => view.pods.get_mut(&uid(3)).unwrap().ip = "10.0.99.1".parse().unwrap(),
            _ => {
                view.registrations.clear();
                view.register(3, 8080, 1, 1);
            }
        }
        let mut p = pool();
        let lane = p.prepare(negotiated(contract())).unwrap();
        ready(lane);
        let t = lane.reserve(1, metadata(1, 3, 8080), Role::Server).unwrap();
        assert!(lane.authorize(t, &view, &request("/never")).is_err());
        assert!(lane.binding(t).is_err());
        assert_eq!(view.policies.get(), 0);
        assert_eq!(lane.retained(), 1); // Failure does not silently erase custody.
        lane.release(t).unwrap();
    }
}

#[test]
fn peer_budget_keeps_preparing_and_draining_lanes_charged() {
    let mut p = pool();
    p.prepare(negotiated(contract())).unwrap();
    let mut other = contract();
    other.peer_node = "second-source".into();
    p.prepare(negotiated(other.clone())).unwrap();
    other.peer_node = "third-source".into();
    assert!(matches!(
        p.prepare(negotiated(other.clone())),
        Err(Error::Capacity)
    ));
    p.lane("source").unwrap().drain();
    assert!(matches!(p.remove_fenced("source"), Err(Error::Active)));
    assert!(matches!(
        p.prepare(negotiated(other.clone())),
        Err(Error::Capacity)
    ));
    p.lane("source").unwrap().close().unwrap();
    p.remove_fenced("source").unwrap();
    p.prepare(negotiated(other.clone())).unwrap();
    assert_eq!(p.len(), 2);
    other.peer_node = "fourth-source".into();
    other.local_node = "different-local-node".into();
    assert!(matches!(p.prepare(negotiated(other)), Err(Error::Contract)));
}

#[test]
fn many_rpcs_share_one_lane_without_reusing_quarantined_stream_ids() {
    let mut p = pool();
    let lane = p.prepare(negotiated(contract())).unwrap();
    ready(lane);
    for stream in [0, 2, 0x8000_0001] {
        assert_eq!(
            lane.reserve(stream, metadata(1, 3, 8080), Role::Server),
            Err(Error::Stream)
        );
    }
    let mut tickets = Vec::new();
    for n in 0..512 {
        tickets.push(
            lane.reserve(2 * n + 1, metadata(1, 3, 8080), Role::Server)
                .unwrap(),
        );
    }
    assert_eq!(lane.retained(), 512);
    let first = tickets.remove(0);
    lane.retire(first).unwrap();
    assert_eq!(lane.release(tickets[0]), Err(Error::Active));
    assert_eq!(
        lane.reserve(1, metadata(1, 3, 8080), Role::Server),
        Err(Error::Stream)
    );
    // A retiring RPC pins its own resources without blocking another RPC.
    let extra = lane
        .reserve(1025, metadata(1, 3, 8080), Role::Server)
        .unwrap();
    assert_eq!(lane.retained(), 513);
    lane.release(first).unwrap();
    let last = lane
        .reserve(0x7fff_ffff, metadata(1, 3, 8080), Role::Server)
        .unwrap();
    for stream in [1, 0x8000_0001] {
        assert_eq!(
            lane.reserve(stream, metadata(1, 3, 8080), Role::Server),
            Err(Error::Stream)
        );
    }
    tickets.extend([extra, last]);
    for ticket in tickets {
        lane.retire(ticket).unwrap();
        lane.release(ticket).unwrap();
    }
    assert_eq!(lane.retained(), 0);
    lane.drain();
    lane.close().unwrap();
    assert_eq!(p.len(), 1);
}

#[test]
fn late_ticket_cannot_alias_the_same_stream_on_another_worker() {
    let mut c = contract();
    c.workers = 2.try_into().unwrap();
    let mut first = pool();
    let first_lane = first.prepare(negotiated(c.clone())).unwrap();
    ready(first_lane);
    let old = first_lane
        .reserve(1, metadata(1, 3, 8080), Role::Server)
        .unwrap();
    let mut second = Pool::new(1, 2.try_into().unwrap()).unwrap();
    c.owner = 1;
    let second_lane = second.prepare(negotiated(c)).unwrap();
    ready(second_lane);
    let new = second_lane
        .reserve(1, metadata(1, 3, 8080), Role::Server)
        .unwrap();
    assert_ne!(old.instance(), new.instance());
    let mut view = View::new();
    view.register(3, 8080, 1, 1);
    assert_eq!(
        second_lane
            .authorize(old, &view, &request("/late"))
            .unwrap_err(),
        Error::Stale
    );
    let binding = second_lane
        .authorize(new, &view, &request("/own-worker"))
        .unwrap();
    assert_eq!(binding.registration.owner, 1);
    assert_eq!(view.policies.get(), 1);
}
