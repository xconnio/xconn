#![cfg(feature = "cluster")]
use std::time::Duration;
use xconn_cluster::wire::{Invoke, Match};
use xconn_core::{
    Codec, Result as RpcResult, Router, Session,
    cluster::{Cluster, ClusterConfig, ClusterPeer, NodeState},
};

fn config(node: u16) -> ClusterConfig {
    ClusterConfig::new(node, "test", vec![5; 32], "127.0.0.1:0".parse().unwrap())
}

async fn dial(two: &Cluster) -> (Router, Cluster) {
    let mut cfg = config(1);
    cfg.peers.push(ClusterPeer::with_node(two.local_addr.to_string(), 2));
    Router::clustered(cfg).await.unwrap()
}

async fn connect(router: &Router, realm: &str, name: &str) -> Session {
    router
        .connect_internal(realm, name, "trusted", Box::new(Codec::Cbor))
        .await
        .unwrap()
}

async fn wait(router: &Router, node: u16, condition: impl Fn(&NodeState) -> bool) -> NodeState {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(state) = router.peer_state(node)
                && condition(&state)
            {
                return state;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("cluster state did not converge")
}

async fn register(session: &Session) -> i64 {
    let r = session
        .register("test.", |_| async { RpcResult::default() })
        .option("match", "prefix")
        .option("invoke", "roundrobin")
        .send()
        .await
        .unwrap();
    assert!(r.error.is_none());
    r.registration_id
}

async fn subscribe(session: &Session) -> i64 {
    let r = session
        .subscribe("event.", |_| async {})
        .option("match", "prefix")
        .send()
        .await
        .unwrap();
    assert!(r.error.is_none());
    r.subscription_id
}

#[tokio::test]
async fn snapshot_then_deltas_across_realms() {
    let (second, two) = Router::clustered(config(2)).await.unwrap();
    second.add_realm("a", Default::default()).unwrap();
    second.add_realm("b", Default::default()).unwrap();
    let a = connect(&second, "a", "alice").await;
    let reg = register(&a).await;
    let sub = subscribe(&a).await;
    let (first, _one) = dial(&two).await;
    let state = wait(&first, 2, |_| true).await;
    assert_eq!(state.sessions.len(), 1);
    assert_eq!(state.sessions.values().next().unwrap().authid, "alice");
    let entry = state.registrations.values().next().unwrap();
    assert_eq!(entry.matching, Match::Prefix);
    assert_eq!(entry.invoke, Invoke::RoundRobin);
    assert_eq!(state.subscriptions.len(), 1);
    let b = connect(&second, "b", "bob").await;
    register(&b).await;
    subscribe(&b).await;
    let shared = connect(&second, "a", "charlie").await;
    assert_eq!(register(&shared).await, reg);
    assert_eq!(subscribe(&shared).await, sub);
    let state = wait(&first, 2, |s| s.registrations.len() == 3 && s.subscriptions.len() == 2).await;
    assert_eq!(state.sessions.len(), 3);
    a.unsubscribe(sub).await.unwrap();
    a.unregister(reg).await.unwrap();
    let state = wait(&first, 2, |s| s.registrations.len() == 2).await;
    assert_eq!(state.subscriptions.len(), 2);
    shared.leave().await.unwrap();
    let state = wait(&first, 2, |s| s.sessions.len() == 2).await;
    assert_eq!(state.registrations.len(), 1);
    assert_eq!(state.subscriptions.len(), 1);
    assert_eq!(state.subscriptions.values().next().unwrap().realm, "b");
    two.shutdown().await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while first.peer_state(2).is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_replays_current_state() {
    let (second, two) = Router::clustered(config(2)).await.unwrap();
    let (first, one) = dial(&two).await;
    first.add_realm("a", Default::default()).unwrap();
    let a = connect(&first, "a", "alice").await;
    let reg = register(&a).await;
    wait(&second, 1, |s| s.registrations.len() == 1).await;
    one.link(2).unwrap().close();
    a.unregister(reg).await.unwrap();
    subscribe(&a).await;
    wait(&second, 1, |s| s.registrations.is_empty() && s.subscriptions.len() == 1).await;
}

#[tokio::test]
async fn an_entry_too_large_to_replicate_does_not_break_the_link() {
    let (second, two) = Router::clustered(config(2)).await.unwrap();
    second.add_realm("a", Default::default()).unwrap();
    let a = connect(&second, "a", "alice").await;
    // Larger than the 64 KiB every peer accepts: kept local, never sent.
    let huge = format!("event.{}", "x".repeat(70 * 1024));
    let r = a.subscribe(&huge, |_| async {}).send().await.unwrap();
    assert!(r.error.is_none());
    // Node 1 accepts only the smallest frames allowed.
    let mut cfg = config(1);
    cfg.max_frame = 64 * 1024;
    cfg.peers.push(ClusterPeer::with_node(two.local_addr.to_string(), 2));
    let (first, _one) = Router::clustered(cfg).await.unwrap();
    wait(&first, 2, |state| state.sessions.len() == 1).await;
    // The link stays up and later changes still arrive.
    subscribe(&a).await;
    let state = wait(&first, 2, |state| state.subscriptions.len() == 1).await;
    assert_eq!(state.subscriptions.values().next().unwrap().topic, "event.");
}
