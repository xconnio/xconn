//! Run with cargo run --locked -p xconn --features services,webrtc --example peer
use xconn::{Client, Codec, Peer, PeerClient, PeerConfig, Result as RpcResult, Router, router::RealmConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Two independent signaling sessions on a local hub. In separate applications,
    // each side connects to the same hub realm with its own credentials.
    let hub = Router::new();
    hub.add_realm("cloud", RealmConfig::default())?;
    let upstream = hub
        .connect_internal("cloud", "device", "trusted", Box::new(Codec::Cbor))
        .await?;
    let caller = hub
        .connect_internal("cloud", "viewer", "trusted", Box::new(Codec::Cbor))
        .await?;
    let config = PeerConfig {
        ice_servers: vec![],
        ..Default::default()
    };

    let peer = Peer::new("device", RealmConfig::default()).await?;
    let registration = peer
        .session()
        .register("app.echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
        .send()
        .await?;
    if let Some(error) = registration.error {
        return Err(xconn::Error::application(error).into());
    }
    let endpoint = peer.expose_with_config(&upstream, "alice", config.clone()).await?;

    let alice = Client::default()
        .connect_peer_with_config(&caller, "alice", config)
        .await?;
    endpoint.close().await;
    hub.close();

    let result = alice.call("app.echo").arg("hello").send().await?;
    assert_eq!(result.args, Some(vec!["hello".into()]));
    println!("Received hello after closing the hub");
    alice.leave().await?;
    peer.close().await;
    Ok(())
}
