use xconn::{Codec, Result as RpcResult, Router, router::RealmConfig};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), xconn::Error> {
    let router = Router::new();
    router.add_realm("realm1", RealmConfig::default())?;
    let session = router
        .connect_internal("realm1", "backend", "trusted", Box::new(Codec::MsgPack))
        .await?;
    session
        .register(
            "example.echo",
            |inv| async move { RpcResult::new(inv.args, inv.kwargs) },
        )
        .send()
        .await?;
    let reply = session.call("example.echo").arg("hello").send().await?;
    assert!(reply.error.is_none());
    session.leave().await?;
    router.close();
    Ok(())
}
