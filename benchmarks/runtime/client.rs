#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), xconn::Error> {
    let uri = std::env::args().nth(1).expect("missing router URI");
    let session = xconn::client::connect_anonymous(&uri, "realm1").await?;
    let reply = session.call("example.echo").arg("hello").send().await?;
    println!("{:?}", reply.args);
    session.leave().await
}
