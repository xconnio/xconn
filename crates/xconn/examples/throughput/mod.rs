use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use xconn::{
    Codec,
    client::Client,
    router::{RealmConfig, Router},
    server::Server,
    session::Session,
};

// Measure with the allocator of the xconn CLI. glibc is slow to free memory allocated on another thread.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

pub async fn connect(router: &Router, url: Option<&str>, realm: &str, codec: Codec) -> Session {
    let auth = Box::new(AnonymousAuthenticator::default());
    let codec = Box::new(codec);
    match url {
        Some(url) => Client::new(codec, auth).connect(url, realm).await.unwrap(),
        None => router.connect(realm, codec, auth).await.unwrap(),
    }
}

pub async fn listen(router: &Router, transport: &str) -> Server {
    let addr = "127.0.0.1:0".parse().unwrap();
    match transport {
        "rs" => Server::rawsocket(router.clone(), addr).await.unwrap(),
        "ws" => Server::websocket(router.clone(), addr).await.unwrap(),
        #[cfg(feature = "yamux")]
        "yamux" => Server::yamux(router.clone(), addr).await.unwrap(),
        _ => panic!("Expected rs, ws or yamux (requires the yamux feature)"),
    }
}

pub fn create_router(realms: usize) -> Router {
    let router = Router::new();
    for i in 0..realms {
        router.add_realm(format!("realm{i}"), RealmConfig::default()).unwrap();
    }
    router
}

pub fn runtime(workers: &str) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers.parse().unwrap())
        .enable_all()
        .build()
        .unwrap()
}
