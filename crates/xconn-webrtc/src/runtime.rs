#[cfg(feature = "services")]
use rtc::ice::url::Url;
use socket2::SockRef;
use std::{
    future::Future,
    io,
    net::{SocketAddr, TcpListener, UdpSocket},
    pin::Pin,
    sync::Arc,
    time::Duration,
};
#[cfg(feature = "services")]
use webrtc::peer_connection::RTCIceServer;
use webrtc::runtime::{
    AsyncInterval, AsyncTcpListener, AsyncTcpStream, AsyncUdpSocket, JoinHandle, Runtime, TokioRuntime,
};

const UDP_RECEIVE_BUFFER: usize = 1024 * 1024;

type Lookups = tokio::sync::watch::Sender<std::collections::HashMap<String, Vec<SocketAddr>>>;

/// STUN and TURN server addresses seen so far, shared by every connection.
fn lookups() -> &'static Lookups {
    static LOOKUPS: std::sync::OnceLock<Lookups> = std::sync::OnceLock::new();
    LOOKUPS.get_or_init(Default::default)
}

/// How long a lookup may take when there are earlier addresses to use instead, so DNS that hangs
/// after a network change does not hold up an ICE restart.
const LOOKUP_TIMEOUT: Duration = Duration::from_millis(500);

/// Resolves `host`. A lookup that fails or outlasts [`LOOKUP_TIMEOUT`] answers with the last good
/// addresses instead; one that runs late still updates them when it finishes. Without earlier
/// addresses there is nothing to fall back on, so only webrtc's own timeout limits the wait.
async fn resolve_cached<R, F>(lookups: &'static Lookups, host: String, resolve: R) -> io::Result<Vec<SocketAddr>>
where
    R: Fn(String) -> F,
    F: Future<Output = io::Result<Vec<SocketAddr>>> + Send + 'static,
{
    let lookup = resolve(host.clone());
    let key = host.clone();
    let lookup = async move {
        let addresses = lookup.await?;
        if !addresses.is_empty() {
            lookups.send_modify(|known| {
                known.insert(key, addresses.clone());
            });
        }
        Ok(addresses)
    };
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return lookup.await;
    };
    let known = async {
        if lookups.borrow().contains_key(&host) {
            tokio::time::sleep(LOOKUP_TIMEOUT).await;
        }
        // Another lookup may learn the addresses first.
        let _ = lookups.subscribe().wait_for(|known| known.contains_key(&host)).await;
    };
    let result = tokio::select! {
        biased;
        result = runtime.spawn(lookup) => result.unwrap_or_else(|error| Err(io::Error::other(error))),
        _ = known => Err(io::ErrorKind::TimedOut.into()),
    };
    match result {
        Ok(addresses) if !addresses.is_empty() => Ok(addresses),
        result => match lookups.borrow().get(&host) {
            Some(known) => Ok(known.clone()),
            None => result,
        },
    }
}

/// How long an early lookup waits for an answer before asking again, in case it was lost.
#[cfg(feature = "services")]
const EARLY_RETRY: Duration = Duration::from_secs(1);

/// Looks up `servers` in the background, so a later connection finds their addresses known.
#[cfg(feature = "services")]
pub(crate) fn look_up_early(servers: &[RTCIceServer]) {
    for host in server_hosts(servers) {
        tokio::spawn(learn_early(lookups(), host, |host: String| async move {
            TokioRuntime.resolve_host(&host).await
        }));
    }
}

/// The `host:port` that webrtc resolves for each server.
#[cfg(feature = "services")]
fn server_hosts(servers: &[RTCIceServer]) -> Vec<String> {
    servers
        .iter()
        .flat_map(|server| &server.urls)
        .filter_map(|url| Url::parse_url(url.split('?').next()?).ok())
        // An address needs no lookup.
        .filter(|url| url.host.parse::<std::net::IpAddr>().is_err())
        .map(|url| format!("{}:{}", url.host, url.port))
        .collect()
}

#[cfg(feature = "services")]
async fn learn_early<R, F>(lookups: &'static Lookups, host: String, resolve: R)
where
    R: Fn(String) -> F,
    F: Future<Output = io::Result<Vec<SocketAddr>>> + Send + 'static,
{
    let mut attempts = tokio::time::interval(EARLY_RETRY);
    for _ in 0..3 {
        attempts.tick().await;
        if lookups.borrow().contains_key(&host) {
            return;
        }
        let _ = tokio::time::timeout(EARLY_RETRY, resolve_cached(lookups, host.clone(), &resolve)).await;
    }
}

#[derive(Debug)]
pub(crate) struct WebRtcRuntime;

impl Runtime for WebRtcRuntime {
    fn wrap_udp_socket(&self, socket: UdpSocket) -> io::Result<Arc<dyn AsyncUdpSocket>> {
        let options = SockRef::from(&socket);
        // Give the connection driver room to receive bursts while it handles other events.
        // Preserve a larger OS default and let the OS cap the request where necessary.
        if options.recv_buffer_size().is_ok_and(|size| size < UDP_RECEIVE_BUFFER) {
            let _ = options.set_recv_buffer_size(UDP_RECEIVE_BUFFER);
        }
        TokioRuntime.wrap_udp_socket(socket)
    }

    fn spawn(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) -> Box<dyn JoinHandle> {
        TokioRuntime.spawn(future)
    }

    fn spawn_reactor(
        &self,
        reactor_pool_size: usize,
        future: Pin<Box<dyn Future<Output = ()> + Send>>,
    ) -> Box<dyn JoinHandle> {
        TokioRuntime.spawn_reactor(reactor_pool_size, future)
    }

    fn wrap_tcp_listener(&self, listener: TcpListener) -> io::Result<Arc<dyn AsyncTcpListener>> {
        TokioRuntime.wrap_tcp_listener(listener)
    }

    fn connect_tcp(
        &self,
        remote_addr: SocketAddr,
    ) -> Pin<Box<dyn Future<Output = io::Result<Arc<dyn AsyncTcpStream>>> + Send + '_>> {
        TokioRuntime.connect_tcp(remote_addr)
    }

    fn resolve_host<'a>(
        &'a self,
        host: &'a str,
    ) -> Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send + 'a>> {
        Box::pin(resolve_cached(lookups(), host.to_owned(), |host: String| async move {
            TokioRuntime.resolve_host(&host).await
        }))
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        TokioRuntime.sleep(duration)
    }

    fn interval(&self, period: Duration) -> Box<dyn AsyncInterval> {
        TokioRuntime.interval(period)
    }

    fn block_on(&self, future: Pin<Box<dyn Future<Output = ()> + '_>>) {
        TokioRuntime.block_on(future)
    }

    fn yield_now(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        TokioRuntime.yield_now()
    }

    fn name(&self) -> &'static str {
        TokioRuntime.name()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOST: &str = "stun.example:3478";

    fn fresh_lookups() -> &'static Lookups {
        Box::leak(Box::default())
    }

    fn address(port: u16) -> SocketAddr {
        SocketAddr::from(([192, 0, 2, 1], port))
    }

    async fn learn(lookups: &'static Lookups, port: u16) {
        let answer = resolve_cached(lookups, HOST.into(), move |_| async move { Ok(vec![address(port)]) }).await;
        assert_eq!(answer.unwrap(), vec![address(port)]);
    }

    #[tokio::test]
    async fn a_fresh_answer_wins_over_the_last_one() {
        let lookups = fresh_lookups();
        learn(lookups, 1).await;
        learn(lookups, 2).await;
        assert_eq!(lookups.borrow()[HOST], vec![address(2)]);
    }

    // After a network change DNS may hang or fail; a server resolved before answers anyway.
    #[tokio::test]
    async fn known_servers_answer_when_dns_hangs_or_fails() {
        let lookups = fresh_lookups();
        learn(lookups, 1).await;

        let hanging = resolve_cached(lookups, HOST.into(), |_| {
            std::future::pending::<io::Result<Vec<SocketAddr>>>()
        });
        let answer = tokio::time::timeout(LOOKUP_TIMEOUT * 4, hanging).await;
        assert_eq!(answer.expect("waited past the timeout").unwrap(), vec![address(1)]);

        let failed = resolve_cached(lookups, HOST.into(), |_| async { Err(io::Error::other("no network")) }).await;
        assert_eq!(failed.unwrap(), vec![address(1)]);
        assert_eq!(
            lookups.borrow()[HOST],
            vec![address(1)],
            "a failure keeps the last answer"
        );
    }

    #[tokio::test]
    async fn a_late_answer_still_updates_the_cache() {
        let lookups = fresh_lookups();
        learn(lookups, 1).await;
        let finished = Arc::new(tokio::sync::Notify::new());
        let notify = finished.clone();
        let late = resolve_cached(lookups, HOST.into(), move |_| {
            let notify = notify.clone();
            async move {
                tokio::time::sleep(LOOKUP_TIMEOUT * 2).await;
                notify.notify_one();
                Ok(vec![address(2)])
            }
        })
        .await;
        assert_eq!(late.unwrap(), vec![address(1)]);
        finished.notified().await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while lookups.borrow()[HOST] != vec![address(2)] {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("late answer not stored");
    }

    // Giving up on the first lookup would leave the connection without a public candidate.
    #[tokio::test]
    async fn a_slow_first_lookup_still_answers() {
        let lookups = fresh_lookups();
        let slow = resolve_cached(lookups, HOST.into(), |_| async {
            tokio::time::sleep(LOOKUP_TIMEOUT * 2).await;
            Ok(vec![address(1)])
        });
        assert_eq!(slow.await.unwrap(), vec![address(1)]);
        assert_eq!(lookups.borrow()[HOST], vec![address(1)]);
    }

    #[tokio::test]
    async fn a_hanging_first_lookup_uses_addresses_learned_meanwhile() {
        let lookups = fresh_lookups();
        let hanging = resolve_cached(lookups, HOST.into(), |_| {
            std::future::pending::<io::Result<Vec<SocketAddr>>>()
        });
        let (answer, ()) = tokio::join!(tokio::time::timeout(LOOKUP_TIMEOUT / 2, hanging), learn(lookups, 1));
        assert_eq!(answer.expect("ignored the learned address").unwrap(), vec![address(1)]);
    }

    #[cfg(feature = "services")]
    #[tokio::test]
    async fn an_early_lookup_asks_again_when_the_answer_is_lost() {
        let lookups = fresh_lookups();
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = asked.clone();
        learn_early(lookups, HOST.into(), move |_| {
            let lost = count.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0;
            async move {
                if lost {
                    std::future::pending::<()>().await;
                }
                Ok(vec![address(1)])
            }
        })
        .await;
        assert_eq!(lookups.borrow()[HOST], vec![address(1)]);
        assert_eq!(asked.load(std::sync::atomic::Ordering::Relaxed), 2);
    }

    #[cfg(feature = "services")]
    #[test]
    fn early_lookups_use_the_names_webrtc_resolves() {
        let servers = [RTCIceServer {
            urls: [
                "stun:stun.example",
                "turn:turn.example:5000?transport=udp",
                "stun:192.0.2.1:3478",
                "nonsense",
            ]
            .map(Into::into)
            .into(),
            ..Default::default()
        }];
        assert_eq!(server_hosts(&servers), ["stun.example:3478", "turn.example:5000"]);
    }

    #[tokio::test]
    async fn unknown_servers_report_dns_errors() {
        let lookups = fresh_lookups();
        let failed = resolve_cached(lookups, HOST.into(), |_| async { Err(io::Error::other("no network")) }).await;
        assert!(failed.is_err());
        assert!(lookups.borrow().is_empty());
    }
}
