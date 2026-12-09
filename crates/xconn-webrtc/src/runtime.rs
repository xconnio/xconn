use socket2::SockRef;
use std::{
    future::Future,
    io,
    net::{SocketAddr, TcpListener, UdpSocket},
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use webrtc::runtime::{
    AsyncInterval, AsyncTcpListener, AsyncTcpStream, AsyncUdpSocket, JoinHandle, Runtime, TokioRuntime,
};

const UDP_RECEIVE_BUFFER: usize = 1024 * 1024;

type Lookups = std::sync::Mutex<std::collections::HashMap<String, Vec<SocketAddr>>>;

/// STUN and TURN server addresses seen so far, shared by every connection.
fn lookups() -> &'static Lookups {
    static LOOKUPS: std::sync::OnceLock<Lookups> = std::sync::OnceLock::new();
    LOOKUPS.get_or_init(Default::default)
}

/// The connection driver waits for this lookup and handles nothing else meanwhile, so DNS that
/// hangs after a network change would stall an ICE restart.
const LOOKUP_TIMEOUT: Duration = Duration::from_millis(500);

/// Resolves `host`, waiting at most [`LOOKUP_TIMEOUT`]. A lookup that fails or runs late answers
/// with the last good addresses instead; one that runs late still updates them when it finishes.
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
            lookups.lock().unwrap().insert(key, addresses.clone());
        }
        Ok(addresses)
    };
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return lookup.await;
    };
    let result = match tokio::time::timeout(LOOKUP_TIMEOUT, runtime.spawn(lookup)).await {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => Err(io::Error::other(error)),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("looking up {host} timed out"),
        )),
    };
    match result {
        Ok(addresses) if !addresses.is_empty() => Ok(addresses),
        result => match lookups.lock().unwrap().get(&host) {
            Some(known) => Ok(known.clone()),
            None => result,
        },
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
        assert_eq!(lookups.lock().unwrap()[HOST], vec![address(2)]);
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
            lookups.lock().unwrap()[HOST],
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
            while lookups.lock().unwrap()[HOST] != vec![address(2)] {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("late answer not stored");
    }

    #[tokio::test]
    async fn unknown_servers_report_dns_errors_and_timeouts() {
        let lookups = fresh_lookups();
        let failed = resolve_cached(lookups, HOST.into(), |_| async { Err(io::Error::other("no network")) }).await;
        assert!(failed.is_err());
        let hanging = resolve_cached(lookups, HOST.into(), |_| {
            std::future::pending::<io::Result<Vec<SocketAddr>>>()
        })
        .await;
        assert_eq!(hanging.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(lookups.lock().unwrap().is_empty());
    }
}
