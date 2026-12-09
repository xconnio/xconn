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

/// The connection driver waits for this lookup and handles nothing else meanwhile, so an ICE
/// restart after a network change, while DNS is still coming up, would stall the connection.
/// Answer from the last successful lookup and refresh it in the background; only a server never
/// resolved before waits for DNS.
async fn resolve_cached<R, F>(lookups: &'static Lookups, host: String, resolve: R) -> io::Result<Vec<SocketAddr>>
where
    R: Fn(String) -> F,
    F: Future<Output = io::Result<Vec<SocketAddr>>> + Send + 'static,
{
    let known = lookups.lock().unwrap().get(&host).cloned();
    let lookup = resolve(host.clone());
    if let Some(addresses) = known
        && let Ok(runtime) = tokio::runtime::Handle::try_current()
    {
        runtime.spawn(async move {
            if let Ok(fresh) = lookup.await
                && !fresh.is_empty()
            {
                lookups.lock().unwrap().insert(host, fresh);
            }
        });
        return Ok(addresses);
    }
    let addresses = lookup.await?;
    if !addresses.is_empty() {
        lookups.lock().unwrap().insert(host, addresses.clone());
    }
    Ok(addresses)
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

    fn fresh_lookups() -> &'static Lookups {
        Box::leak(Box::default())
    }

    fn address(port: u16) -> SocketAddr {
        SocketAddr::from(([192, 0, 2, 1], port))
    }

    // After a network change DNS may hang; a server resolved before must not wait for it.
    #[tokio::test]
    async fn known_servers_answer_while_dns_hangs() {
        let lookups = fresh_lookups();
        let first = resolve_cached(lookups, "stun.example:3478".into(), |_| async { Ok(vec![address(1)]) }).await;
        assert_eq!(first.unwrap(), vec![address(1)]);

        let hanging = resolve_cached(lookups, "stun.example:3478".into(), |_| {
            std::future::pending::<io::Result<Vec<SocketAddr>>>()
        });
        let answer = tokio::time::timeout(Duration::from_secs(1), hanging).await;
        assert_eq!(answer.expect("waited for DNS").unwrap(), vec![address(1)]);
    }

    #[tokio::test]
    async fn known_servers_are_refreshed_in_the_background() {
        let lookups = fresh_lookups();
        resolve_cached(lookups, "stun.example:3478".into(), |_| async { Ok(vec![address(1)]) })
            .await
            .unwrap();

        let answer = resolve_cached(lookups, "stun.example:3478".into(), |_| async { Ok(vec![address(2)]) }).await;
        assert_eq!(answer.unwrap(), vec![address(1)]);
        tokio::time::timeout(Duration::from_secs(1), async {
            while lookups.lock().unwrap()["stun.example:3478"] != vec![address(2)] {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("refresh not stored");

        // A failed refresh keeps the last good answer.
        resolve_cached(lookups, "stun.example:3478".into(), |_| async {
            Err(io::Error::other("no network"))
        })
        .await
        .unwrap();
        tokio::task::yield_now().await;
        assert_eq!(lookups.lock().unwrap()["stun.example:3478"], vec![address(2)]);
    }

    #[tokio::test]
    async fn unknown_servers_wait_for_dns_and_report_its_errors() {
        let lookups = fresh_lookups();
        let failed = resolve_cached(lookups, "stun.example:3478".into(), |_| async {
            Err(io::Error::other("no network"))
        })
        .await;
        assert!(failed.is_err());
        assert!(lookups.lock().unwrap().is_empty());
    }
}
