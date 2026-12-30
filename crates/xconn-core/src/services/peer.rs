//! Select a session for new calls without replaying or migrating existing work.
use crate::{Error, session::Session};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;

/// An independently authenticated direct session and its owned transport.
#[async_trait::async_trait]
pub trait DirectConnection: Send + Sync + 'static {
    fn session(&self) -> &Session;

    /// Whether new calls may use this connection. A transport that can tell its path is
    /// interrupted before the session ends reports it here, so new calls use the hub meanwhile.
    fn usable(&self) -> bool {
        self.session().connected()
    }

    /// Signal changes in usability while the session stays open.
    fn usability(&self) -> Option<watch::Receiver<bool>> {
        None
    }

    async fn close(&self);
}

pub type Connector<C> = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<C, Error>> + Send>> + Send + Sync>;

#[derive(Clone, Copy, Debug)]
pub struct RetryPolicy {
    pub initial: Duration,
    pub maximum: Duration,
    pub connect_timeout: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            initial: Duration::from_secs(1),
            maximum: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(20),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionPath {
    Routed,
    Direct,
    Closed,
}

#[derive(Clone, Debug)]
pub struct Status {
    pub path: ConnectionPath,
    pub direct_error: Option<String>,
}

/// Borrows the hub session and owns only its direct connections and retry worker.
/// Subscriptions and registrations belong on the original hub session.
/// A direct connection outlives the hub session; the peer closes once neither is left.
pub struct ManagedConnection<C: DirectConnection> {
    hub: Session,
    direct: watch::Receiver<Option<Arc<C>>>,
    last_error: Arc<Mutex<Option<String>>>,
    stop: watch::Sender<bool>,
    done: watch::Receiver<bool>,
}

impl<C: DirectConnection> ManagedConnection<C> {
    pub fn start(hub: Session, connect: Connector<C>, policy: RetryPolicy) -> Result<Self, Error> {
        if policy.initial.is_zero() || policy.maximum < policy.initial || policy.connect_timeout.is_zero() {
            return Err(Error::new("invalid peer retry policy"));
        }
        if !hub.connected() {
            return Err(Error::new("hub session is disconnected"));
        }
        let (active, direct) = watch::channel(None);
        let last_error = Arc::new(Mutex::new(None));
        let failure = last_error.clone();
        let upstream = hub.clone();
        let (stop, mut stopping) = watch::channel(false);
        let (finished, done) = watch::channel(false);
        tokio::spawn(async move {
            let mut delay = policy.initial;
            loop {
                let attempt = tokio::select! {
                    biased;
                    _ = stopping.wait_for(|stop| *stop) => break,
                    _ = upstream.wait_disconnect() => break,
                    result = tokio::time::timeout(policy.connect_timeout, connect()) => result,
                };
                let connected = match attempt {
                    Ok(Ok(connection)) => Some(connection),
                    Ok(Err(error)) => {
                        *failure.lock().unwrap() = Some(error.to_string());
                        None
                    }
                    Err(_) => {
                        *failure.lock().unwrap() = Some("direct connection timed out".into());
                        None
                    }
                };
                if let Some(connection) = connected {
                    let connection = Arc::new(connection);
                    // A direct endpoint must serve the same destination realm.
                    if connection.session().details().realm() != upstream.details().realm() {
                        *failure.lock().unwrap() = Some("direct endpoint realm mismatch".into());
                        connection.close().await;
                    } else {
                        failure.lock().unwrap().take();
                        active.send_replace(Some(connection.clone()));
                        tokio::select! {
                            biased;
                            _ = stopping.wait_for(|stop| *stop) => {},
                            _ = connection.session().wait_disconnect() => {},
                        }
                        active.send_replace(None);
                        connection.close().await;
                        delay = policy.initial;
                    }
                }
                if !upstream.connected() {
                    break;
                }
                tokio::select! {
                    biased;
                    _ = stopping.wait_for(|stop| *stop) => break,
                    _ = upstream.wait_disconnect() => break,
                    _ = tokio::time::sleep(delay) => {},
                }
                delay = delay.saturating_mul(2).min(policy.maximum);
            }
            finished.send_replace(true);
        });
        Ok(Self {
            hub,
            direct,
            last_error,
            stop,
            done,
        })
    }

    /// Snapshot a path once, before preparing arguments or dispatching the call.
    /// A subsequent transport error must be returned, never retried on another path.
    pub fn session(&self) -> Result<Session, Error> {
        self.session_for("")
    }

    pub fn session_for(&self, procedure: &str) -> Result<Session, Error> {
        self.ensure_open()?;
        Ok(self
            .direct_for(procedure)
            .map_or_else(|| self.hub.clone(), |connection| connection.session().clone()))
    }

    pub fn direct(&self) -> Option<Arc<C>> {
        self.direct
            .borrow()
            .as_ref()
            .filter(|connection| connection.usable())
            .cloned()
    }

    /// Meta operations, history and direct negotiation use the hub's identity/state.
    pub fn direct_for(&self, procedure: &str) -> Option<Arc<C>> {
        if procedure.starts_with("wamp.")
            || procedure.starts_with("io.xconn.peer.")
            || matches!(procedure, "io.xconn.probe" | "io.xconn.history")
        {
            return None;
        }
        self.direct()
    }

    pub fn status(&self) -> Status {
        let path = if self.ensure_open().is_err() {
            ConnectionPath::Closed
        } else if self.direct().is_some() {
            ConnectionPath::Direct
        } else {
            ConnectionPath::Routed
        };
        Status {
            path,
            direct_error: self.last_error(),
        }
    }

    /// Wait for a different path, returning immediately if it already changed.
    pub async fn wait_path_change(&self, previous: ConnectionPath) -> ConnectionPath {
        let mut direct = self.direct.clone();
        loop {
            let mut usability = direct.borrow_and_update().as_ref().and_then(|c| c.usability());
            if let Some(receiver) = &mut usability {
                receiver.mark_unchanged();
            }
            let path = self.status().path;
            if path != previous || path == ConnectionPath::Closed {
                return path;
            }
            tokio::select! {
                _ = self.wait_closed() => return ConnectionPath::Closed,
                _ = direct.changed() => {},
                _ = async {
                    if let Some(receiver) = &mut usability {
                        let _ = receiver.changed().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {},
            }
        }
    }

    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }

    pub fn ensure_open(&self) -> Result<(), Error> {
        let hub_or_direct = self.hub.connected() || self.direct.borrow().is_some();
        if *self.stop.borrow() || *self.done.borrow() || !hub_or_direct {
            return Err(Error::new("peer is closed"));
        }
        Ok(())
    }

    pub fn closed(&self) -> watch::Receiver<bool> {
        self.done.clone()
    }

    pub async fn wait_closed(&self) {
        let mut done = self.done.clone();
        let _ = done.wait_for(|done| *done).await;
    }

    pub async fn close(&self) {
        self.stop.send_replace(true);
        self.wait_closed().await;
    }
}

impl<C: DirectConnection> Drop for ManagedConnection<C> {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Codec, RpcResult,
        router::{RealmConfig, Router},
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::{Mutex as AsyncMutex, mpsc};

    struct Direct {
        session: Session,
        closed: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl DirectConnection for Direct {
        fn session(&self) -> &Session {
            &self.session
        }

        async fn close(&self) {
            self.closed.fetch_add(1, Ordering::SeqCst);
            let _ = self.session.close().await;
        }
    }

    async fn joined(router: &Router) -> Session {
        router
            .connect_internal("realm", "client", "trusted", Box::new(Codec::Cbor))
            .await
            .unwrap()
    }

    async fn routed(router: &Router, label: &'static str) -> Session {
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let backend = joined(router).await;
        backend
            .register("app.path", move |_| async move { RpcResult::arg(label) })
            .send()
            .await
            .unwrap();
        backend
    }

    async fn until(mut check: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !check() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn direct_loss_falls_back_and_reconnects_without_closing_the_hub() {
        let hub_router = Router::new();
        let hub_backend = routed(&hub_router, "hub").await;
        let direct_router = Router::new();
        let direct_backend = routed(&direct_router, "direct").await;
        let hub = joined(&hub_router).await;
        let (tx, rx) = mpsc::channel::<Session>(2);
        let rx = Arc::new(AsyncMutex::new(rx));
        let closed = Arc::new(AtomicUsize::new(0));
        let counter = closed.clone();
        let peer = ManagedConnection::start(
            hub.clone(),
            Arc::new(move || {
                let rx = rx.clone();
                let closed = counter.clone();
                Box::pin(async move {
                    Ok(Direct {
                        session: rx.lock().await.recv().await.unwrap(),
                        closed,
                    })
                })
            }),
            RetryPolicy {
                initial: Duration::from_millis(10),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            peer.session().unwrap().call("app.path").send().await.unwrap().args,
            Some(vec!["hub".into()])
        );
        let first = joined(&direct_router).await;
        tx.send(first.clone()).await.unwrap();
        until(|| peer.direct().is_some()).await;
        assert_eq!(
            peer.session().unwrap().call("app.path").send().await.unwrap().args,
            Some(vec!["direct".into()])
        );
        // The hub's router answers these, so they never take the direct path.
        let id = |procedure| peer.session_for(procedure).unwrap().details().id();
        assert_eq!(id("io.xconn.probe"), id("wamp.session.get"));
        assert_eq!(id("io.xconn.history"), id("wamp.session.get"));
        assert_ne!(id("io.xconn.probe"), id("app.path"));
        first.close().await.unwrap();
        until(|| peer.direct().is_none()).await;
        assert_eq!(
            peer.session().unwrap().call("app.path").send().await.unwrap().args,
            Some(vec!["hub".into()])
        );
        tx.send(joined(&direct_router).await).await.unwrap();
        until(|| peer.direct().is_some()).await;
        peer.close().await;
        assert!(peer.session().is_err());
        assert!(hub.connected());
        assert_eq!(closed.load(Ordering::SeqCst), 2);
        hub.close().await.unwrap();
        hub_backend.close().await.unwrap();
        direct_backend.close().await.unwrap();
        hub_router.close();
        direct_router.close();
    }

    #[tokio::test]
    async fn direct_outlives_the_hub_and_the_peer_closes_after_it() {
        let hub_router = Router::new();
        let hub_backend = routed(&hub_router, "hub").await;
        let direct_router = Router::new();
        let direct_backend = routed(&direct_router, "direct").await;
        let hub = joined(&hub_router).await;
        let direct = joined(&direct_router).await;
        let closed = Arc::new(AtomicUsize::new(0));
        let (session, counter) = (direct.clone(), closed.clone());
        let attempts = Arc::new(AtomicUsize::new(0));
        let count = attempts.clone();
        let peer = ManagedConnection::start(
            hub.clone(),
            Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
                let (session, closed) = (session.clone(), counter.clone());
                Box::pin(async move { Ok(Direct { session, closed }) })
            }),
            RetryPolicy {
                initial: Duration::from_millis(10),
                ..Default::default()
            },
        )
        .unwrap();
        until(|| peer.direct().is_some()).await;

        hub.close().await.unwrap();
        assert!(peer.ensure_open().is_ok(), "the direct connection keeps the peer open");
        assert_eq!(peer.status().path, ConnectionPath::Direct);
        assert_eq!(
            peer.session().unwrap().call("app.path").send().await.unwrap().args,
            Some(vec!["direct".into()])
        );
        assert_eq!(closed.load(Ordering::SeqCst), 0, "the direct connection is kept");

        direct.close().await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), peer.wait_closed())
            .await
            .unwrap();
        assert!(peer.session().is_err());
        assert_eq!(peer.status().path, ConnectionPath::Closed);
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "no hub to negotiate another");
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        hub_backend.close().await.unwrap();
        direct_backend.close().await.unwrap();
        hub_router.close();
        direct_router.close();
    }

    // A direct session whose path is interrupted while it stays open, as WebRTC's is while ICE
    // is disconnected.
    struct Interruptible {
        session: Session,
        usable: watch::Receiver<bool>,
        closed: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl DirectConnection for Interruptible {
        fn session(&self) -> &Session {
            &self.session
        }

        fn usable(&self) -> bool {
            *self.usable.borrow() && self.session.connected()
        }

        fn usability(&self) -> Option<watch::Receiver<bool>> {
            Some(self.usable.clone())
        }

        async fn close(&self) {
            self.closed.fetch_add(1, Ordering::SeqCst);
            let _ = self.session.close().await;
        }
    }

    #[tokio::test]
    async fn interrupted_direct_uses_the_hub_until_it_recovers() {
        let hub_router = Router::new();
        let hub_backend = routed(&hub_router, "hub").await;
        let direct_router = Router::new();
        let direct_backend = routed(&direct_router, "direct").await;
        let hub = joined(&hub_router).await;
        let direct = joined(&direct_router).await;
        let (usable, changes) = watch::channel(true);
        let closed = Arc::new(AtomicUsize::new(0));
        let (session, flag, counter) = (direct.clone(), changes, closed.clone());
        let peer = ManagedConnection::start(
            hub.clone(),
            Arc::new(move || {
                let (session, usable, closed) = (session.clone(), flag.clone(), counter.clone());
                Box::pin(async move {
                    Ok(Interruptible {
                        session,
                        usable,
                        closed,
                    })
                })
            }),
            RetryPolicy::default(),
        )
        .unwrap();
        let path = || async { peer.session().unwrap().call("app.path").send().await.unwrap().args };
        until(|| peer.direct().is_some()).await;
        assert_eq!(path().await, Some(vec!["direct".into()]));

        let wait = peer.wait_path_change(ConnectionPath::Direct);
        tokio::pin!(wait);
        tokio::select! {
            path = &mut wait => panic!("unexpected path: {path:?}"),
            _ = tokio::task::yield_now() => {}
        }
        usable.send_replace(false);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), wait).await.unwrap(),
            ConnectionPath::Routed
        );
        assert_eq!(peer.status().path, ConnectionPath::Routed);
        assert_eq!(
            path().await,
            Some(vec!["hub".into()]),
            "new calls don't wait on an interrupted path"
        );
        assert!(direct.connected(), "the direct session is kept, to recover");

        usable.send_replace(true);
        assert_eq!(
            peer.wait_path_change(ConnectionPath::Routed).await,
            ConnectionPath::Direct
        );
        assert_eq!(peer.status().path, ConnectionPath::Direct);
        assert_eq!(path().await, Some(vec!["direct".into()]));
        assert_eq!(closed.load(Ordering::SeqCst), 0, "nothing was closed or made again");

        peer.close().await;
        hub.close().await.unwrap();
        hub_backend.close().await.unwrap();
        direct_backend.close().await.unwrap();
        hub_router.close();
        direct_router.close();
    }

    #[tokio::test]
    async fn timeout_retries_and_close_cancels_an_unfinished_connection() {
        let router = Router::new();
        let backend = routed(&router, "hub").await;
        let hub = joined(&router).await;
        let attempts = Arc::new(AtomicUsize::new(0));
        let count = attempts.clone();
        let peer = ManagedConnection::<Direct>::start(
            hub.clone(),
            Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
                Box::pin(std::future::pending())
            }),
            RetryPolicy {
                initial: Duration::from_millis(1),
                maximum: Duration::from_millis(2),
                connect_timeout: Duration::from_millis(5),
            },
        )
        .unwrap();
        until(|| attempts.load(Ordering::SeqCst) >= 2).await;
        let mut closing = Box::pin(peer.close());
        assert!(futures_util::poll!(&mut closing).is_pending());
        drop(closing);
        tokio::time::timeout(Duration::from_secs(1), peer.close())
            .await
            .unwrap();
        assert!(*peer.closed().borrow());
        assert!(hub.connected());
        hub.close().await.unwrap();
        backend.close().await.unwrap();
        router.close();
    }
}
