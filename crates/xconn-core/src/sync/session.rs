//! Blocking adapter over the single asynchronous session implementation.
use super::types::{RegisterRequest, SubscribeRequest};
use crate::session::Session as AsyncSession;
use crate::{
    Error, OutgoingRequest, PublishResponse, RegisterResponse, RpcResult, SessionDetails, SubscribeResponse, WampError,
};
use std::sync::OnceLock;

/// Runs sessions. One worker keeps each message's task handoffs on one thread: waking a second
/// costs more per round trip than it adds for a client's few sessions.
pub(crate) fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("create xconn runtime")
    })
}

pub(crate) fn block_on<F: std::future::Future>(future: F) -> F::Output {
    runtime().block_on(future)
}

/// Runs servers and listeners, and the sessions they accept, on a runtime of their own that is
/// built on first use. A session opened to a router in this process is a client, so
/// `Router::connect` stays on [`runtime`].
pub(crate) fn server_block_on<F: std::future::Future>(future: F) -> F::Output {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("create xconn server runtime")
        })
        .block_on(future)
}

#[derive(Clone, Debug)]
pub struct Session {
    inner: AsyncSession,
}

impl Session {
    /// Build a call to send explicitly.
    pub fn call(&self, procedure: &str) -> super::requests::CallBuilder<'_> {
        super::requests::CallBuilder {
            session: self,
            request: OutgoingRequest::new(procedure),
        }
    }

    /// Build a read of the events the router keeps for `topic`, without subscribing to it.
    /// Requires history access to the topic, independently of live subscription access.
    pub fn history(&self, topic: &str) -> super::requests::HistoryBuilder<'_> {
        let mut request = OutgoingRequest::new("io.xconn.history");
        request.args = Some(vec![topic.into()]);
        super::requests::HistoryBuilder { session: self, request }
    }

    /// Build a check for callees of a procedure or subscribers of a topic.
    /// Requires probe access to the URI.
    pub fn probe(&self, uri: &str) -> super::requests::ProbeBuilder<'_> {
        super::requests::ProbeBuilder {
            session: self,
            uri: uri.to_owned(),
        }
    }

    /// Build a publication without sending it.
    pub fn publish(&self, topic: &str) -> super::requests::PublishBuilder<'_> {
        super::requests::PublishBuilder {
            session: self,
            request: OutgoingRequest::new(topic),
        }
    }

    pub fn register(&self, procedure: &str, handler: super::types::RegisterFn) -> super::requests::RegisterBuilder<'_> {
        super::requests::RegisterBuilder {
            session: self,
            request: RegisterRequest::new(procedure, handler),
        }
    }

    pub fn subscribe(&self, topic: &str, handler: super::types::EventFn) -> super::requests::SubscribeBuilder<'_> {
        super::requests::SubscribeBuilder {
            session: self,
            request: SubscribeRequest::new(topic, handler),
        }
    }

    /// Build a guard that decides who may subscribe to a topic, for a role with guard access to it.
    /// The handler returns whether to allow the request. The guard lasts until it is removed or
    /// the session disconnects, whether or not the returned handle is kept.
    pub fn guard_subscription(
        &self,
        topic: &str,
        handler: impl Fn(crate::SubscriptionGuardRequest) -> bool + Send + Sync + 'static,
    ) -> super::requests::GuardBuilder<'_> {
        let handler = std::sync::Arc::new(handler);
        super::requests::GuardBuilder {
            session: self,
            request: crate::session::guard_request(topic, move |request| {
                let handler = handler.clone();
                async move {
                    tokio::task::spawn_blocking(move || handler(request))
                        .await
                        .unwrap_or(false)
                }
            }),
        }
    }

    pub fn from_async(inner: AsyncSession) -> Self {
        Self { inner }
    }

    pub fn new(
        details: SessionDetails,
        peer: Box<dyn super::peer::Peer>,
        serializer: Box<dyn wampproto::serializers::serializer::Serializer>,
    ) -> Self {
        #[derive(Debug)]
        struct Adapter(std::sync::Arc<dyn super::peer::Peer>);

        #[async_trait::async_trait]
        impl crate::peer::TransportPeer for Adapter {
            async fn read(&self) -> Result<Vec<u8>, Error> {
                let peer = self.0.clone();
                tokio::task::spawn_blocking(move || peer.read())
                    .await
                    .map_err(|e| Error::new(e.to_string()))?
            }

            async fn write(&self, data: Vec<u8>) -> Result<(), Error> {
                let peer = self.0.clone();
                tokio::task::spawn_blocking(move || peer.write(data))
                    .await
                    .map_err(|e| Error::new(e.to_string()))?
            }

            async fn close(&self) -> Result<(), Error> {
                let peer = self.0.clone();
                tokio::task::spawn_blocking(move || peer.close())
                    .await
                    .map_err(|e| Error::new(e.to_string()))?
            }
        }

        block_on(async {
            Self::from_async(AsyncSession::new(
                details,
                Box::new(Adapter(std::sync::Arc::from(peer))),
                serializer,
            ))
        })
    }

    pub(crate) fn execute_call(&self, request: OutgoingRequest) -> Result<RpcResult, Error> {
        block_on(self.inner.execute_call(request))
    }

    pub(crate) fn execute_publish(&self, request: OutgoingRequest) -> Result<Option<PublishResponse>, Error> {
        block_on(self.inner.execute_publish(request))
    }

    pub(crate) fn execute_register(&self, request: RegisterRequest) -> Result<RegisterResponse, Error> {
        let handler = request.callback;
        let request = crate::types::RegisterRequest::new(request.procedure, move |invocation| async move {
            tokio::task::spawn_blocking(move || handler(invocation))
                .await
                .unwrap_or_else(|_| crate::RpcResult::error("wamp.error.runtime_error"))
        })
        .with_options(request.options);
        block_on(self.inner.execute_register(request))
    }

    pub(crate) fn execute_guard(&self, request: crate::types::RegisterRequest) -> Result<SubscriptionGuard, Error> {
        block_on(self.inner.execute_guard(request)).map(|inner| SubscriptionGuard { inner })
    }

    pub(crate) fn execute_subscribe(&self, request: SubscribeRequest) -> Result<SubscribeResponse, Error> {
        let handler = request.callback;
        let request = crate::types::SubscribeRequest::new(request.topic, move |event| async move {
            let _ = tokio::task::spawn_blocking(move || handler(event)).await;
        })
        .with_options(request.options);
        block_on(self.inner.execute_subscribe(request))
    }

    pub fn register_context<F>(
        &self,
        procedure: impl Into<String>,
        options: std::collections::HashMap<String, crate::Value>,
        handler: F,
    ) -> Result<RegisterResponse, Error>
    where
        F: Fn(InvocationContext) -> crate::RpcResult + Send + Sync + 'static,
    {
        let handler = std::sync::Arc::new(handler);
        block_on(self.inner.register_context(procedure, options, move |context| {
            let handler = handler.clone();
            async move {
                tokio::task::spawn_blocking(move || handler(InvocationContext { inner: context }))
                    .await
                    .unwrap_or_else(|_| crate::RpcResult::error("wamp.error.runtime_error"))
            }
        }))
    }

    pub fn as_async(&self) -> &AsyncSession {
        &self.inner
    }

    pub fn unregister(&self, id: i64) -> Result<Option<WampError>, Error> {
        block_on(self.inner.unregister(id))
    }

    pub fn unsubscribe(&self, id: i64) -> Result<Option<WampError>, Error> {
        block_on(self.inner.unsubscribe(id))
    }

    pub fn leave(&self) -> Result<(), Error> {
        block_on(self.inner.leave())
    }

    pub fn close(&self) -> Result<(), Error> {
        block_on(self.inner.close())
    }

    pub fn connected(&self) -> bool {
        self.inner.connected()
    }

    pub fn details(&self) -> &SessionDetails {
        self.inner.details()
    }

    /// See [`crate::session::Session::transport`].
    pub fn transport(&self) -> Option<&'static str> {
        self.inner.transport()
    }

    pub fn wait_disconnect(&self) {
        block_on(self.inner.wait_disconnect())
    }
}

/// A guard declared by `Session::guard_subscription`.
#[derive(Debug)]
pub struct SubscriptionGuard {
    inner: crate::session::SubscriptionGuard,
}

impl SubscriptionGuard {
    /// Stop guarding. The router rejects new subscriptions to the topics until another guard is
    /// available, and keeps approved ones.
    pub fn remove(self) -> Result<(), Error> {
        block_on(self.inner.remove())
    }
}

#[derive(Clone)]
pub struct InvocationContext {
    inner: crate::session::InvocationContext,
}

impl std::ops::Deref for InvocationContext {
    type Target = crate::Invocation;

    fn deref(&self) -> &crate::Invocation {
        &self.inner.invocation
    }
}

impl InvocationContext {
    pub fn request_id(&self) -> i64 {
        self.inner.request_id
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.is_cancelled()
    }

    pub fn cancelled(&self) {
        block_on(self.inner.cancelled());
    }

    pub fn send_progress(
        &self,
        args: Vec<crate::Value>,
        kwargs: std::collections::HashMap<String, crate::Value>,
    ) -> Result<(), Error> {
        block_on(self.inner.send_progress(args, kwargs))
    }
}
