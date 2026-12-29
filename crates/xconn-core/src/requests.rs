//! Session-bound requests that can be awaited directly or sent explicitly.

use std::future::{Future, IntoFuture};
use std::pin::Pin;

crate::common::requests::session_request_builders!((async) (.await));

macro_rules! awaitable_request {
    ($builder:ident, $output:ty) => {
        impl<'a> IntoFuture for $builder<'a> {
            type Output = Result<$output, crate::Error>;
            type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

            fn into_future(self) -> Self::IntoFuture {
                Box::pin(self.send())
            }
        }
    };
}

awaitable_request!(CallBuilder, crate::RpcResult);
awaitable_request!(PublishBuilder, Option<crate::PublishResponse>);
awaitable_request!(RegisterBuilder, crate::RegisterResponse);
awaitable_request!(SubscribeBuilder, crate::SubscribeResponse);
awaitable_request!(HistoryBuilder, Vec<crate::HistoricalEvent>);
awaitable_request!(ProbeRequest, bool);
awaitable_request!(GuardBuilder, super::session::SubscriptionGuard);

impl ProbeRequest<'_> {
    /// Wait until there is a callee or subscriber. Returns at once if there already is.
    /// Fails if `timeout` expires or the session disconnects first.
    pub async fn wait(self, timeout: std::time::Duration) -> Result<(), crate::Error> {
        self.session.execute_wait(self.request, timeout).await
    }

    /// Call `handler` with whether there is a callee or subscriber, then whenever the first one
    /// arrives or the last one leaves. Calls never overlap, and changes that are undone while the
    /// handler runs are skipped.
    /// The watch ends when the returned handle is dropped or the session disconnects.
    pub async fn watch<F, Fut>(self, handler: F) -> Result<super::session::ProbeWatcher, crate::Error>
    where
        F: Fn(bool) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.session.execute_watch(self.request, handler).await
    }
}

impl SubscribeBuilder<'_> {
    /// Signal when SUBSCRIBE has been sent so another request can follow on the same session.
    /// The returned future still waits for the broker's acknowledgement.
    pub async fn send_notifying(
        self,
        sent: tokio::sync::oneshot::Sender<()>,
    ) -> Result<crate::SubscribeResponse, crate::Error> {
        self.session.subscribe_notifying(self.request, sent).await
    }

    /// Subscribe and return a handle that can unsubscribe this handler independently.
    pub async fn send_handle(self) -> Result<super::session::Subscription, crate::Error> {
        self.session.subscribe_handle(self.request).await
    }
}

impl CallBuilder<'_> {
    /// Send a call, retrying `wamp.error.no_such_procedure` with capped backoff.
    /// The timeout covers all attempts and the wait for a reply.
    /// A callee can return the same error, so use this only for calls safe to repeat.
    pub async fn send_when_available(
        self,
        timeout: std::time::Duration,
    ) -> std::result::Result<crate::RpcResult, crate::Error> {
        use std::time::Duration;

        tokio::time::timeout(timeout, async {
            let mut delay = Duration::from_millis(50);
            loop {
                let reply = self.session.execute_call(self.request.clone()).await?;
                if !reply
                    .error
                    .as_ref()
                    .is_some_and(|error| error.uri == "wamp.error.no_such_procedure")
                {
                    return Ok(reply);
                }
                tokio::select! {
                    _ = self.session.wait_disconnect() => return Err(crate::Error::new("session disconnected")),
                    _ = tokio::time::sleep(delay) => {}
                }
                delay = (delay * 2).min(Duration::from_secs(1));
            }
        })
        .await
        .map_err(|_| crate::Error::new("procedure call timed out"))?
    }

    pub async fn stream(self) -> std::result::Result<super::call::Call, crate::Error> {
        self.stream_with(crate::StreamOptions::default()).await
    }

    pub async fn stream_with(
        self,
        options: crate::StreamOptions,
    ) -> std::result::Result<super::call::Call, crate::Error> {
        super::call::Call::open(self.session, self.request, options).await
    }
}
