//! Session-bound fluent requests with an explicit execution terminal.
crate::common::requests::session_request_builders!(()());

impl ProbeRequest<'_> {
    /// Wait until there is a callee or subscriber. Returns at once if there already is.
    /// Fails if `timeout` expires or the session disconnects first.
    pub fn wait(self, timeout: std::time::Duration) -> Result<(), crate::Error> {
        super::session::block_on(self.session.as_async().execute_wait(self.request, timeout))
    }

    /// Call `handler` with whether there is a callee or subscriber, then whenever the first one
    /// arrives or the last one leaves. Calls never overlap, and changes that are undone while the
    /// handler runs are skipped.
    /// The watch ends when the returned handle is dropped or the session disconnects.
    pub fn watch(
        self,
        handler: impl Fn(bool) + Send + Sync + 'static,
    ) -> Result<crate::session::ProbeWatcher, crate::Error> {
        let handler = std::sync::Arc::new(handler);
        super::session::block_on(self.session.as_async().execute_watch(self.request, move |available| {
            let handler = handler.clone();
            async move {
                let _ = tokio::task::spawn_blocking(move || handler(available)).await;
            }
        }))
    }
}

impl CallBuilder<'_> {
    pub fn stream(self) -> std::result::Result<super::call::Call, crate::Error> {
        self.stream_with(crate::StreamOptions::default())
    }

    pub fn stream_with(self, options: crate::StreamOptions) -> std::result::Result<super::call::Call, crate::Error> {
        super::session::block_on(super::super::call::Call::open(
            self.session.as_async(),
            self.request,
            options,
        ))
        .map(super::call::Call::new)
    }
}
