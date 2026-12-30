macro_rules! payload_methods {
    () => {
        pub fn arg(mut self, value: impl Into<crate::Value>) -> Self {
            self.request.args.get_or_insert_with(Vec::new).push(value.into());
            self
        }

        pub fn args(mut self, values: Vec<crate::Value>) -> Self {
            self.request.args = Some(values);
            self
        }

        pub fn kwargs(mut self, values: std::collections::HashMap<String, crate::Value>) -> Self {
            self.request.kwargs = Some(values);
            self
        }

        pub fn kwarg(mut self, key: &str, value: impl Into<crate::Value>) -> Self {
            self.request
                .kwargs
                .get_or_insert_with(std::collections::HashMap::new)
                .insert(key.to_owned(), value.into());
            self
        }

        pub fn option(mut self, key: &str, value: impl Into<crate::Value>) -> Self {
            self.request = self.request.option(key, value);
            self
        }

        pub fn options(mut self, values: std::collections::HashMap<String, crate::Value>) -> Self {
            self.request.options = values;
            self
        }
    };
}

macro_rules! session_request_builders {
    (($($asyncness:tt)*) ($($wait:tt)*)) => {
        /// Prepare a procedure call. Call `send` to submit the request.
        #[must_use = "Requests do nothing until sent"]
        pub struct CallBuilder<'a> {
            pub(super) session: &'a super::session::Session,
            pub(super) request: crate::OutgoingRequest,
        }

        impl CallBuilder<'_> {
            crate::common::requests::payload_methods!();

            pub $($asyncness)* fn send(self) -> Result<crate::RpcResult, crate::Error> {
                self.session.execute_call(self.request)$($wait)*
            }
        }

        /// Prepare a publication. Call `send` to submit the request.
        #[must_use = "Requests do nothing until sent"]
        pub struct PublishBuilder<'a> {
            pub(super) session: &'a super::session::Session,
            pub(super) request: crate::OutgoingRequest,
        }

        impl PublishBuilder<'_> {
            crate::common::requests::payload_methods!();

            pub $($asyncness)* fn send(self) -> Result<Option<crate::PublishResponse>, crate::Error> {
                self.session.execute_publish(self.request)$($wait)*
            }
        }

        /// Prepare a registration. Call `send` to submit the request.
        #[must_use = "Requests do nothing until sent"]
        pub struct RegisterBuilder<'a> {
            pub(super) session: &'a super::session::Session,
            pub(super) request: super::types::RegisterRequest,
        }

        impl RegisterBuilder<'_> {
            pub fn option(mut self, key: &str, value: impl Into<crate::Value>) -> Self {
                self.request = self.request.with_option(key, value);
                self
            }

            pub fn options(mut self, values: std::collections::HashMap<String, crate::Value>) -> Self {
                self.request = self.request.with_options(values);
                self
            }

            pub $($asyncness)* fn send(self) -> Result<crate::RegisterResponse, crate::Error> {
                self.session.execute_register(self.request)$($wait)*
            }
        }

        /// Prepare a read of a topic's event history. Call `send` to submit the request.
        /// An event must match every filter set.
        #[must_use = "Requests do nothing until sent"]
        pub struct HistoryBuilder<'a> {
            pub(super) session: &'a super::session::Session,
            pub(super) request: crate::OutgoingRequest,
        }

        impl HistoryBuilder<'_> {
            fn filter(mut self, key: &str, value: impl Into<crate::Value>) -> Self {
                self.request
                    .kwargs
                    .get_or_insert_with(std::collections::HashMap::new)
                    .insert(key.to_owned(), value.into());
                self
            }

            /// Return at most `limit` events.
            pub fn limit(self, limit: i64) -> Self {
                self.filter("limit", limit)
            }

            /// Return the newest events first.
            pub fn reverse(self, reverse: bool) -> Self {
                self.filter("reverse", reverse)
            }

            /// Events published at or after an RFC 3339 time.
            pub fn from_time(self, time: &str) -> Self {
                self.filter("from_time", time)
            }

            /// Events published after an RFC 3339 time.
            pub fn after_time(self, time: &str) -> Self {
                self.filter("after_time", time)
            }

            /// Events published before an RFC 3339 time.
            pub fn before_time(self, time: &str) -> Self {
                self.filter("before_time", time)
            }

            /// Events published at or before an RFC 3339 time.
            pub fn until_time(self, time: &str) -> Self {
                self.filter("until_time", time)
            }

            pub fn from_publication(self, publication: i64) -> Self {
                self.filter("from_publication", publication)
            }

            pub fn after_publication(self, publication: i64) -> Self {
                self.filter("after_publication", publication)
            }

            pub fn before_publication(self, publication: i64) -> Self {
                self.filter("before_publication", publication)
            }

            pub fn until_publication(self, publication: i64) -> Self {
                self.filter("until_publication", publication)
            }

            pub $($asyncness)* fn send(self) -> Result<Vec<crate::HistoricalEvent>, crate::Error> {
                let result = self.session.execute_call(self.request)$($wait)*?;
                match result.error {
                    Some(error) => Err(crate::Error::application(error)),
                    None => Ok(crate::HistoricalEvent::from_result(result.args)?),
                }
            }
        }

        /// Choose what to probe a URI for.
        #[must_use = "Requests do nothing until sent"]
        pub struct ProbeBuilder<'a> {
            pub(super) session: &'a super::session::Session,
            pub(super) uri: String,
        }

        impl<'a> ProbeBuilder<'a> {
            fn request(self, kind: &str) -> ProbeRequest<'a> {
                let mut request = crate::OutgoingRequest::new("io.xconn.probe");
                request.args = Some(vec![self.uri.into(), kind.into()]);
                ProbeRequest {
                    session: self.session,
                    request,
                }
            }

            /// Count the callees a call to this procedure can reach.
            pub fn callees(self) -> ProbeRequest<'a> {
                self.request("callees")
            }

            /// Count the other sessions subscribed to this topic, directly or by a pattern.
            pub fn subscribers(self) -> ProbeRequest<'a> {
                self.request("subscribers")
            }
        }

        /// Prepare a probe. Call `send` to check once whether there is a callee or
        /// subscriber, `wait` to wait for one, or `watch` to follow changes.
        #[must_use = "Requests do nothing until sent"]
        pub struct ProbeRequest<'a> {
            pub(super) session: &'a super::session::Session,
            pub(super) request: crate::OutgoingRequest,
        }

        impl ProbeRequest<'_> {
            /// Sessions can come and go at any time, so treat the answer as a hint.
            pub $($asyncness)* fn send(self) -> Result<bool, crate::Error> {
                let result = self.session.execute_call(self.request)$($wait)*?;
                match (result.error, result.args.as_deref()) {
                    (Some(error), _) => Err(crate::Error::application(error)),
                    (None, Some([crate::Value::Bool(available)])) => Ok(*available),
                    _ => Err(crate::Error::new("invalid probe result")),
                }
            }
        }

        /// Prepare a subscription guard. It guards one exact topic unless `prefix` or `wildcard`
        /// is set. Call `send` to submit the request.
        #[must_use = "Requests do nothing until sent"]
        pub struct GuardBuilder<'a> {
            pub(super) session: &'a super::session::Session,
            pub(super) request: crate::types::RegisterRequest,
        }

        impl GuardBuilder<'_> {
            /// Guard every topic that starts with the URI.
            pub fn prefix(mut self) -> Self {
                self.request = self.request.with_option("match", "prefix");
                self
            }

            /// Guard every topic that matches the URI, in which an empty component matches any.
            pub fn wildcard(mut self) -> Self {
                self.request = self.request.with_option("match", "wildcard");
                self
            }

            /// Fails if the role may not guard the whole pattern, or an active guard overlaps it.
            pub $($asyncness)* fn send(self) -> Result<super::session::SubscriptionGuard, crate::Error> {
                self.session.execute_guard(self.request)$($wait)*
            }
        }

        /// Prepare a subscription. Call `send` to submit the request.
        #[must_use = "Requests do nothing until sent"]
        pub struct SubscribeBuilder<'a> {
            pub(super) session: &'a super::session::Session,
            pub(super) request: super::types::SubscribeRequest,
        }

        impl SubscribeBuilder<'_> {
            pub fn option(mut self, key: &str, value: impl Into<crate::Value>) -> Self {
                self.request = self.request.with_option(key, value);
                self
            }

            pub fn options(mut self, values: std::collections::HashMap<String, crate::Value>) -> Self {
                self.request = self.request.with_options(values);
                self
            }

            pub $($asyncness)* fn send(self) -> Result<crate::SubscribeResponse, crate::Error> {
                self.session.execute_subscribe(self.request)$($wait)*
            }
        }
    };
}

pub(crate) use {payload_methods, session_request_builders};
