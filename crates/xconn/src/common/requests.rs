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
