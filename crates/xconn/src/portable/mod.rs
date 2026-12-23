//! A WAMP client for targets without the standard library.
//!
//! [`Session`] speaks RawSocket over any socket that implements `embedded_io_async::Read` and
//! `Write`, such as an embassy-net TCP socket. The application drives it: each request waits for
//! its reply, and [`Session::next_event`] returns the events of its subscriptions. The session
//! joins as a caller, publisher and subscriber; it does not register procedures.
//!
//! Any future may be dropped, for example in a `select` with a timer, if the socket's `read` and
//! `write` futures lose no data when dropped. A dropped request may still reach the router; its
//! reply is discarded.
use alloc::{boxed::Box, collections::VecDeque, string::String, vec::Vec};
use core::fmt;
use embedded_io_async::{ErrorKind, Read, Write};
use wampproto::HashMap;
use wampproto::authenticators::authenticator::ClientAuthenticator;
use wampproto::idgen::SessionScopeIDGenerator;
use wampproto::joiner::Joiner;
use wampproto::messages::abort::Abort;
use wampproto::messages::call::Call;
use wampproto::messages::error::Error as ErrorMessage;
use wampproto::messages::event::Event;
use wampproto::messages::goodbye::Goodbye;
use wampproto::messages::message::Message;
use wampproto::messages::payload::Payload;
use wampproto::messages::publish::Publish;
use wampproto::messages::published::Published;
use wampproto::messages::result::Result_;
use wampproto::messages::subscribe::Subscribe;
use wampproto::messages::subscribed::Subscribed;
use wampproto::messages::types::Value;
use wampproto::messages::unsubscribe::Unsubscribe;
use wampproto::messages::unsubscribed::Unsubscribed;
use wampproto::serializers::{codec::Codec, serializer::Serializer};
use wampproto::types::SessionDetails;

mod rawsocket;

#[derive(Debug)]
pub enum Error {
    /// The socket failed.
    Io(ErrorKind),
    /// The connection is closed, or an earlier error ended the session.
    Closed,
    /// The router ended the session with this reason.
    Aborted(String),
    /// The router replied with ERROR. The session stays open.
    Wamp(Box<ErrorMessage>),
    /// More events arrived during a request than [`Config::max_queued_events`] allows.
    EventQueueFull,
    /// A frame or message broke the protocol or a size limit.
    Protocol(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(kind) => write!(f, "socket error: {kind:?}"),
            Error::Closed => f.write_str("session closed"),
            Error::Aborted(reason) => write!(f, "session ended: {reason}"),
            Error::Wamp(error) => write!(f, "router returned {}", error.uri),
            Error::EventQueueFull => f.write_str("event queue full"),
            Error::Protocol(message) => f.write_str(message),
        }
    }
}

impl core::error::Error for Error {}

impl From<wampproto::messages::types::Error> for Error {
    fn from(error: wampproto::messages::types::Error) -> Self {
        Error::Protocol(error.message)
    }
}

/// Memory limits of a [`Session`].
#[derive(Debug, Clone, Copy)]
pub struct Config {
    /// The largest frame accepted from the router: a power of two from 512 bytes to 16 MiB.
    pub max_message_size: usize,
    /// Events held while a request waits for its reply. One more closes the session.
    pub max_queued_events: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_message_size: 1 << 16,
            max_queued_events: 16,
        }
    }
}

/// The values of a RESULT.
#[derive(Debug)]
pub struct CallResult {
    pub args: Vec<Value>,
    pub kwargs: HashMap<String, Value>,
}

pub struct Session<S> {
    transport: rawsocket::Transport<S>,
    serializer: Codec,
    details: SessionDetails,
    ids: SessionScopeIDGenerator,
    events: VecDeque<Event>,
    max_queued_events: usize,
}

impl<S: Read + Write> Session<S> {
    /// Negotiates RawSocket on a connected socket and joins `realm`.
    pub async fn join(
        socket: S,
        realm: &str,
        serializer: Codec,
        authenticator: Box<dyn ClientAuthenticator>,
        config: Config,
    ) -> Result<Self, Error> {
        let mut transport = rawsocket::Transport::connect(socket, serializer, config.max_message_size).await?;
        let mut joiner = Joiner::new(realm, Box::new(serializer), authenticator);
        let roles = ["caller", "publisher", "subscriber"]
            .into_iter()
            .map(|role| (role.into(), Value::Dict(HashMap::new())))
            .collect();
        let hello = joiner.send_hello_message(Some(roles));
        transport.send(serializer.serialize(hello.as_ref())?).await?;
        loop {
            let message = serializer.deserialize(transport.receive().await?)?;
            if let Some(abort) = message.as_any().downcast_ref::<Abort>() {
                return Err(Error::Aborted(abort.reason.clone()));
            }
            if let Some(reply) = joiner.receive_message(message)? {
                transport.send(serializer.serialize(reply.as_ref())?).await?;
            }
            if let Ok(Some(details)) = joiner.session_details() {
                return Ok(Self {
                    details: details.clone(),
                    transport,
                    serializer,
                    ids: SessionScopeIDGenerator::new(),
                    events: VecDeque::new(),
                    max_queued_events: config.max_queued_events,
                });
            }
        }
    }

    pub fn details(&self) -> &SessionDetails {
        &self.details
    }

    /// Publishes with acknowledgement and waits for the router to accept the event.
    pub async fn publish(
        &mut self,
        topic: &str,
        args: Vec<Value>,
        kwargs: HashMap<String, Value>,
    ) -> Result<(), Error> {
        let request_id = self.ids.next_id();
        let publish = Publish {
            request_id,
            options: HashMap::from([("acknowledge".into(), Value::Bool(true))]),
            topic: topic.into(),
            payload: Payload::new(Some(args), Some(kwargs)),
        };
        self.request(&publish, request_id, |published: &Published| published.request_id)
            .await
            .map(drop)
    }

    /// Subscribes to `topic` and returns the subscription ID that its events carry.
    pub async fn subscribe(&mut self, topic: &str) -> Result<i64, Error> {
        let request_id = self.ids.next_id();
        let subscribe = Subscribe {
            request_id,
            options: HashMap::new(),
            topic: topic.into(),
        };
        let subscribed = self
            .request(&subscribe, request_id, |subscribed: &Subscribed| subscribed.request_id)
            .await?;
        Ok(subscribed.subscription_id)
    }

    /// Ends a subscription. Events already queued for it are still returned.
    pub async fn unsubscribe(&mut self, subscription_id: i64) -> Result<(), Error> {
        let request_id = self.ids.next_id();
        let unsubscribe = Unsubscribe {
            request_id,
            subscription_id,
        };
        self.request(&unsubscribe, request_id, |unsubscribed: &Unsubscribed| {
            unsubscribed.request_id
        })
        .await
        .map(drop)
    }

    pub async fn call(
        &mut self,
        procedure: &str,
        args: Vec<Value>,
        kwargs: HashMap<String, Value>,
    ) -> Result<CallResult, Error> {
        let request_id = self.ids.next_id();
        let call = Call {
            request_id,
            options: HashMap::new(),
            procedure: procedure.into(),
            payload: Payload::new(Some(args), Some(kwargs)),
        };
        let result = self
            .request(&call, request_id, |result: &Result_| result.request_id)
            .await?;
        let (args, kwargs) = result.payload.into_parts()?;
        Ok(CallResult {
            args: args.unwrap_or_default(),
            kwargs: kwargs.unwrap_or_default(),
        })
    }

    /// Returns the next event, waiting for one if none is queued.
    pub async fn next_event(&mut self) -> Result<Event, Error> {
        if self.transport.is_closed() {
            return Err(Error::Closed);
        }
        if let Some(event) = self.events.pop_front() {
            return Ok(event);
        }
        loop {
            // Anything else is the reply to a dropped request.
            if let Ok(event) = self.receive().await?.into_any().downcast::<Event>() {
                return Ok(*event);
            }
        }
    }

    /// Says GOODBYE and waits for the router's reply. Events that arrive meanwhile are dropped.
    pub async fn leave(mut self) -> Result<(), Error> {
        let goodbye = Goodbye {
            details: HashMap::new(),
            reason: "wamp.close.close_realm".into(),
        };
        self.transport.send(self.serializer.serialize(&goodbye)?).await?;
        loop {
            let message = self.serializer.deserialize(self.transport.receive().await?)?;
            if message.as_any().is::<Goodbye>() {
                self.transport.close();
                return Ok(());
            }
            if let Some(abort) = message.as_any().downcast_ref::<Abort>() {
                return Err(Error::Aborted(abort.reason.clone()));
            }
        }
    }

    /// Sends a request and returns its reply, queueing events that arrive first and discarding
    /// replies to dropped requests.
    async fn request<T: 'static>(
        &mut self,
        message: &dyn Message,
        request_id: i64,
        reply_id: fn(&T) -> i64,
    ) -> Result<T, Error> {
        self.transport.send(self.serializer.serialize(message)?).await?;
        loop {
            let message = self.receive().await?.into_any();
            let message = match message.downcast::<Event>() {
                Ok(event) if self.events.len() < self.max_queued_events => {
                    self.events.push_back(*event);
                    continue;
                }
                Ok(_) => {
                    self.transport.close();
                    return Err(Error::EventQueueFull);
                }
                Err(message) => message,
            };
            match message.downcast::<T>() {
                Ok(reply) if reply_id(&reply) == request_id => return Ok(*reply),
                Ok(_) => {}
                Err(message) => {
                    if let Ok(error) = message.downcast::<ErrorMessage>()
                        && error.request_id == request_id
                    {
                        return Err(Error::Wamp(error));
                    }
                }
            }
        }
    }

    /// Returns the next message other than GOODBYE or ABORT, which end the session.
    async fn receive(&mut self) -> Result<Box<dyn Message>, Error> {
        let data = self.transport.receive().await?;
        let message = self
            .serializer
            .deserialize(data)
            .inspect_err(|_| self.transport.close())?;
        if let Some(goodbye) = message.as_any().downcast_ref::<Goodbye>() {
            let reply = Goodbye {
                details: HashMap::new(),
                reason: "wamp.close.goodbye_and_out".into(),
            };
            // The session ends either way, so a failed reply changes nothing.
            match self.serializer.serialize(&reply) {
                Ok(reply) => self.transport.close_with(reply).await,
                Err(_) => self.transport.close(),
            }
            return Err(Error::Aborted(goodbye.reason.clone()));
        }
        if let Some(abort) = message.as_any().downcast_ref::<Abort>() {
            self.transport.close();
            return Err(Error::Aborted(abort.reason.clone()));
        }
        Ok(message)
    }
}
