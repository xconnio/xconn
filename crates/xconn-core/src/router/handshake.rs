//! Authenticate incoming sessions and resolve their realms.
use super::*;
use wampproto::{
    acceptor::{Acceptor, AcceptorAction},
    authenticators::server::AnonymousAuthenticator,
    messages::hello::Hello,
};

const RATE_LIMIT_EXCEEDED: &str = "io.xconn.error.authentication_rate_limit_exceeded";

/// The ABORT reason and the error for a realm that a session cannot join.
pub(super) type Refusal = (&'static str, &'static str);
pub(super) const UNKNOWN_REALM: Refusal = ("wamp.error.no_such_realm", "no such realm");
pub(super) const FULL_REALM: Refusal = (
    "io.xconn.error.realm_session_limit_exceeded",
    "the realm has too many sessions",
);

impl Router {
    pub(super) async fn handshake(
        &self,
        peer: &dyn TransportPeer,
        serializer: &dyn Serializer,
        client: Option<std::net::IpAddr>,
    ) -> Result<(Arc<RwLock<Realm>>, Arc<SessionDetails>, Vec<u8>), Error> {
        let hello = tokio::time::timeout(Duration::from_secs(10), peer.read())
            .await
            .map_err(|_| Error::new("HELLO timeout"))??;
        let msg = match serializer.deserialize(hello).map_err(Error::from) {
            Ok(msg) if msg.as_any().is::<Hello>() => msg,
            other => {
                let err = other.err().unwrap_or_else(|| Error::new("expected HELLO"));
                peer.write(serializer.serialize(&protocol_violation(&err))?).await?;
                return Err(err);
            }
        };
        // Refuse before looking anything up, so the reply reveals nothing about realms or users.
        if let (Some(limiter), Some(ip)) = (&self.authentication_limiter, client)
            && !limiter.allow(ip, std::time::Instant::now())
        {
            let abort = wampproto::messages::abort::Abort {
                details: HashMap::from([(
                    "message".into(),
                    Value::Str("too many authentication attempts, try again later".into()),
                )]),
                reason: RATE_LIMIT_EXCEEDED.into(),
                args: None,
                kwargs: None,
            };
            peer.write(serializer.serialize(&abort)?).await?;
            return Err(Error::new("authentication rate limit exceeded"));
        }
        let hello = msg.as_any().downcast_ref::<Hello>().unwrap();
        let realm = self.realms.lock().unwrap().get(&hello.realm).cloned();
        let resolver = match &realm {
            Some(_) => None,
            None if self.authentication_override.is_none() => self
                .resolver
                .lock()
                .unwrap()
                .clone()
                .filter(|resolver| resolver.handles(&hello.realm)),
            None => None,
        };
        let (factory, policy, meta_api, event_history): (
            AuthenticationFactory,
            Option<Arc<dyn AsyncAuthenticator>>,
            bool,
            bool,
        ) = match (&realm, &resolver) {
            (Some(realm), _) => {
                let realm = realm.read().unwrap();
                let factory = self
                    .authentication_override
                    .clone()
                    .unwrap_or_else(|| realm.config.authentication.clone());
                let policy = if self.authentication_override.is_none() {
                    realm.async_authenticator.clone()
                } else {
                    None
                };
                (factory, policy, realm.config.meta_api, realm.broker.has_event_history())
            }
            (None, Some(resolver)) => (
                Arc::new(|| Box::new(AnonymousAuthenticator)),
                Some(resolver.clone() as Arc<dyn AsyncAuthenticator>),
                false,
                false,
            ),
            (None, None) => return reject(peer, serializer, UNKNOWN_REALM).await,
        };
        let mut acceptor = Acceptor::new(serializer.clone_box(), factory())
            .with_session_meta_api(meta_api)
            .with_event_history(event_history);
        let policy = policy.map(|policy| {
            let methods = policy.methods(&hello.realm, &hello.authid);
            (policy, methods)
        });
        let mut message = msg;
        let (welcome, details) = loop {
            let response = if let Some((policy, methods)) = &policy {
                match acceptor.begin_message_with_methods(message.as_ref(), methods)? {
                    AcceptorAction::Send(response) => response,
                    AcceptorAction::Authenticate(request) => {
                        let response = tokio::time::timeout(Duration::from_secs(10), policy.authenticate(&request))
                            .await
                            .unwrap_or_else(|_| Err(AuthenticationError::new("authentication timed out")))
                            .and_then(|response| match &realm {
                                Some(realm)
                                    if !realm.read().unwrap().config.roles.contains_key(&response.auth_role) =>
                                {
                                    Err(AuthenticationError::new("unknown authentication role"))
                                }
                                // Check the role after the resolver creates the realm.
                                _ => Ok(response),
                            });
                        acceptor.complete_authentication(response)?
                    }
                }
            } else {
                acceptor.receive_message(message.as_ref())?
            };
            let data = serializer.serialize(response.as_ref())?;
            if let Ok(details) = acceptor.session_details() {
                break (data, details.clone());
            }
            peer.write(data).await?;
            if response.as_any().is::<wampproto::messages::abort::Abort>() {
                return Err(Error::new("authentication failed"));
            }
            let data = tokio::time::timeout(Duration::from_secs(10), peer.read())
                .await
                .map_err(|_| Error::new("authentication timeout"))??;
            message = serializer.deserialize(data)?;
        };

        let realm = match realm {
            Some(realm) => realm,
            None => match self.resolved(resolver, &details).await {
                Ok(realm) => realm,
                Err(reason) => {
                    let abort = wampproto::messages::abort::Abort {
                        details: HashMap::new(),
                        reason,
                        args: None,
                        kwargs: None,
                    };
                    peer.write(serializer.serialize(&abort)?).await?;
                    return Err(Error::new("realm not resolved"));
                }
            },
        };
        Ok((realm, Arc::new(details), welcome))
    }

    async fn resolved(
        &self,
        resolver: Option<Arc<dyn RealmResolver>>,
        details: &SessionDetails,
    ) -> Result<Arc<RwLock<Realm>>, String> {
        let failed = "wamp.error.authentication_failed".to_owned();
        let resolver = resolver.ok_or_else(|| failed.clone())?;
        tokio::time::timeout(Duration::from_secs(10), resolver.resolve(details))
            .await
            .map_err(|_| failed.clone())?
            .map_err(|error| error.reason.unwrap_or_else(|| failed.clone()))?;
        let realm = self.realms.lock().unwrap().get(&details.realm).cloned();
        realm
            .filter(|realm| realm.read().unwrap().config.roles.contains_key(&details.auth_role))
            .ok_or_else(|| "wamp.error.no_such_realm".to_owned())
    }
}

pub(super) fn protocol_violation(err: &Error) -> wampproto::messages::abort::Abort {
    wampproto::messages::abort::Abort {
        details: HashMap::from([("message".into(), Value::Str(err.to_string()))]),
        reason: "wamp.error.protocol_violation".into(),
        args: None,
        kwargs: None,
    }
}

pub(super) async fn reject<T>(
    peer: &dyn TransportPeer,
    serializer: &dyn Serializer,
    (reason, error): Refusal,
) -> Result<T, Error> {
    let abort = wampproto::messages::abort::Abort {
        details: HashMap::new(),
        reason: reason.into(),
        args: None,
        kwargs: None,
    };
    peer.write(serializer.serialize(&abort)?).await?;
    Err(Error::new(error))
}
