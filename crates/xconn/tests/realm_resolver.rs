#![cfg(feature = "async")]
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use wampproto::{
    authenticators::{
        server::{AuthRequest, AuthResponse},
        ticket::TicketAuthenticator,
    },
    messages::types::Error as AuthError,
    types::SessionDetails,
};
use xconn::{
    client::Client,
    router::{AsyncAuthenticator, Permission, RealmConfig, RealmResolver, Router},
    server::Server,
    *,
};

/// Opens a realm for ticket "open", and tells ticket "early" to come back later.
struct Resolver {
    router: Router,
    resolved: Mutex<Vec<String>>,
    left: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl AsyncAuthenticator for Resolver {
    fn methods(&self, _realm: &str, _authid: &str) -> Vec<String> {
        vec!["ticket".into()]
    }

    async fn authenticate(&self, request: &AuthRequest) -> std::result::Result<AuthResponse, AuthError> {
        match request.ticket.as_deref() {
            Some("open") => Ok(AuthResponse::new(&request.authid, "provider")),
            Some("early") => Err(AuthError::with_reason("test.error.offline", "not yet")),
            _ => Err(AuthError::new("denied")),
        }
    }
}

#[async_trait::async_trait]
impl RealmResolver for Resolver {
    fn handles(&self, realm: &str) -> bool {
        realm == "dynamic"
    }

    async fn resolve(&self, details: &SessionDetails) -> std::result::Result<(), AuthError> {
        self.resolved.lock().unwrap().push(details.realm.clone());
        let config = RealmConfig {
            roles: HashMap::from([("provider".into(), vec![Permission::all()])]),
            ..Default::default()
        };
        self.router
            .add_realm(&details.realm, config)
            .map_err(|_| AuthError::new("exists"))?;
        let left = self.left.clone();
        let hook = Arc::new(move |details: &SessionDetails| left.lock().unwrap().push(details.authid.clone()));
        self.router
            .set_leave_hook(&details.realm, hook)
            .map_err(|error| AuthError::new(error.to_string()))
    }
}

#[tokio::test]
async fn a_resolver_opens_unknown_realms_after_authentication() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let router = Router::new();
        let resolver = Arc::new(Resolver {
            router: router.clone(),
            resolved: Mutex::default(),
            left: Arc::default(),
        });
        router.set_realm_resolver(resolver.clone());
        let server = Server::websocket(router.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let url = format!("ws://{}", server.local_addr);
        let connect = |ticket: &str| {
            let client = Client::new(
                Box::new(JSONSerializerSpec),
                Box::new(TicketAuthenticator::new("machine", ticket, HashMap::new())),
            );
            let url = url.clone();
            async move { client.connect(&url, "dynamic").await }
        };

        let early = connect("early").await.unwrap_err();
        assert!(early.to_string().contains("test.error.offline"), "{early}");
        let typo = Client::new(
            Box::new(JSONSerializerSpec),
            Box::new(TicketAuthenticator::new("machine", "open", HashMap::new())),
        )
        .connect(&url, "dynamc")
        .await
        .unwrap_err();
        assert!(typo.to_string().contains("no_such_realm"), "{typo}");
        let wrong = connect("wrong").await.unwrap_err();
        assert!(wrong.to_string().contains("authentication_failed"), "{wrong}");
        assert!(
            resolver.resolved.lock().unwrap().is_empty(),
            "resolve runs only after authentication"
        );
        assert!(!router.has_realm("dynamic"));

        let session = connect("open").await.unwrap();
        assert!(router.has_realm("dynamic"));
        assert_eq!(*resolver.resolved.lock().unwrap(), ["dynamic"]);
        session.leave().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(*resolver.left.lock().unwrap(), ["machine"]);
        router.close();
    })
    .await
    .unwrap();
}
