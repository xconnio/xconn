use super::config::{Authenticators, IAM_ROLE, IamConfig, IamSender, IamStore, Result};
use super::logging::LIFECYCLE;
use super::rpc_authentication::PasswordAttempts;
use std::sync::{Arc, Mutex};
use wampproto::{
    authenticators::server::{AuthRequest, AuthResponse, CRAKey, Salt, ServerAuthenticator},
    messages::types::Error,
};
use xconn::{
    JSONSerializerSpec,
    router::{AsyncAuthenticator, Router},
};
use xconn_iam::{EventPublisher, Iam, IamService, Message, ProcedureSender, Sender, store};

pub struct IamRouter {
    _service: IamService,
}

impl IamRouter {
    pub async fn start(router: Router, config: IamConfig, local: Authenticators) -> Result<Self> {
        let store: Arc<dyn store::Store> = match &config.store {
            IamStore::Memory => {
                tracing::warn!(target: LIFECYCLE, "IAM accounts are kept in memory and lost when the router stops");
                Arc::new(store::MemoryStore::new())
            }
            IamStore::Sqlite(path) => Arc::new(store::SqliteStore::open_file(path).await?),
            IamStore::Postgres { url, schema } => Arc::new(store::PgStore::connect(url, schema.as_deref()).await?),
        };
        let session = router
            .connect_internal(&config.realm, "xconn-iam", IAM_ROLE, Box::new(JSONSerializerSpec))
            .await?;
        let sender: Arc<dyn Sender> = match config.sender {
            IamSender::Log => {
                tracing::warn!(target: LIFECYCLE, "IAM codes are written to this log; anyone who reads it can use them");
                Arc::new(LogSender)
            }
            IamSender::Procedure(uri) => Arc::new(ProcedureSender::new(session.clone(), uri)),
        };
        let prefix = config.prefix.as_deref();
        let iam = Iam::new(store, sender, xconn_iam::Config::default())
            .with_events(Arc::new(EventPublisher::new(session.clone(), prefix)));
        let iam = Arc::new(iam);
        let service = IamService::start(session, iam.clone(), prefix, Some(&config.role)).await?;
        router.set_async_authenticator(
            &config.realm,
            Arc::new(IamAuthenticator {
                iam,
                local,
                role: config.role,
                attempts: Mutex::default(),
            }),
        )?;
        tracing::info!(target: LIFECYCLE, realm = %config.realm, "IAM accounts sign in on realm {}", config.realm);
        Ok(Self { _service: service })
    }
}

struct LogSender;

#[async_trait::async_trait]
impl Sender for LogSender {
    async fn send(&self, message: Message) -> std::result::Result<(), String> {
        if let Message::Code { to, code, purpose } = message {
            tracing::info!(target: LIFECYCLE, "IAM {} code for {to}: {code}", purpose.as_str());
        }
        Ok(())
    }
}

struct IamAuthenticator {
    iam: Arc<Iam>,
    local: Authenticators,
    role: String,
    attempts: Mutex<PasswordAttempts>,
}

#[async_trait::async_trait]
impl AsyncAuthenticator for IamAuthenticator {
    fn methods(&self, _realm: &str, authid: &str) -> Vec<String> {
        let local = self.local.identity_methods(authid);
        if !local.is_empty() {
            return local;
        }
        let mut methods = vec!["cryptosign".to_owned(), "wampcra".to_owned()];
        if self.local.methods().iter().any(|method| method == "anonymous") {
            methods.push("anonymous".into());
        }
        methods
    }

    async fn authenticate(&self, request: &AuthRequest) -> std::result::Result<AuthResponse, Error> {
        if self.local.is_static_identity(request) {
            return self.local.authenticate(request);
        }
        let denied = || Error::new("authentication denied");
        let failed = |error: xconn_iam::IamError| {
            tracing::warn!("IAM sign-in failed: {error}");
            denied()
        };
        match request.method.as_str() {
            "wampcra" => {
                let account = self.iam.account_for_login(&request.authid).await.map_err(failed)?;
                let (account, password) = account
                    .and_then(|account| account.password.clone().map(|password| (account, password)))
                    .ok_or_else(denied)?;
                // Counted only for real accounts, so made-up emails can't fill the table and
                // lock everyone out. A locked account can still sign in with a key.
                if !self.attempts.lock().unwrap().admit(&account.email) {
                    return Err(Error::new("too many authentication attempts"));
                }
                let mut response = AuthResponse::new(account.email, &self.role);
                response.cra = Some(CRAKey {
                    key: password.hash.into_bytes(),
                    salt: Some(Salt {
                        salt: password.salt,
                        iterations: password.iterations,
                        key_length: password.key_length as usize,
                    }),
                });
                Ok(response)
            }
            "cryptosign" => {
                let key = request.public_key.as_deref().ok_or_else(denied)?;
                let (account, _) = self
                    .iam
                    .principal_for_login(key)
                    .await
                    .map_err(failed)?
                    .ok_or_else(denied)?;
                // A client may leave authid out; one it names must be the key's account.
                if !request.authid.is_empty() && request.authid.trim().to_lowercase() != account.email {
                    return Err(denied());
                }
                Ok(AuthResponse::new(account.email, &self.role))
            }
            _ => Err(denied()),
        }
    }
}
