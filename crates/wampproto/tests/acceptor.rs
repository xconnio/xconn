#![cfg(feature = "router")]

use std::collections::HashMap;
#[cfg(feature = "cryptosign")]
use wampproto::authenticators::cryptosign::{CryptoSignAuthenticator, sign_cryptosign_challenge};
#[cfg(feature = "wampcra")]
use wampproto::authenticators::{
    server::{CRAKey, Salt},
    wampcra::WAMPCRAAuthenticator,
};
use wampproto::{
    acceptor::{Acceptor, AcceptorState},
    authenticators::{
        anonymous::AnonymousAuthenticator,
        authenticator::ClientAuthenticator,
        server::{AuthRequest, AuthResponse, ServerAuthenticator},
        ticket::TicketAuthenticator,
    },
    joiner::Joiner,
    messages::{
        authenticate::Authenticate,
        types::{Error, Value},
    },
    serializers::{codec::Codec, serializer::Serializer},
};
#[cfg(feature = "cryptosign")]
const SEED: &str = "022b089bed5ab78808365e82dd12c796c835aeb98b4a5a9e099d3e72cb719516";
const PUBLIC: &str = "2b7ec216daa877c7f4c9439db8a722ea2340eacad506988db2564e258284f895";
struct Policy {
    #[cfg(feature = "wampcra")]
    salted: bool,
}
impl ServerAuthenticator for Policy {
    fn methods(&self) -> Vec<String> {
        ["anonymous", "ticket", "wampcra", "cryptosign"]
            .map(String::from)
            .to_vec()
    }

    fn authenticate(&self, r: &AuthRequest) -> Result<AuthResponse, Error> {
        if r.realm != "realm" || r.authid != "alice" {
            return Err(Error::new("unknown identity"));
        }
        if r.method == "ticket" && r.ticket.as_deref() != Some("secret") {
            return Err(Error::new("invalid ticket"));
        }
        if r.method == "cryptosign" && r.public_key.as_deref() != Some(PUBLIC) {
            return Err(Error::new("unknown key"));
        }
        let mut response = AuthResponse::new("alice", "user");
        #[cfg(feature = "wampcra")]
        if r.method == "wampcra" {
            let salt = self.salted.then(|| Salt {
                salt: "salt".into(),
                iterations: 1000,
                key_length: 32,
            });
            response.cra = Some(CRAKey::from_secret("secret", salt)?);
        }
        response.extra.insert("server".into(), Value::Bool(true));
        Ok(response)
    }
}

fn client(method: &str, secret: &str) -> Box<dyn ClientAuthenticator> {
    match method {
        "anonymous" => Box::new(AnonymousAuthenticator::new("alice", HashMap::new())),
        "ticket" => Box::new(TicketAuthenticator::new("alice", secret, HashMap::new())),
        #[cfg(feature = "wampcra")]
        "wampcra" => Box::new(WAMPCRAAuthenticator::new("alice", secret, HashMap::new())),
        #[cfg(feature = "cryptosign")]
        "cryptosign" => Box::new(CryptoSignAuthenticator::try_new("alice", SEED, HashMap::new()).unwrap()),
        _ => unreachable!(),
    }
}

fn acceptor(s: Box<dyn Serializer>, _salted: bool) -> Acceptor {
    Acceptor::with_clock(
        s,
        Box::new(Policy {
            #[cfg(feature = "wampcra")]
            salted: _salted,
        }),
        Box::new(|| "2026-10-20T00:00:00.000Z".into()),
    )
}

#[cfg(feature = "msgpack")]
#[test]
fn default_acceptor_uses_messagepack() {
    let mut joiner = Joiner::new("realm", Box::new(Codec::MsgPack), client("anonymous", ""));
    let (reply, welcomed) = Acceptor::default().receive(joiner.send_hello().unwrap()).unwrap();
    assert!(welcomed);
    assert!(joiner.receive(reply).unwrap().is_none());
}

#[test]
fn every_client_authenticator_joins_through_every_codec() {
    for codec in Codec::ALL {
        let serializer: Box<dyn Serializer> = Box::new(codec);
        for method in [
            "anonymous",
            "ticket",
            #[cfg(feature = "wampcra")]
            "wampcra",
            #[cfg(feature = "cryptosign")]
            "cryptosign",
        ] {
            for salted in [false, true] {
                let mut joiner = Joiner::new("realm", serializer.clone(), client(method, "secret"));
                let mut acceptor = acceptor(serializer.clone(), salted);
                assert!(acceptor.session_details().is_err());
                let (mut reply, mut welcomed) = acceptor.receive(joiner.send_hello().unwrap()).unwrap();
                if !welcomed {
                    assert_eq!(acceptor.state(), AcceptorState::ChallengeSent);
                    let authenticate = joiner.receive(reply).unwrap().unwrap();
                    (reply, welcomed) = acceptor.receive(authenticate).unwrap();
                }
                assert!(welcomed, "method {method}, salted {salted}");
                assert!(joiner.receive(reply).unwrap().is_none());
                let a = acceptor.session_details().unwrap();
                let c = joiner.session_details().unwrap().unwrap();
                assert_eq!(a.id, c.id);
                assert_eq!(a.realm, "realm");
                assert_eq!(a.authid, "alice");
                assert_eq!(a.auth_role, "user");
                assert_eq!(a.auth_method, method);
                assert_eq!(c.auth_method, method);
                assert_eq!(a.created_at, "2026-10-20T00:00:00.000Z");
                let pubkey = a.auth_extra.get("pubkey");
                if method == "cryptosign" {
                    assert_eq!(pubkey, Some(&Value::Str(PUBLIC.into())));
                } else {
                    assert_eq!(pubkey, None);
                }
                assert!(!c.roles.is_empty());
                assert!(acceptor.receive(joiner.send_hello().unwrap()).is_err());
            }
        }
    }
}

#[test]
fn wrong_secrets_abort_and_make_handshake_terminal() {
    for method in ["ticket", "wampcra"]
        .into_iter()
        .filter(|m| *m == "ticket" || cfg!(feature = "wampcra"))
    {
        let mut j = Joiner::new("realm", Box::new(Codec::ALL[0]), client(method, "wrong"));
        let mut a = acceptor(Box::new(Codec::ALL[0]), false);
        let (challenge, _) = a.receive(j.send_hello().unwrap()).unwrap();
        let response = j.receive(challenge).unwrap().unwrap();
        let (abort, welcomed) = a.receive(response.clone()).unwrap();
        assert!(!welcomed);
        assert_eq!(a.state(), AcceptorState::Aborted);
        assert!(j.receive(abort).is_err());
        assert!(a.session_details().is_err());
        assert!(a.receive(response).is_err());
    }
}

#[cfg(feature = "cryptosign")]
#[test]
fn cryptosign_must_sign_this_acceptors_challenge() {
    let mut j = Joiner::new("realm", Box::new(Codec::ALL[0]), client("cryptosign", ""));
    let mut a = acceptor(Box::new(Codec::ALL[0]), false);
    a.receive(j.send_hello().unwrap()).unwrap();
    let seed = hex::decode(SEED).unwrap();
    let signature = sign_cryptosign_challenge(&"00".repeat(32), &seed).unwrap();
    let response = Authenticate {
        signature,
        extra: HashMap::new(),
    };
    let abort = a.receive_message(&response).unwrap();
    assert_eq!(abort.message_type(), Value::Int(3));
    assert!(a.session_details().is_err());
}

#[test]
fn unsolicited_authenticate_and_unnegotiated_anonymous_are_rejected() {
    let mut a = Acceptor::default();
    assert!(
        a.receive_message(&Authenticate {
            signature: "secret".into(),
            extra: HashMap::new()
        })
        .is_err()
    );
    assert_eq!(a.state(), AcceptorState::None);
    struct TicketOnly;
    impl ServerAuthenticator for TicketOnly {
        fn methods(&self) -> Vec<String> {
            vec!["ticket".into()]
        }

        fn authenticate(&self, _: &AuthRequest) -> Result<AuthResponse, Error> {
            panic!("policy must not run before negotiation")
        }
    }
    let mut a = Acceptor::new(Box::new(Codec::ALL[0]), Box::new(TicketOnly));
    let hello = wampproto::messages::hello::Hello::new(
        "realm",
        "alice",
        HashMap::new(),
        wampproto::joiner::get_client_roles(),
        vec![],
    );
    let result = a.receive_message(&hello).unwrap();
    assert_eq!(result.message_type(), Value::Int(3));
}

#[test]
fn deferred_policy_keeps_state_in_rust_and_rejects_stale_completions() {
    use wampproto::acceptor::AcceptorAction;
    let mut a = Acceptor::default();
    let mut j = Joiner::new("realm", Box::new(Codec::ALL[0]), client("anonymous", ""));
    let hello = j.send_hello_message(None);
    let AcceptorAction::Authenticate(request) = a.begin_message(hello.as_ref()).unwrap() else {
        panic!("expected host policy request")
    };
    assert_eq!(request.authid, "alice");
    assert_eq!(a.state(), AcceptorState::AuthenticationPending);
    assert!(a.session_details().is_err());
    assert!(a.begin_message(hello.as_ref()).is_err());
    let welcome = a
        .complete_authentication(Ok(AuthResponse::new("alice", "user")))
        .unwrap();
    assert_eq!(welcome.message_type(), Value::Int(2));
    assert!(
        a.complete_authentication(Ok(AuthResponse::new("other", "other")))
            .is_err()
    );
    assert_eq!(a.session_details().unwrap().authid, "alice");
}

#[cfg(feature = "cryptosign")]
#[test]
fn the_proven_cryptosign_key_is_kept_lowercase() {
    let mut extra = HashMap::new();
    extra.insert("pubkey".into(), Value::Str(PUBLIC.to_uppercase()));
    let mut j = Joiner::new("realm", Box::new(Codec::ALL[0]), client("cryptosign", ""));
    let mut a = acceptor(Box::new(Codec::ALL[0]), false);
    let hello = j.send_hello().unwrap();
    let message = Codec::ALL[0].deserialize(hello).unwrap();
    let sent = message
        .as_any()
        .downcast_ref::<wampproto::messages::hello::Hello>()
        .unwrap();
    let mut auth_extra = sent.auth_extra.clone();
    auth_extra.extend(extra);
    let hello = wampproto::messages::hello::Hello {
        realm: sent.realm.clone(),
        authid: sent.authid.clone(),
        auth_methods: sent.auth_methods.clone(),
        auth_extra,
        roles: sent.roles.clone(),
    };
    let (challenge, _) = a.receive(Codec::ALL[0].serialize(&hello).unwrap()).unwrap();
    let (_, welcomed) = a.receive(j.receive(challenge).unwrap().unwrap()).unwrap();
    assert!(welcomed);
    let details = a.session_details().unwrap();
    assert_eq!(details.auth_extra.get("pubkey"), Some(&Value::Str(PUBLIC.into())));
}

#[test]
fn negotiation_skips_unavailable_methods() {
    use wampproto::authenticators::server::select_auth_method;
    for (method, enabled) in [
        ("wampcra", cfg!(feature = "wampcra")),
        ("cryptosign", cfg!(feature = "cryptosign")),
    ] {
        let proposed = [method.to_string(), "ticket".into()];
        assert_eq!(
            select_auth_method(&proposed, &proposed).unwrap(),
            if enabled { method } else { "ticket" }
        );
        assert_eq!(select_auth_method(&proposed, &proposed[..1]).is_ok(), enabled);
    }
}
