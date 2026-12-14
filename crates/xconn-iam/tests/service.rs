mod support;

use std::{collections::HashMap, sync::Arc, time::Duration};
use support::{Harness, PASSWORD};
use xconn::{
    Codec, Value,
    router::{RealmConfig, Router},
    session::Session,
};
use xconn_iam::{EventPublisher, IamService, Roles, error};

const EMAIL: &str = "alice@example.com";

async fn call(session: &Session, uri: &str, args: Vec<Value>, kwargs: HashMap<String, Value>) -> Result<Value, String> {
    let response = session.call(uri).args(args).kwargs(kwargs).send().await.unwrap();
    match response.error {
        Some(error) => Err(error.uri),
        None => Ok(response
            .args
            .and_then(|args| args.into_iter().next())
            .unwrap_or(Value::Null)),
    }
}

fn str(value: &str) -> Value {
    Value::Str(value.into())
}

#[tokio::test]
async fn procedures_serve_the_account_flow() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let router = Router::new();
        let config = RealmConfig {
            disclose_caller: true,
            ..Default::default()
        };
        router.add_realm("lab", config).unwrap();
        let host = router
            .connect_internal("lab", "iam", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let h = Harness::new();
        let service = IamService::start(host, h.iam.clone(), None, None).await.unwrap();

        let guest = router
            .connect_internal("lab", "registrar", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let created = call(
            &guest,
            "io.xconn.iam.account.create",
            vec![str(EMAIL), str("Alice"), str(PASSWORD)],
            HashMap::new(),
        )
        .await
        .unwrap();
        let Value::Dict(fields) = created else {
            panic!("expected an account")
        };
        assert_eq!(fields["email"], str(EMAIL));
        assert_eq!(fields["verified"], Value::Bool(false));

        let kwargs = HashMap::from([("password".into(), str(PASSWORD))]);
        let bob = vec![str("bob@example.com"), str("Bob"), Value::Null];
        call(&guest, "io.xconn.iam.account.create", bob, kwargs).await.unwrap();
        let bob = h.iam.account("bob@example.com").await.unwrap();
        assert!(bob.password.is_some(), "a null argument falls back to the keyword");

        let again = call(
            &guest,
            "io.xconn.iam.account.create",
            vec![str(EMAIL), str("A")],
            HashMap::new(),
        )
        .await;
        assert_eq!(again.unwrap_err(), error::USER_EXISTS);

        let code = h.outbox.code(EMAIL);
        let kwargs = HashMap::from([("email".into(), str(EMAIL)), ("code".into(), str(&code))]);
        call(&guest, "io.xconn.iam.account.verify", vec![], kwargs)
            .await
            .unwrap();

        let alice = router
            .connect_internal("lab", EMAIL, "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let kwargs = HashMap::from([("name".into(), str("Alice B"))]);
        let Value::Dict(fields) = call(&alice, "io.xconn.iam.account.update", vec![], kwargs)
            .await
            .unwrap()
        else {
            panic!("expected an account")
        };
        assert_eq!(fields["name"], str("Alice B"));
        assert_eq!(fields["verified"], Value::Bool(true));

        call(&alice, "io.xconn.iam.account.delete", vec![], HashMap::new())
            .await
            .unwrap();
        let gone = call(&alice, "io.xconn.iam.account.get", vec![], HashMap::new()).await;
        assert_eq!(gone.unwrap_err(), error::USER_NOT_FOUND);

        service.close().await.unwrap();
        let closed = call(&alice, "io.xconn.iam.account.get", vec![], HashMap::new()).await;
        assert_eq!(closed.unwrap_err(), "wamp.error.no_such_procedure");
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn invalid_prefix_is_rejected() {
    let router = Router::new();
    router.add_realm("lab", RealmConfig::default()).unwrap();
    let host = router
        .connect_internal("lab", "iam", "trusted", Box::new(Codec::Json))
        .await
        .unwrap();
    assert!(
        IamService::start(host, Harness::new().iam, Some("lab..iam"), None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn login_principals_and_events_over_wamp() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let router = Router::new();
        let config = RealmConfig {
            disclose_caller: true,
            ..Default::default()
        };
        router.add_realm("lab", config).unwrap();
        let connect = |authid: &'static str| router.connect_internal("lab", authid, "trusted", Box::new(Codec::Json));

        let mut h = Harness::new();
        h.with_events(Arc::new(EventPublisher::new(connect("events").await.unwrap(), None)));
        let service = IamService::start(connect("iam").await.unwrap(), h.iam.clone(), None, None)
            .await
            .unwrap();

        let watcher = connect("watcher").await.unwrap();
        let (sender, mut added) = tokio::sync::mpsc::unbounded_channel();
        watcher
            .subscribe("io.xconn.iam.principal.on_add", move |event| {
                let sender = sender.clone();
                async move {
                    let _ = sender.send(event.args);
                }
            })
            .send()
            .await
            .unwrap();

        let guest = connect("registrar").await.unwrap();
        call(
            &guest,
            "io.xconn.iam.account.create",
            vec![str(EMAIL), str("Alice"), str(PASSWORD)],
            HashMap::new(),
        )
        .await
        .unwrap();
        let code = h.outbox.code(EMAIL);
        let verified = call(
            &guest,
            "io.xconn.iam.account.verify",
            vec![str(EMAIL), str(&code), str(&"a".repeat(64))],
            HashMap::new(),
        )
        .await
        .unwrap();
        let Value::Dict(fields) = verified else {
            panic!("expected a dict")
        };
        assert!(matches!(&fields["account"], Value::Dict(_)));
        let Value::Dict(principal) = &fields["principal"] else {
            panic!("expected a principal")
        };
        assert_eq!(principal["public_key"], str(&"a".repeat(64)));

        let event = added.recv().await.unwrap();
        assert_eq!(event[0], str(EMAIL));

        let error = call(&guest, "io.xconn.iam.account.login", vec![str(EMAIL)], HashMap::new()).await;
        assert_eq!(
            error.unwrap_err(),
            error::USER_NOT_AUTHORIZED,
            "login is for the caller's own account"
        );

        let alice = connect(EMAIL).await.unwrap();
        call(&alice, "io.xconn.iam.account.login", vec![str(EMAIL)], HashMap::new())
            .await
            .unwrap();
        let code = h.outbox.code(EMAIL);
        call(
            &alice,
            "io.xconn.iam.account.login.verify",
            vec![str(EMAIL), str(&code), str(&"b".repeat(64))],
            HashMap::new(),
        )
        .await
        .unwrap();

        h.advance_secs(61);
        call(&alice, "io.xconn.iam.account.login", vec![str(EMAIL)], HashMap::new())
            .await
            .unwrap();
        let code = h.outbox.code(EMAIL);
        let device = vec![str(&code), str(&"c".repeat(64)), str("phone-1"), str("Phone")];
        call(&alice, "io.xconn.iam.principal.add", device, HashMap::new())
            .await
            .unwrap();
        let rotate = vec![str(&"c".repeat(64)), str(&"d".repeat(64))];
        let error = call(&alice, "io.xconn.iam.principal.rotate", rotate, HashMap::new()).await;
        assert_eq!(
            error.unwrap_err(),
            error::USER_NOT_AUTHORIZED,
            "an internal session proved no key"
        );
        let kwargs = HashMap::from([("device_id".into(), str("phone-1"))]);
        call(&alice, "io.xconn.iam.principal.delete", vec![], kwargs)
            .await
            .unwrap();
        let error = call(&alice, "io.xconn.iam.principal.delete", vec![], HashMap::new()).await;
        assert_eq!(error.unwrap_err(), error::INVALID_ARGUMENT);

        let Value::List(principals) = call(&alice, "io.xconn.iam.principal.list", vec![], HashMap::new())
            .await
            .unwrap()
        else {
            panic!("expected a list")
        };
        assert_eq!(principals.len(), 2, "the verified key and the login key");

        service.close().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_service_role_keeps_other_identities_off_accounts() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let router = Router::new();
        let mut config = RealmConfig {
            disclose_caller: true,
            ..Default::default()
        };
        for role in ["user", "password", "share", "files"] {
            config.roles.insert(role.into(), vec![xconn::router::Permission::all()]);
        }
        router.add_realm("lab", config).unwrap();
        let connect = |role: &'static str| router.connect_internal("lab", EMAIL, role, Box::new(Codec::Json));
        let h = Harness::new();
        h.iam
            .create_account(EMAIL, "Alice", Some(PASSWORD.into()))
            .await
            .unwrap();
        let roles = Roles {
            account: "user".into(),
            password: Some("password".into()),
            service: Some("trusted".into()),
            key_roles: vec!["share".into(), "files".into()],
            resource_key_roles: vec!["files".into()],
        };
        let service = IamService::start(connect("trusted").await.unwrap(), h.iam.clone(), None, Some(roles))
            .await
            .unwrap();

        let get =
            |session: Session| async move { call(&session, "io.xconn.iam.account.get", vec![], HashMap::new()).await };
        assert_eq!(
            get(connect("trusted").await.unwrap()).await,
            Err(error::USER_NOT_AUTHORIZED.into())
        );
        assert!(get(connect("user").await.unwrap()).await.is_ok());
        assert_eq!(
            get(connect("password").await.unwrap()).await,
            Err(error::USER_NOT_AUTHORIZED.into())
        );
        assert!(
            get(connect("share").await.unwrap()).await.is_ok(),
            "a key role reads its own account"
        );
        let update = call(
            &connect("share").await.unwrap(),
            "io.xconn.iam.account.update",
            vec!["Mallory".into()],
            HashMap::new(),
        )
        .await;
        assert_eq!(update, Err(error::USER_NOT_AUTHORIZED.into()), "but changes nothing");
        let list = |role| async move {
            call(
                &connect(role).await.unwrap(),
                "io.xconn.iam.resource.list",
                vec![],
                HashMap::new(),
            )
            .await
        };
        // The account isn't verified, so the list itself is refused, past the role check.
        assert_eq!(
            list("files").await,
            Err(error::USER_NOT_VERIFIED.into()),
            "a key role let into resources may list them"
        );
        assert_eq!(
            list("share").await,
            Err(error::USER_NOT_AUTHORIZED.into()),
            "others don't"
        );
        for procedure in ["io.xconn.iam.principal.list", "io.xconn.iam.resource.access.get"] {
            let read = call(&connect("share").await.unwrap(), procedure, vec![], HashMap::new()).await;
            assert_eq!(read, Err(error::USER_NOT_AUTHORIZED.into()), "nor sees {procedure}");
        }
        let get_for = |session: Session| async move {
            call(&session, "io.xconn.iam.account.get", vec![EMAIL.into()], HashMap::new()).await
        };
        assert!(
            get_for(connect("trusted").await.unwrap()).await.is_ok(),
            "a service names the account"
        );
        assert_eq!(
            get_for(connect("user").await.unwrap()).await,
            Err(error::USER_NOT_AUTHORIZED.into()),
            "an account can't name another"
        );
        assert_eq!(
            get_for(connect("share").await.unwrap()).await,
            Err(error::USER_NOT_AUTHORIZED.into()),
            "nor can a key role"
        );
        let password = connect("password").await.unwrap();
        let login = call(
            &password,
            "io.xconn.iam.account.login",
            vec![EMAIL.into()],
            HashMap::new(),
        )
        .await;
        assert_eq!(login, Err(error::USER_NOT_VERIFIED.into()), "past the role check");

        let grant = |session: Session| async move {
            let args = vec![EMAIL.into(), "b".repeat(64).into()];
            call(&session, "io.xconn.iam.principal.grant", args, HashMap::new()).await
        };
        assert_eq!(
            grant(connect("user").await.unwrap()).await,
            Err(error::USER_NOT_AUTHORIZED.into())
        );
        assert_eq!(
            grant(connect("trusted").await.unwrap()).await,
            Err(error::USER_NOT_VERIFIED.into()),
            "past the role check"
        );
        service.close().await.unwrap();
    })
    .await
    .unwrap();
}
