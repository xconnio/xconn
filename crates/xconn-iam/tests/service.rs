mod support;

use std::{collections::HashMap, time::Duration};
use support::{Harness, PASSWORD};
use xconn::{
    JSONSerializerSpec, Value,
    router::{RealmConfig, Router},
    session::Session,
};
use xconn_iam::{IamService, error};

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
            .connect_internal("lab", "iam", "trusted", Box::new(JSONSerializerSpec))
            .await
            .unwrap();
        let h = Harness::new();
        let service = IamService::start(host, h.iam.clone(), None).await.unwrap();

        let guest = router
            .connect_internal("lab", "registrar", "trusted", Box::new(JSONSerializerSpec))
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
            .connect_internal("lab", EMAIL, "trusted", Box::new(JSONSerializerSpec))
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
        .connect_internal("lab", "iam", "trusted", Box::new(JSONSerializerSpec))
        .await
        .unwrap();
    assert!(
        IamService::start(host, Harness::new().iam, Some("lab..iam"))
            .await
            .is_err()
    );
}
