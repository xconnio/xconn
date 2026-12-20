use std::collections::{HashMap, HashSet};
use xconn_core::{Codec, Router, router::RealmConfig};

#[tokio::test]
async fn invalid_batch_keeps_sessions_and_valid_replacement_reauthenticates() {
    let router = Router::new();
    for name in ["a", "b"] {
        router.add_realm(name, RealmConfig::default()).unwrap();
    }
    let _a = router
        .connect_internal("a", "user", "trusted", Box::new(Codec::Json))
        .await
        .unwrap();
    let _b = router
        .connect_internal("b", "user", "trusted", Box::new(Codec::Json))
        .await
        .unwrap();
    let remove = HashSet::from(["a".into()]);
    let add = |name: &str| HashMap::from([(name.to_owned(), RealmConfig::default())]);
    assert!(router.configure_realms(&remove, add("b")).is_err());
    assert_eq!(router.sessions("a").unwrap().len(), 1);
    router.configure_realms(&remove, add("a")).unwrap();
    assert!(router.sessions("a").unwrap().is_empty());
    assert_eq!(router.sessions("b").unwrap().len(), 1);
    router.add_alias("b", "alias").unwrap();
    assert!(
        router
            .configure_realms(&HashSet::from(["alias".into()]), HashMap::new())
            .is_err()
    );
    router.configure_realms(&remove, add("c")).unwrap();
    assert!(!router.has_realm("a"));
    assert!(router.has_realm("c"));
}
