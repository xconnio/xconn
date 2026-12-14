mod support;

use async_trait::async_trait;
use std::sync::{Arc, Mutex};
use support::{Harness, PASSWORD};
use uuid::Uuid;
use xconn_iam::{
    Events,
    error::{ACCESS_NOT_FOUND, RESOURCE_EXISTS, RESOURCE_NOT_FOUND, USER_NOT_AUTHORIZED},
    model::{Account, Principal, Resource, Role},
};

const ALICE: &str = "alice@example.com";
const BOB: &str = "bob@example.com";
const CAROL: &str = "carol@example.com";

async fn verified(h: &Harness, email: &str) {
    h.iam
        .create_account(email, "User", Some(PASSWORD.into()))
        .await
        .unwrap();
    h.iam.verify_account(email, &h.outbox.code(email), None).await.unwrap();
}

async fn people(h: &Harness) -> Resource {
    for email in [ALICE, BOB, CAROL] {
        verified(h, email).await;
    }
    h.iam
        .create_resource(ALICE, "laptop", "machine-1", &"a".repeat(64))
        .await
        .unwrap()
}

fn uri<T: std::fmt::Debug>(result: Result<T, xconn_iam::IamError>) -> &'static str {
    result.unwrap_err().uri
}

#[derive(Default)]
struct Recorded(Mutex<Vec<String>>);

#[async_trait]
impl Events for Recorded {
    async fn resource_updated(&self, _old: &Resource, new: &Resource) {
        self.0.lock().unwrap().push(format!("updated {}", new.name));
    }
    async fn resource_deleted(&self, resource: &Resource) {
        self.0.lock().unwrap().push(format!("deleted {}", resource.name));
    }
    async fn access_changed(&self, _resource: &Resource, account: &Account, role: Option<Role>) {
        let role = role.map_or("none", Role::as_str);
        self.0.lock().unwrap().push(format!("{} {role}", account.email));
    }
}

#[tokio::test]
async fn the_creator_owns_a_resource_with_its_own_realm() {
    let h = Harness::new();
    let laptop = people(&h).await;
    assert!(Uuid::parse_str(&laptop.realm).is_ok());
    assert_eq!(
        h.iam.resources(ALICE).await.unwrap(),
        vec![(laptop.clone(), Role::Owner)]
    );
    assert_eq!(h.iam.resources(BOB).await.unwrap(), vec![]);
    assert_eq!(
        h.iam.resource_for_realm(&laptop.realm).await.unwrap(),
        Some(laptop.clone())
    );

    let taken = h.iam.create_resource(BOB, "desk", "machine-1", &"b".repeat(64)).await;
    assert_eq!(uri(taken), RESOURCE_EXISTS);
    let email_like = h.iam.create_resource(BOB, "desk", "bob@machine", &"b".repeat(64)).await;
    assert_eq!(uri(email_like), xconn_iam::error::INVALID_ARGUMENT);
}

#[tokio::test]
async fn only_the_owner_grants_access_and_admins_only_see_it() {
    let mut h = Harness::new();
    let events = Arc::new(Recorded::default());
    h.with_events(events.clone());
    let laptop = people(&h).await;

    assert_eq!(uri(h.iam.my_access(BOB, laptop.id).await), RESOURCE_NOT_FOUND);
    assert_eq!(
        uri(h.iam.set_access(BOB, laptop.id, BOB, Role::Admin).await),
        RESOURCE_NOT_FOUND
    );

    h.iam.set_access(ALICE, laptop.id, BOB, Role::Admin).await.unwrap();
    h.iam.set_access(ALICE, laptop.id, CAROL, Role::Member).await.unwrap();
    h.iam.set_access(ALICE, laptop.id, CAROL, Role::Member).await.unwrap();
    assert_eq!(h.iam.my_access(CAROL, laptop.id).await.unwrap().role, Role::Member);
    assert_eq!(h.iam.accesses(BOB, laptop.id).await.unwrap().len(), 3);
    assert_eq!(uri(h.iam.accesses(CAROL, laptop.id).await), USER_NOT_AUTHORIZED);
    assert_eq!(
        uri(h.iam.set_access(BOB, laptop.id, CAROL, Role::Admin).await),
        USER_NOT_AUTHORIZED
    );
    assert_eq!(
        uri(h.iam.set_access(ALICE, laptop.id, ALICE, Role::Member).await),
        USER_NOT_AUTHORIZED
    );
    assert!(h.iam.set_access(ALICE, laptop.id, BOB, Role::Owner).await.is_err());
    assert_eq!(
        *events.0.lock().unwrap(),
        [format!("{BOB} admin"), format!("{CAROL} member")],
        "setting the same role again changes nothing"
    );
}

#[tokio::test]
async fn the_owner_revokes_others_and_anyone_can_leave() {
    let mut h = Harness::new();
    let events = Arc::new(Recorded::default());
    h.with_events(events.clone());
    let laptop = people(&h).await;
    h.iam.set_access(ALICE, laptop.id, BOB, Role::Admin).await.unwrap();
    h.iam.set_access(ALICE, laptop.id, CAROL, Role::Member).await.unwrap();

    assert_eq!(
        uri(h.iam.revoke_access(BOB, laptop.id, CAROL).await),
        USER_NOT_AUTHORIZED
    );
    assert_eq!(
        uri(h.iam.revoke_access(ALICE, laptop.id, ALICE).await),
        USER_NOT_AUTHORIZED
    );
    h.iam.revoke_access(CAROL, laptop.id, CAROL).await.unwrap();
    h.iam.revoke_access(ALICE, laptop.id, BOB).await.unwrap();
    assert_eq!(uri(h.iam.revoke_access(ALICE, laptop.id, BOB).await), ACCESS_NOT_FOUND);
    assert_eq!(h.iam.resources(BOB).await.unwrap(), vec![]);
    assert!(
        events
            .0
            .lock()
            .unwrap()
            .ends_with(&[format!("{CAROL} none"), format!("{BOB} none")])
    );
}

#[tokio::test]
async fn the_owner_renames_rekeys_and_deletes() {
    let mut h = Harness::new();
    let events = Arc::new(Recorded::default());
    h.with_events(events.clone());
    let laptop = people(&h).await;
    h.iam.set_access(ALICE, laptop.id, BOB, Role::Admin).await.unwrap();

    assert_eq!(
        uri(h.iam.update_resource(BOB, laptop.id, Some("mine"), None).await),
        USER_NOT_AUTHORIZED
    );
    let key = "c".repeat(64);
    let updated = h
        .iam
        .update_resource(ALICE, laptop.id, Some("notebook"), Some(&key))
        .await
        .unwrap();
    assert_eq!(
        (updated.name.as_str(), updated.public_key.as_str()),
        ("notebook", key.as_str())
    );
    assert_eq!(updated.realm, laptop.realm);

    assert_eq!(uri(h.iam.delete_resource(BOB, laptop.id).await), USER_NOT_AUTHORIZED);
    h.iam.delete_resource(ALICE, laptop.id).await.unwrap();
    assert_eq!(h.iam.resource_for_realm(&laptop.realm).await.unwrap(), None);
    assert!(
        events
            .0
            .lock()
            .unwrap()
            .ends_with(&["updated notebook".into(), "deleted notebook".into()])
    );
}

#[tokio::test]
async fn deleting_an_account_deletes_its_resources() {
    let mut h = Harness::new();
    let events = Arc::new(Recorded::default());
    h.with_events(events.clone());
    let laptop = people(&h).await;
    let desk = h
        .iam
        .create_resource(BOB, "desk", "machine-2", &"b".repeat(64))
        .await
        .unwrap();
    h.iam.set_access(BOB, desk.id, ALICE, Role::Member).await.unwrap();

    h.iam.delete_account(ALICE).await.unwrap();
    assert_eq!(h.iam.resource_for_realm(&laptop.realm).await.unwrap(), None);
    assert_eq!(h.iam.accesses(BOB, desk.id).await.unwrap().len(), 1);
    assert!(events.0.lock().unwrap().contains(&"deleted laptop".into()));
    assert!(!events.0.lock().unwrap().contains(&"deleted desk".into()));
}

#[tokio::test]
async fn access_keys_list_verified_accounts_with_unexpired_keys() {
    let h = Harness::new();
    let laptop = people(&h).await;
    h.iam.set_access(ALICE, laptop.id, BOB, Role::Member).await.unwrap();
    h.iam.request_login(BOB).await.unwrap();
    let bob_key = "d".repeat(64);
    h.iam.verify_login(BOB, &h.outbox.code(BOB), &bob_key).await.unwrap();

    let mut keys = h.iam.access_keys(&laptop, &[]).await.unwrap();
    keys.sort_by(|a, b| a.0.email.cmp(&b.0.email));
    let summary: Vec<_> = keys
        .iter()
        .map(|(account, role, keys)| (account.email.as_str(), *role, keys.len()))
        .collect();
    assert_eq!(summary, [(ALICE, Role::Owner, 0), (BOB, Role::Member, 1)]);

    // A key with its own role, listed only for the roles let into resources.
    let files_key = "e".repeat(64);
    h.iam
        .grant_principal(BOB, &files_key, None, Some("files"))
        .await
        .unwrap();
    let bob_keys = |keys: Vec<(Account, Role, Vec<Principal>)>| {
        let (_, _, keys) = keys.into_iter().find(|(account, ..)| account.email == BOB).unwrap();
        keys.into_iter().map(|key| key.role).collect::<Vec<_>>()
    };
    assert_eq!(bob_keys(h.iam.access_keys(&laptop, &[]).await.unwrap()), [None]);
    let mut roles = bob_keys(h.iam.access_keys(&laptop, &["files".into()]).await.unwrap());
    roles.sort();
    assert_eq!(roles, [None, Some("files".into())]);

    h.advance_secs(31 * 24 * 60 * 60);
    let keys = h.iam.access_keys(&laptop, &[]).await.unwrap();
    let bob = keys.iter().find(|(account, ..)| account.email == BOB).unwrap();
    assert_eq!(bob.2.len(), 0, "an expired key is left out");
}
