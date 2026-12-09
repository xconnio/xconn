mod support;

use async_trait::async_trait;
use std::sync::{Arc, Mutex};
use support::Harness;
use xconn_iam::{
    Events, IamError, PrincipalRef, error,
    model::{Account, Principal},
};

const EMAIL: &str = "alice@example.com";
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

fn key(byte: char) -> String {
    byte.to_string().repeat(64)
}

#[derive(Default)]
struct Recorded(Mutex<Vec<String>>);

#[async_trait]
impl Events for Recorded {
    async fn principal_added(&self, account: &Account, principal: &Principal) {
        self.0
            .lock()
            .unwrap()
            .push(format!("added {} {}", account.email, &principal.public_key[..1]));
    }

    async fn principal_removed(&self, account: &Account, principal: &Principal) {
        self.0
            .lock()
            .unwrap()
            .push(format!("removed {} {}", account.email, &principal.public_key[..1]));
    }

    async fn account_deleted(&self, account: &Account, principals: &[Principal]) {
        self.0
            .lock()
            .unwrap()
            .push(format!("deleted {} {}", account.email, principals.len()));
    }
}

/// Requests a login code and adds a device key with it.
async fn add(h: &Harness, email: &str, public_key: &str, device_id: Option<&str>) -> Result<Principal, IamError> {
    h.advance_secs(61);
    h.iam.request_login(email).await.unwrap();
    let code = h.outbox.code(email);
    h.iam.add_principal(email, &code, public_key, device_id, None).await
}

async fn verified(h: &Harness) {
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    h.iam
        .verify_account(EMAIL, &h.outbox.code(EMAIL), Some(&key('a')))
        .await
        .unwrap();
}

#[tokio::test]
async fn verification_issues_the_first_key_with_a_lifetime() {
    let h = Harness::new();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    let code = h.outbox.code(EMAIL);
    let (account, principal) = h.iam.verify_account(EMAIL, &code, Some(&key('A'))).await.unwrap();
    let principal = principal.unwrap();
    assert!(account.is_verified());
    assert_eq!(principal.public_key, key('a'), "keys are lowercased");
    assert_eq!(principal.expires_at, Some(principal.created_at + 30 * DAY_MS));
    assert_eq!(h.iam.principals(EMAIL).await.unwrap(), vec![principal]);
}

#[tokio::test]
async fn a_taken_key_fails_before_the_code_is_used() {
    let h = Harness::new();
    verified(&h).await;
    h.iam.create_account("bob@example.com", "Bob", None).await.unwrap();
    let code = h.outbox.code("bob@example.com");

    let error = h
        .iam
        .verify_account("bob@example.com", &code, Some(&key('a')))
        .await
        .unwrap_err();
    assert_eq!(error.uri, error::PRINCIPAL_EXISTS);
    h.iam
        .verify_account("bob@example.com", &code, Some(&key('b')))
        .await
        .unwrap();
}

#[tokio::test]
async fn login_needs_a_verified_account_and_a_login_code() {
    let h = Harness::new();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    let error = h.iam.request_login(EMAIL).await.unwrap_err();
    assert_eq!(error.uri, error::USER_NOT_VERIFIED);

    h.iam.verify_account(EMAIL, &h.outbox.code(EMAIL), None).await.unwrap();
    h.iam.request_login(EMAIL).await.unwrap();
    let principal = h
        .iam
        .verify_login(EMAIL, &h.outbox.code(EMAIL), &key('b'))
        .await
        .unwrap();
    assert!(principal.expires_at.is_some());

    let error = h
        .iam
        .verify_login(EMAIL, &h.outbox.code(EMAIL), &key('c'))
        .await
        .unwrap_err();
    assert_eq!(error.uri, error::OTP_INVALID, "a login code is single use");
}

#[tokio::test]
async fn devices_are_principals_that_never_expire() {
    let h = Harness::new();
    verified(&h).await;
    let error = h
        .iam
        .add_principal(EMAIL, "000000", &key('b'), None, None)
        .await
        .unwrap_err();
    assert_eq!(error.uri, error::OTP_INVALID, "adding a lasting key needs a login code");

    let device = add(&h, EMAIL, &key('b'), Some("laptop-1")).await.unwrap();
    assert_eq!(device.expires_at, None);

    let error = add(&h, EMAIL, &key('c'), Some("laptop-1")).await.unwrap_err();
    assert_eq!(error.uri, error::PRINCIPAL_EXISTS, "device IDs are unique");
    for bad in ["", "ab", &"g".repeat(64)] {
        let error = h.iam.add_principal(EMAIL, "000000", bad, None, None).await.unwrap_err();
        assert_eq!(error.uri, error::INVALID_ARGUMENT);
    }

    let removed = h
        .iam
        .remove_principal(EMAIL, PrincipalRef::DeviceId("laptop-1"))
        .await
        .unwrap();
    assert_eq!(removed, device);
    assert_eq!(h.iam.principals(EMAIL).await.unwrap().len(), 1);
}

#[tokio::test]
async fn rotation_keeps_the_device_and_replaces_the_key() {
    let h = Harness::new();
    verified(&h).await;
    let device = add(&h, EMAIL, &key('b'), Some("phone")).await.unwrap();

    let b = Some(key('b'));
    let error = h
        .iam
        .rotate_principal(EMAIL, b.as_deref(), &key('b'), &key('a'))
        .await
        .unwrap_err();
    assert_eq!(error.uri, error::PRINCIPAL_EXISTS);

    let rotated = h
        .iam
        .rotate_principal(EMAIL, b.as_deref(), &key('b'), &key('c'))
        .await
        .unwrap();
    assert_eq!(rotated.device_id, device.device_id);
    assert_eq!(rotated.expires_at, None);
    assert_ne!(rotated.id, device.id);
    let mut keys: Vec<_> = h
        .iam
        .principals(EMAIL)
        .await
        .unwrap()
        .into_iter()
        .map(|principal| principal.public_key)
        .collect();
    keys.sort();
    assert_eq!(keys, vec![key('a'), key('c')]);
}

#[tokio::test]
async fn only_the_key_itself_can_rotate_it() {
    let h = Harness::new();
    verified(&h).await;
    for caller in [None, Some(key('b'))] {
        let error = h
            .iam
            .rotate_principal(EMAIL, caller.as_deref(), &key('a'), &key('c'))
            .await
            .unwrap_err();
        assert_eq!(error.uri, error::USER_NOT_AUTHORIZED);
    }
}

#[tokio::test]
async fn rotation_renews_issued_keys_up_to_their_maximum_lifetime() {
    let h = Harness::new();
    verified(&h).await;
    let issued = h.iam.principals(EMAIL).await.unwrap().remove(0);
    let mut current = key('a');
    for (day, next) in [(29, 'b'), (58, 'c'), (87, 'd')] {
        h.advance_secs(29 * 24 * 60 * 60);
        let rotated = h
            .iam
            .rotate_principal(EMAIL, Some(&current), &current, &key(next))
            .await
            .unwrap();
        assert_eq!(rotated.issued_at, issued.issued_at, "day {day}");
        current = key(next);
        if day == 87 {
            assert_eq!(rotated.expires_at, Some(issued.issued_at + 90 * DAY_MS), "capped");
        }
    }
    h.advance_secs(3 * 24 * 60 * 60);
    let error = h
        .iam
        .rotate_principal(EMAIL, Some(&current), &current, &key('e'))
        .await
        .unwrap_err();
    assert_eq!(error.uri, error::PRINCIPAL_EXPIRED);
}

#[tokio::test]
async fn an_expired_key_cannot_be_rotated() {
    let h = Harness::new();
    verified(&h).await;
    h.advance_secs(31 * 24 * 60 * 60);
    let a = key('a');
    let error = h
        .iam
        .rotate_principal(EMAIL, Some(&a), &a, &key('b'))
        .await
        .unwrap_err();
    assert_eq!(error.uri, error::PRINCIPAL_EXPIRED);
}

#[tokio::test]
async fn principals_are_private_to_their_account() {
    let h = Harness::new();
    verified(&h).await;
    h.iam.create_account("bob@example.com", "Bob", None).await.unwrap();

    let error = h
        .iam
        .remove_principal("bob@example.com", PrincipalRef::PublicKey(&key('a')))
        .await
        .unwrap_err();
    assert_eq!(error.uri, error::PRINCIPAL_NOT_FOUND);
    let error = h
        .iam
        .rotate_principal("bob@example.com", Some(&key('a')), &key('a'), &key('e'))
        .await
        .unwrap_err();
    assert_eq!(error.uri, error::PRINCIPAL_NOT_FOUND);
}

#[tokio::test]
async fn changes_are_reported_and_deletion_takes_the_keys() {
    let mut h = Harness::new();
    let events = Arc::new(Recorded::default());
    h.with_events(events.clone());
    verified(&h).await;
    add(&h, EMAIL, &key('b'), None).await.unwrap();
    h.iam
        .rotate_principal(EMAIL, Some(&key('b')), &key('b'), &key('c'))
        .await
        .unwrap();
    h.iam
        .remove_principal(EMAIL, PrincipalRef::PublicKey(&key('c')))
        .await
        .unwrap();
    h.iam.delete_account(EMAIL).await.unwrap();

    assert_eq!(
        *events.0.lock().unwrap(),
        [
            "added alice@example.com a",
            "added alice@example.com b",
            "removed alice@example.com b",
            "added alice@example.com c",
            "removed alice@example.com c",
            "deleted alice@example.com 1",
        ]
    );

    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    h.advance_secs(60);
    h.iam.resend_verification(EMAIL).await.unwrap();
    h.iam
        .verify_account(EMAIL, &h.outbox.code(EMAIL), Some(&key('a')))
        .await
        .unwrap();
}

#[tokio::test]
async fn an_expired_key_can_be_issued_again() {
    let h = Harness::new();
    verified(&h).await;
    h.advance_secs(31 * 24 * 60 * 60);
    h.iam.request_login(EMAIL).await.unwrap();
    let principal = h
        .iam
        .verify_login(EMAIL, &h.outbox.code(EMAIL), &key('a'))
        .await
        .unwrap();
    assert_eq!(h.iam.principals(EMAIL).await.unwrap(), vec![principal]);
}

#[tokio::test]
async fn device_ids_are_unique_per_account() {
    let h = Harness::new();
    verified(&h).await;
    h.iam.create_account("bob@example.com", "Bob", None).await.unwrap();
    let code = h.outbox.code("bob@example.com");
    h.iam.verify_account("bob@example.com", &code, None).await.unwrap();

    add(&h, EMAIL, &key('b'), Some(" shared-host ")).await.unwrap();
    add(&h, "bob@example.com", &key('c'), Some("shared-host"))
        .await
        .unwrap();
    h.iam
        .remove_principal(EMAIL, PrincipalRef::DeviceId(" shared-host "))
        .await
        .unwrap();
    assert_eq!(h.iam.principals("bob@example.com").await.unwrap().len(), 1);
}

mod flaky {
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicBool, Ordering};
    use uuid::Uuid;
    use xconn_iam::{
        StoreError,
        model::{Access, Account, Invite, OtpPurpose, OtpState, Principal, Resource, Role},
        store::{AccountStore, InviteStore, MemoryStore, PrincipalStore, ResourceStore},
    };

    /// Fails the next principal insert, as if another request took the key first.
    #[derive(Default)]
    pub struct Store {
        inner: MemoryStore,
        pub fail_insert: AtomicBool,
    }

    #[async_trait]
    impl AccountStore for Store {
        async fn insert_account(&self, account: &Account) -> Result<(), StoreError> {
            self.inner.insert_account(account).await
        }
        async fn account_by_id(&self, id: Uuid) -> Result<Option<Account>, StoreError> {
            self.inner.account_by_id(id).await
        }
        async fn account_by_email(&self, email: &str) -> Result<Option<Account>, StoreError> {
            self.inner.account_by_email(email).await
        }
        async fn update_account(&self, account: &Account) -> Result<(), StoreError> {
            self.inner.update_account(account).await
        }
        async fn delete_account(&self, id: Uuid) -> Result<(), StoreError> {
            self.inner.delete_account(id).await
        }
        async fn otp_state(&self, id: Uuid, purpose: OtpPurpose) -> Result<Option<OtpState>, StoreError> {
            self.inner.otp_state(id, purpose).await
        }
        async fn update_otp_state(&self, state: &OtpState) -> Result<(), StoreError> {
            self.inner.update_otp_state(state).await
        }
    }

    #[async_trait]
    impl PrincipalStore for Store {
        async fn insert_principal(&self, principal: &Principal) -> Result<(), StoreError> {
            if self.fail_insert.swap(false, Ordering::SeqCst) {
                return Err(StoreError::Conflict);
            }
            self.inner.insert_principal(principal).await
        }
        async fn principal_by_key(&self, public_key: &str) -> Result<Option<Principal>, StoreError> {
            self.inner.principal_by_key(public_key).await
        }
        async fn principals(&self, account_id: Uuid) -> Result<Vec<Principal>, StoreError> {
            self.inner.principals(account_id).await
        }
        async fn replace_principal(&self, old_id: Uuid, new: &Principal) -> Result<(), StoreError> {
            self.inner.replace_principal(old_id, new).await
        }
        async fn delete_principal(&self, id: Uuid) -> Result<(), StoreError> {
            self.inner.delete_principal(id).await
        }
    }

    #[async_trait]
    impl ResourceStore for Store {
        async fn insert_resource(&self, resource: &Resource, owner: &Access) -> Result<(), StoreError> {
            self.inner.insert_resource(resource, owner).await
        }
        async fn resource_by_id(&self, id: Uuid) -> Result<Option<Resource>, StoreError> {
            self.inner.resource_by_id(id).await
        }
        async fn resource_by_realm(&self, realm: &str) -> Result<Option<Resource>, StoreError> {
            self.inner.resource_by_realm(realm).await
        }

        async fn resource_by_authid(&self, authid: &str) -> Result<Option<Resource>, StoreError> {
            self.inner.resource_by_authid(authid).await
        }
        async fn resources_for(&self, account_id: Uuid) -> Result<Vec<(Resource, Role)>, StoreError> {
            self.inner.resources_for(account_id).await
        }
        async fn update_resource(&self, resource: &Resource) -> Result<(), StoreError> {
            self.inner.update_resource(resource).await
        }
        async fn delete_resource(&self, id: Uuid) -> Result<(), StoreError> {
            self.inner.delete_resource(id).await
        }
        async fn access(&self, resource_id: Uuid, account_id: Uuid) -> Result<Option<Access>, StoreError> {
            self.inner.access(resource_id, account_id).await
        }
        async fn accesses(&self, resource_id: Uuid) -> Result<Vec<Access>, StoreError> {
            self.inner.accesses(resource_id).await
        }
        async fn put_access(&self, access: &Access) -> Result<(), StoreError> {
            self.inner.put_access(access).await
        }
        async fn delete_access(&self, resource_id: Uuid, account_id: Uuid) -> Result<(), StoreError> {
            self.inner.delete_access(resource_id, account_id).await
        }
    }

    #[async_trait]
    impl InviteStore for Store {
        async fn insert_invite(&self, invite: &Invite) -> Result<(), StoreError> {
            self.inner.insert_invite(invite).await
        }
        async fn invite(&self, id: Uuid) -> Result<Option<Invite>, StoreError> {
            self.inner.invite(id).await
        }
        async fn invites_to(&self, email: &str) -> Result<Vec<Invite>, StoreError> {
            self.inner.invites_to(email).await
        }
        async fn invites_from(&self, inviter_id: Uuid) -> Result<Vec<Invite>, StoreError> {
            self.inner.invites_from(inviter_id).await
        }
        async fn delete_invite(&self, id: Uuid) -> Result<(), StoreError> {
            self.inner.delete_invite(id).await
        }
        async fn accept_invite(&self, id: Uuid, access: &Access) -> Result<(), StoreError> {
            self.inner.accept_invite(id, access).await
        }
    }
}

#[tokio::test]
async fn a_code_is_given_back_when_its_key_cannot_be_stored() {
    use std::sync::atomic::Ordering;
    let mut h = Harness::new();
    let store = Arc::new(flaky::Store::default());
    h.with_store(store.clone());
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    let code = h.outbox.code(EMAIL);

    store.fail_insert.store(true, Ordering::SeqCst);
    let error = h.iam.verify_account(EMAIL, &code, Some(&key('a'))).await.unwrap_err();
    assert_eq!(error.uri, error::PRINCIPAL_EXISTS);
    assert!(!h.iam.account(EMAIL).await.unwrap().is_verified());

    let (account, principal) = h.iam.verify_account(EMAIL, &code, Some(&key('a'))).await.unwrap();
    assert!(
        account.is_verified() && principal.is_some(),
        "the same code works again"
    );
}

#[tokio::test]
async fn without_a_valid_code_a_key_is_neither_checked_nor_cleared() {
    let h = Harness::new();
    verified(&h).await;
    h.iam.create_account("bob@example.com", "Bob", None).await.unwrap();

    let error = h
        .iam
        .verify_account("bob@example.com", "000000", Some(&key('a')))
        .await
        .unwrap_err();
    assert_eq!(error.uri, error::OTP_INVALID, "no hint that the key is registered");

    h.advance_secs(31 * 24 * 60 * 60);
    let _ = h.iam.verify_account("bob@example.com", "000000", Some(&key('a'))).await;
    assert_eq!(
        h.iam.principals(EMAIL).await.unwrap().len(),
        1,
        "Alice's expired key stays"
    );
}

#[tokio::test]
async fn a_password_reset_removes_every_key() {
    let h = Harness::new();
    verified(&h).await;
    add(&h, EMAIL, &key('b'), Some("phone")).await.unwrap();

    h.advance_secs(61);
    h.iam.forgot_password(EMAIL).await.unwrap();
    let code = h.outbox.code(EMAIL);
    h.iam.reset_password(EMAIL, &code, "New-pass12".into()).await.unwrap();
    assert!(h.iam.principals(EMAIL).await.unwrap().is_empty());
}

#[tokio::test]
async fn only_unexpired_keys_of_verified_accounts_sign_in() {
    let h = Harness::new();
    verified(&h).await;
    let (account, principal) = h.iam.principal_for_login(&key('A')).await.unwrap().unwrap();
    assert_eq!((account.email.as_str(), principal.public_key), (EMAIL, key('a')));
    assert!(h.iam.principal_for_login(&key('b')).await.unwrap().is_none());

    h.advance_secs(31 * 24 * 60 * 60);
    assert!(h.iam.principal_for_login(&key('a')).await.unwrap().is_none());
}

#[tokio::test]
async fn huge_lifetimes_saturate_instead_of_wrapping() {
    use std::time::Duration;
    let mut h = Harness::new();
    h.with_config(|config| {
        config.issued_keys = Some(xconn_iam::IssuedKeys {
            ttl: Duration::MAX,
            max_lifetime: Duration::MAX,
        });
    });
    verified(&h).await;
    let principal = h.iam.principals(EMAIL).await.unwrap().remove(0);
    assert_eq!(principal.expires_at, Some(xconn_iam::model::MAX_TIME));
}

#[tokio::test]
async fn a_granted_key_is_a_login_key_issued_without_a_code() {
    let mut h = Harness::new();
    let events = Arc::new(Recorded::default());
    h.with_events(events.clone());
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    let unverified = h.iam.grant_principal(EMAIL, &key('b'), None, None).await.unwrap_err();
    assert_eq!(unverified.uri, error::USER_NOT_VERIFIED);
    h.iam
        .verify_account(EMAIL, &h.outbox.code(EMAIL), Some(&key('a')))
        .await
        .unwrap();
    let sent = h.outbox.len();

    let granted = h
        .iam
        .grant_principal(EMAIL, &key('b'), Some("laptop CLI"), None)
        .await
        .unwrap();
    assert_eq!(granted.expires_at, Some(granted.created_at + 30 * DAY_MS));
    assert_eq!(granted.name.as_deref(), Some("laptop CLI"));
    assert_eq!(h.outbox.len(), sent, "no code is sent");
    assert_eq!(events.0.lock().unwrap().last().unwrap(), "added alice@example.com b");
    let taken = h.iam.grant_principal(EMAIL, &key('a'), None, None).await.unwrap_err();
    assert_eq!(taken.uri, error::PRINCIPAL_EXISTS);
}
