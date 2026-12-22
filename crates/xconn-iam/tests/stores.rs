//! The storage rules every store must follow, run against each one built. Postgres
//! runs when `XCONN_IAM_POSTGRES_URL` is set, in a fresh schema.
mod support;

use std::sync::Arc;
use support::Harness;
use uuid::Uuid;
use xconn_iam::{
    StoreError,
    model::{Access, Account, Invite, OtpPurpose, OtpState, Password, Principal, Resource, Role},
    store::{MemoryStore, Store},
};

struct Stores {
    backends: Vec<(&'static str, Arc<dyn Store>)>,
    #[cfg(feature = "sqlite")]
    sqlite_path: std::path::PathBuf,
    #[cfg(feature = "postgres")]
    postgres_schema: Option<(String, String)>,
}

#[cfg(feature = "sqlite")]
impl Drop for Stores {
    fn drop(&mut self) {
        self.backends.clear();
        for suffix in ["", "-wal", "-shm"] {
            let mut path = self.sqlite_path.as_os_str().to_owned();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
    }
}

impl Stores {
    /// Drops the Postgres test schema; a failing test leaves it behind.
    async fn finish(self) {
        #[cfg(feature = "postgres")]
        if let Some((url, schema)) = &self.postgres_schema {
            use sqlx::Connection;
            let mut connection = sqlx::PgConnection::connect(url).await.unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA \"{schema}\" CASCADE")))
                .execute(&mut connection)
                .await
                .unwrap();
        }
    }

    fn iter(&self) -> impl Iterator<Item = (&'static str, Arc<dyn Store>)> + '_ {
        self.backends.iter().cloned()
    }
}

async fn stores() -> Stores {
    let mut stores = Stores {
        backends: Vec::new(),
        #[cfg(feature = "sqlite")]
        sqlite_path: std::env::temp_dir().join(format!("xconn-iam-{}.db", Uuid::new_v4())),
        #[cfg(feature = "postgres")]
        postgres_schema: None,
    };
    stores.backends.push(("memory", Arc::new(MemoryStore::new())));
    #[cfg(feature = "sqlite")]
    {
        use xconn_iam::store::SqliteStore;
        stores.backends.push((
            "sqlite file",
            Arc::new(SqliteStore::open_file(&stores.sqlite_path).await.unwrap()),
        ));
        stores.backends.push((
            "sqlite memory",
            Arc::new(SqliteStore::connect("sqlite::memory:").await.unwrap()),
        ));
    }
    #[cfg(feature = "postgres")]
    if let Ok(url) = std::env::var("XCONN_IAM_POSTGRES_URL") {
        use xconn_iam::store::PgStore;
        let schema = format!("iam_test_{}", Uuid::new_v4().simple());
        stores.backends.push((
            "postgres",
            Arc::new(PgStore::connect(&url, Some(&schema)).await.unwrap()),
        ));
        stores.postgres_schema = Some((url, schema));
    }
    stores
}

fn account(email: &str) -> Account {
    Account {
        id: Uuid::new_v4(),
        email: email.into(),
        name: "Alice".into(),
        password: Some(Password {
            hash: "hash".into(),
            salt: "salt".into(),
            iterations: 600_000,
            key_length: 32,
        }),
        verified_at: None,
        created_at: 1_000,
        updated_at: 1_000,
        version: 0,
    }
}

fn principal(account_id: Uuid, key: char, device_id: Option<&str>, created_at: i64) -> Principal {
    Principal {
        id: Uuid::new_v4(),
        account_id,
        public_key: key.to_string().repeat(64),
        device_id: device_id.map(Into::into),
        name: None,
        created_at,
        issued_at: created_at,
        expires_at: Some(created_at + 1_000),
        role: None,
    }
}

#[tokio::test]
async fn accounts_follow_the_store_rules() {
    let stores = stores().await;
    for (name, store) in stores.iter() {
        let alice = account("alice@example.com");
        store.insert_account(&alice).await.unwrap();
        assert_eq!(
            store.account_by_id(alice.id).await.unwrap().as_ref(),
            Some(&alice),
            "{name}"
        );
        assert_eq!(
            store.account_by_email("alice@example.com").await.unwrap().as_ref(),
            Some(&alice),
            "{name}"
        );
        let twin = Account {
            id: Uuid::new_v4(),
            ..alice.clone()
        };
        assert_eq!(
            store.insert_account(&twin).await,
            Err(StoreError::Conflict),
            "{name}: email"
        );

        let changed = Account {
            password: None,
            verified_at: Some(2_000),
            updated_at: 2_000,
            ..alice.clone()
        };
        store.update_account(&changed).await.unwrap();
        let stored = store.account_by_id(alice.id).await.unwrap().unwrap();
        assert_eq!(
            stored,
            Account {
                version: 1,
                ..changed.clone()
            },
            "{name}"
        );
        assert_eq!(
            store.update_account(&changed).await,
            Err(StoreError::Conflict),
            "{name}: stale"
        );

        let bob = account("bob@example.com");
        store.insert_account(&bob).await.unwrap();
        let taken = Account {
            email: "bob@example.com".into(),
            ..stored.clone()
        };
        assert_eq!(
            store.update_account(&taken).await,
            Err(StoreError::Conflict),
            "{name}: email taken"
        );

        store.delete_account(alice.id).await.unwrap();
        assert_eq!(
            store.delete_account(alice.id).await,
            Err(StoreError::NotFound),
            "{name}"
        );
        assert_eq!(store.update_account(&stored).await, Err(StoreError::NotFound), "{name}");
        assert_eq!(
            store.account_by_email("alice@example.com").await.unwrap(),
            None,
            "{name}"
        );
    }
    stores.finish().await;
}

#[tokio::test]
async fn code_state_is_versioned_per_purpose() {
    let stores = stores().await;
    for (name, store) in stores.iter() {
        let alice = account("alice@example.com");
        store.insert_account(&alice).await.unwrap();
        assert_eq!(
            store.otp_state(alice.id, OtpPurpose::Verify).await.unwrap(),
            None,
            "{name}"
        );

        let mut state = OtpState::new(alice.id, OtpPurpose::Verify);
        state.code_hash = Some("hash".into());
        state.expires_at = Some(5_000);
        state.send_count = 1;
        store.update_otp_state(&state).await.unwrap();
        assert_eq!(
            store.update_otp_state(&state).await,
            Err(StoreError::Conflict),
            "{name}: insert twice"
        );

        let stored = store.otp_state(alice.id, OtpPurpose::Verify).await.unwrap().unwrap();
        assert_eq!(
            stored,
            OtpState {
                version: 1,
                ..state.clone()
            },
            "{name}"
        );
        let used = OtpState {
            code_hash: None,
            expires_at: None,
            ..stored.clone()
        };
        store.update_otp_state(&used).await.unwrap();
        assert_eq!(
            store.update_otp_state(&used).await,
            Err(StoreError::Conflict),
            "{name}: stale"
        );
        assert_eq!(
            store.otp_state(alice.id, OtpPurpose::Login).await.unwrap(),
            None,
            "{name}"
        );

        let stranger = OtpState::new(Uuid::new_v4(), OtpPurpose::Verify);
        assert_eq!(
            store.update_otp_state(&stranger).await,
            Err(StoreError::NotFound),
            "{name}"
        );
        let never_stored = OtpState {
            version: 3,
            ..OtpState::new(alice.id, OtpPurpose::PasswordReset)
        };
        assert_eq!(
            store.update_otp_state(&never_stored).await,
            Err(StoreError::NotFound),
            "{name}"
        );

        store.delete_account(alice.id).await.unwrap();
        assert_eq!(
            store.otp_state(alice.id, OtpPurpose::Verify).await.unwrap(),
            None,
            "{name}"
        );
    }
    stores.finish().await;
}

#[tokio::test]
async fn principals_follow_the_store_rules() {
    let stores = stores().await;
    for (name, store) in stores.iter() {
        let alice = account("alice@example.com");
        let bob = account("bob@example.com");
        store.insert_account(&alice).await.unwrap();
        store.insert_account(&bob).await.unwrap();

        let laptop = principal(alice.id, 'a', Some("laptop"), 2_000);
        let phone = Principal {
            expires_at: Some(xconn_iam::model::MAX_TIME),
            role: Some("share".into()),
            ..principal(alice.id, 'b', None, 1_000)
        };
        store.insert_principal(&laptop).await.unwrap();
        store.insert_principal(&phone).await.unwrap();
        assert_eq!(
            store.principals(alice.id).await.unwrap(),
            vec![phone.clone(), laptop.clone()],
            "{name}: oldest first"
        );
        assert_eq!(
            store.principal_by_key(&laptop.public_key).await.unwrap(),
            Some(laptop.clone()),
            "{name}"
        );

        let same_key = principal(bob.id, 'a', None, 3_000);
        assert_eq!(
            store.insert_principal(&same_key).await,
            Err(StoreError::Conflict),
            "{name}: key"
        );
        let same_device = principal(alice.id, 'c', Some("laptop"), 3_000);
        assert_eq!(
            store.insert_principal(&same_device).await,
            Err(StoreError::Conflict),
            "{name}: device"
        );
        store
            .insert_principal(&principal(bob.id, 'c', Some("laptop"), 3_000))
            .await
            .unwrap();
        let orphan = principal(Uuid::new_v4(), 'd', None, 3_000);
        assert_eq!(
            store.insert_principal(&orphan).await,
            Err(StoreError::NotFound),
            "{name}"
        );

        let onto_taken = Principal {
            id: Uuid::new_v4(),
            public_key: phone.public_key.clone(),
            ..laptop.clone()
        };
        assert_eq!(
            store.replace_principal(laptop.id, &onto_taken).await,
            Err(StoreError::Conflict),
            "{name}"
        );
        assert_eq!(
            store.principal_by_key(&laptop.public_key).await.unwrap(),
            Some(laptop.clone()),
            "{name}: a failed swap keeps the old key"
        );

        let rotated = Principal {
            id: Uuid::new_v4(),
            public_key: "e".repeat(64),
            ..laptop.clone()
        };
        let elsewhere = Principal {
            account_id: Uuid::new_v4(),
            ..rotated.clone()
        };
        assert_eq!(
            store.replace_principal(laptop.id, &elsewhere).await,
            Err(StoreError::NotFound),
            "{name}: new account gone"
        );
        store.replace_principal(laptop.id, &rotated).await.unwrap();
        assert_eq!(
            store.principal_by_key(&laptop.public_key).await.unwrap(),
            None,
            "{name}"
        );
        assert_eq!(
            store.replace_principal(laptop.id, &rotated).await,
            Err(StoreError::NotFound),
            "{name}"
        );

        store.delete_principal(phone.id).await.unwrap();
        assert_eq!(
            store.delete_principal(phone.id).await,
            Err(StoreError::NotFound),
            "{name}"
        );
        store.delete_account(alice.id).await.unwrap();
        assert_eq!(
            store.principal_by_key(&rotated.public_key).await.unwrap(),
            None,
            "{name}: cascade"
        );
        assert_eq!(store.principals(bob.id).await.unwrap().len(), 1, "{name}");
    }
    stores.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_account_flow_runs_on_every_store() {
    const EMAIL: &str = "alice@example.com";
    let stores = stores().await;
    for (name, store) in stores.iter() {
        let mut h = Harness::new();
        h.with_store(store);
        h.iam
            .create_account(EMAIL, "Alice", Some(support::PASSWORD.into()))
            .await
            .unwrap();
        let code = h.outbox.code(EMAIL);
        let wrong = if code == "000000" { "111111" } else { "000000" };

        let guesses = (0..12).map(|_| {
            let iam = h.iam.clone();
            tokio::spawn(async move { iam.verify_account(EMAIL, wrong, None).await.unwrap_err().uri })
        });
        let mut invalid = 0;
        for guess in guesses {
            if guess.await.unwrap() == xconn_iam::error::OTP_INVALID {
                invalid += 1;
            }
        }
        assert_eq!(invalid, 5, "{name}: concurrent wrong guesses are all counted");

        h.advance_secs(61);
        h.iam.resend_verification(EMAIL).await.unwrap();
        let key = "a".repeat(64);
        let (account, principal) = h
            .iam
            .verify_account(EMAIL, &h.outbox.code(EMAIL), Some(&key))
            .await
            .unwrap();
        assert!(account.is_verified(), "{name}");
        let (_, found) = h.iam.principal_for_login(&key).await.unwrap().unwrap();
        assert_eq!(Some(found), principal, "{name}");
        h.iam.delete_account(EMAIL).await.unwrap();
    }
    stores.finish().await;
}

fn resource(owner_id: Uuid, name: &str, key: char, created_at: i64) -> Resource {
    Resource {
        id: Uuid::new_v4(),
        owner_id,
        name: name.into(),
        authid: format!("machine-{key}"),
        public_key: key.to_string().repeat(64),
        realm: Uuid::new_v4().to_string(),
        created_at,
        updated_at: created_at,
        version: 0,
    }
}

fn access(resource: &Resource, account_id: Uuid, role: Role) -> Access {
    Access {
        resource_id: resource.id,
        account_id,
        role,
        created_at: resource.created_at,
    }
}

#[tokio::test]
async fn resources_follow_the_store_rules() {
    let stores = stores().await;
    for (name, store) in stores.iter() {
        let alice = account("alice@example.com");
        let bob = account("bob@example.com");
        store.insert_account(&alice).await.unwrap();
        store.insert_account(&bob).await.unwrap();

        let laptop = resource(alice.id, "laptop", 'a', 2_000);
        let desk = resource(alice.id, "desk", 'b', 1_000);
        store
            .insert_resource(&laptop, &access(&laptop, alice.id, Role::Owner))
            .await
            .unwrap();
        store
            .insert_resource(&desk, &access(&desk, alice.id, Role::Owner))
            .await
            .unwrap();
        assert_eq!(
            store.resource_by_id(laptop.id).await.unwrap(),
            Some(laptop.clone()),
            "{name}"
        );
        assert_eq!(
            store.resource_by_realm(&laptop.realm).await.unwrap(),
            Some(laptop.clone()),
            "{name}"
        );
        assert_eq!(
            store.resource_by_authid(&laptop.authid).await.unwrap(),
            Some(laptop.clone()),
            "{name}"
        );
        assert_eq!(store.resource_by_authid("nobody").await.unwrap(), None, "{name}");
        assert_eq!(
            store.resources_for(alice.id).await.unwrap(),
            vec![(desk.clone(), Role::Owner), (laptop.clone(), Role::Owner)],
            "{name}: oldest first"
        );

        let same_name = resource(alice.id, "laptop", 'c', 3_000);
        let same_key = Resource {
            public_key: laptop.public_key.clone(),
            ..resource(bob.id, "laptop", 'c', 3_000)
        };
        let same_authid = Resource {
            authid: laptop.authid.clone(),
            ..resource(bob.id, "other", 'c', 3_000)
        };
        for (case, taken) in [("name", &same_name), ("key", &same_key), ("authid", &same_authid)] {
            let owner = access(taken, taken.owner_id, Role::Owner);
            assert_eq!(
                store.insert_resource(taken, &owner).await,
                Err(StoreError::Conflict),
                "{name}: {case}"
            );
        }
        let orphan = resource(Uuid::new_v4(), "orphan", 'd', 3_000);
        let owner = access(&orphan, orphan.owner_id, Role::Owner);
        assert_eq!(
            store.insert_resource(&orphan, &owner).await,
            Err(StoreError::NotFound),
            "{name}"
        );
        assert_eq!(store.resource_by_id(orphan.id).await.unwrap(), None, "{name}");

        let renamed = Resource {
            name: "desk".into(),
            ..laptop.clone()
        };
        assert_eq!(
            store.update_resource(&renamed).await,
            Err(StoreError::Conflict),
            "{name}: name taken"
        );
        let renamed = Resource {
            name: "notebook".into(),
            updated_at: 4_000,
            ..laptop.clone()
        };
        store.update_resource(&renamed).await.unwrap();
        assert_eq!(
            store.update_resource(&renamed).await,
            Err(StoreError::Conflict),
            "{name}: stale"
        );
        let stored = store.resource_by_id(laptop.id).await.unwrap().unwrap();
        assert_eq!(
            stored,
            Resource {
                version: 1,
                ..renamed.clone()
            },
            "{name}"
        );

        let member = access(&laptop, bob.id, Role::Member);
        store.put_access(&member).await.unwrap();
        store
            .put_access(&Access {
                role: Role::Admin,
                ..member.clone()
            })
            .await
            .unwrap();
        assert_eq!(
            store.access(laptop.id, bob.id).await.unwrap().map(|access| access.role),
            Some(Role::Admin),
            "{name}: replaced"
        );
        assert_eq!(store.accesses(laptop.id).await.unwrap().len(), 2, "{name}");
        assert_eq!(store.resources_for(bob.id).await.unwrap().len(), 1, "{name}");
        let stranger = access(&laptop, Uuid::new_v4(), Role::Member);
        assert_eq!(store.put_access(&stranger).await, Err(StoreError::NotFound), "{name}");

        store.delete_access(laptop.id, bob.id).await.unwrap();
        assert_eq!(
            store.delete_access(laptop.id, bob.id).await,
            Err(StoreError::NotFound),
            "{name}"
        );
        store.put_access(&member).await.unwrap();

        store.delete_resource(laptop.id).await.unwrap();
        assert_eq!(
            store.delete_resource(laptop.id).await,
            Err(StoreError::NotFound),
            "{name}"
        );
        assert_eq!(
            store.accesses(laptop.id).await.unwrap(),
            vec![],
            "{name}: access goes with it"
        );

        let shared = resource(bob.id, "shared", 'e', 5_000);
        store
            .insert_resource(&shared, &access(&shared, bob.id, Role::Owner))
            .await
            .unwrap();
        store
            .put_access(&access(&shared, alice.id, Role::Member))
            .await
            .unwrap();
        store.delete_account(alice.id).await.unwrap();
        assert_eq!(
            store.resource_by_id(desk.id).await.unwrap(),
            None,
            "{name}: owned go with the account"
        );
        assert_eq!(
            store.accesses(shared.id).await.unwrap().len(),
            1,
            "{name}: and its access elsewhere"
        );
    }
    stores.finish().await;
}

fn invite(resource: &Resource, inviter_id: Uuid, email: &str, created_at: i64) -> Invite {
    Invite {
        id: Uuid::new_v4(),
        resource_id: resource.id,
        inviter_id,
        email: email.into(),
        role: Role::Member,
        created_at,
        expires_at: created_at + 1_000,
    }
}

#[tokio::test]
async fn invites_follow_the_store_rules() {
    let stores = stores().await;
    for (name, store) in stores.iter() {
        let alice = account("alice@example.com");
        let bob = account("bob@example.com");
        store.insert_account(&alice).await.unwrap();
        store.insert_account(&bob).await.unwrap();
        let laptop = resource(alice.id, "laptop", 'a', 1_000);
        let desk = resource(alice.id, "desk", 'b', 1_000);
        for resource in [&laptop, &desk] {
            let owner = access(resource, alice.id, Role::Owner);
            store.insert_resource(resource, &owner).await.unwrap();
        }

        let to_bob = invite(&laptop, alice.id, "bob@example.com", 2_000);
        let to_carol = invite(&desk, alice.id, "carol@example.com", 1_000);
        store.insert_invite(&to_bob).await.unwrap();
        store.insert_invite(&to_carol).await.unwrap();
        assert_eq!(store.invite(to_bob.id).await.unwrap(), Some(to_bob.clone()), "{name}");
        assert_eq!(
            store.invites_from(alice.id).await.unwrap(),
            vec![to_carol.clone(), to_bob.clone()],
            "{name}: oldest first"
        );
        assert_eq!(
            store.invites_to("carol@example.com").await.unwrap(),
            vec![to_carol.clone()],
            "{name}: before sign-up"
        );
        assert_eq!(
            store
                .insert_invite(&invite(&laptop, alice.id, "bob@example.com", 3_000))
                .await,
            Err(StoreError::Conflict),
            "{name}: one per email and resource"
        );
        let orphan = Resource {
            id: Uuid::new_v4(),
            ..laptop.clone()
        };
        assert_eq!(
            store
                .insert_invite(&invite(&orphan, alice.id, "dan@example.com", 3_000))
                .await,
            Err(StoreError::NotFound),
            "{name}"
        );

        let granted = access(&laptop, bob.id, Role::Member);
        store.accept_invite(to_bob.id, &granted).await.unwrap();
        assert_eq!(store.invite(to_bob.id).await.unwrap(), None, "{name}");
        assert_eq!(
            store.access(laptop.id, bob.id).await.unwrap(),
            Some(granted.clone()),
            "{name}"
        );
        assert_eq!(
            store.accept_invite(to_bob.id, &granted).await,
            Err(StoreError::NotFound),
            "{name}: accepted once"
        );

        store.delete_invite(to_carol.id).await.unwrap();
        assert_eq!(
            store.delete_invite(to_carol.id).await,
            Err(StoreError::NotFound),
            "{name}"
        );

        store.insert_invite(&to_carol).await.unwrap();
        store.delete_resource(desk.id).await.unwrap();
        assert_eq!(
            store.invite(to_carol.id).await.unwrap(),
            None,
            "{name}: go with the resource"
        );
        let to_dan = invite(&laptop, alice.id, "dan@example.com", 4_000);
        store.insert_invite(&to_dan).await.unwrap();
        store.delete_account(alice.id).await.unwrap();
        assert_eq!(
            store.invite(to_dan.id).await.unwrap(),
            None,
            "{name}: and with the inviter"
        );
    }
    stores.finish().await;
}
