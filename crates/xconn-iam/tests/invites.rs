mod support;

use async_trait::async_trait;
use std::sync::{Arc, Mutex, atomic::Ordering};
use support::{Harness, PASSWORD};
use xconn_iam::{
    Events, Message,
    error::{
        INVALID_ARGUMENT, INVITATION_ALREADY_SENT, INVITATION_EXPIRED, INVITATION_NOT_FOUND, NOTIFICATION_FAILED,
        USER_ALREADY_MEMBER, USER_NOT_AUTHORIZED,
    },
    model::{Account, Resource, Role},
};

const ALICE: &str = "alice@example.com";
const BOB: &str = "bob@example.com";
const DAVE: &str = "dave@example.com";

async fn verified(h: &Harness, email: &str) {
    h.iam
        .create_account(email, "User", Some(PASSWORD.into()))
        .await
        .unwrap();
    h.iam.verify_account(email, &h.outbox.code(email), None).await.unwrap();
}

async fn laptop(h: &Harness) -> Resource {
    verified(h, ALICE).await;
    verified(h, BOB).await;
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
    async fn access_changed(&self, _resource: &Resource, account: &Account, role: Option<Role>) {
        let role = role.map_or("none", Role::as_str);
        self.0.lock().unwrap().push(format!("{} {role}", account.email));
    }
}

#[tokio::test]
async fn an_invite_waits_for_sign_up() {
    let mut h = Harness::new();
    let events = Arc::new(Recorded::default());
    h.with_events(events.clone());
    let laptop = laptop(&h).await;

    let invite = h
        .iam
        .invite(ALICE, laptop.id, "Dave@Example.com", Role::Admin, None)
        .await
        .unwrap();
    assert_eq!(invite.expires_at - invite.created_at, 72 * 3_600_000);
    assert_eq!(
        h.outbox.last(),
        Some(Message::Invite {
            to: DAVE.into(),
            inviter: ALICE.into(),
            resource: "laptop".into(),
            role: Role::Admin,
        })
    );
    let sent = h.iam.invites_sent(ALICE).await.unwrap();
    assert_eq!(sent[0].0, invite);

    verified(&h, DAVE).await;
    let received = h.iam.invites_received(DAVE).await.unwrap();
    assert_eq!((&received[0].0, received[0].2.email.as_str()), (&invite, ALICE));
    let access = h.iam.respond_invite(DAVE, invite.id, true).await.unwrap().unwrap();
    assert_eq!(access.role, Role::Admin);
    assert_eq!(*events.0.lock().unwrap(), ["dave@example.com admin"]);
    assert!(h.iam.invites_received(DAVE).await.unwrap().is_empty());
}

#[tokio::test]
async fn only_owners_and_admins_invite_people_without_access() {
    let h = Harness::new();
    let laptop = laptop(&h).await;
    assert_eq!(
        uri(h.iam.invite(ALICE, laptop.id, DAVE, Role::Owner, None).await),
        INVALID_ARGUMENT
    );
    assert_eq!(
        uri(h.iam.invite(ALICE, laptop.id, DAVE, Role::Member, Some(0)).await),
        INVALID_ARGUMENT
    );
    assert_eq!(
        uri(h.iam.invite(ALICE, laptop.id, DAVE, Role::Member, Some(169)).await),
        INVALID_ARGUMENT
    );
    assert_eq!(
        uri(h.iam.invite(ALICE, laptop.id, ALICE, Role::Member, None).await),
        USER_ALREADY_MEMBER
    );

    h.iam.set_access(ALICE, laptop.id, BOB, Role::Member).await.unwrap();
    assert_eq!(
        uri(h.iam.invite(BOB, laptop.id, DAVE, Role::Member, None).await),
        USER_NOT_AUTHORIZED
    );
    h.iam.set_access(ALICE, laptop.id, BOB, Role::Admin).await.unwrap();
    assert_eq!(
        uri(h.iam.invite(BOB, laptop.id, DAVE, Role::Admin, None).await),
        USER_NOT_AUTHORIZED
    );
    h.iam.invite(BOB, laptop.id, DAVE, Role::Member, None).await.unwrap();
    assert_eq!(
        uri(h.iam.invite(ALICE, laptop.id, DAVE, Role::Member, None).await),
        INVITATION_ALREADY_SENT
    );
}

#[tokio::test]
async fn an_expired_invite_can_be_sent_again() {
    let h = Harness::new();
    let laptop = laptop(&h).await;
    verified(&h, DAVE).await;
    let old = h
        .iam
        .invite(ALICE, laptop.id, DAVE, Role::Member, Some(1))
        .await
        .unwrap();
    h.advance_secs(3_600);
    assert_eq!(uri(h.iam.respond_invite(DAVE, old.id, true).await), INVITATION_EXPIRED);
    assert!(h.iam.invites_received(DAVE).await.unwrap().is_empty());
    let new = h.iam.invite(ALICE, laptop.id, DAVE, Role::Member, None).await.unwrap();
    assert_eq!(
        uri(h.iam.respond_invite(DAVE, old.id, true).await),
        INVITATION_NOT_FOUND
    );
    h.iam.respond_invite(DAVE, new.id, true).await.unwrap();
}

#[tokio::test]
async fn invites_are_declined_or_cancelled_by_the_right_people() {
    let h = Harness::new();
    let laptop = laptop(&h).await;
    verified(&h, DAVE).await;
    let invite = h.iam.invite(ALICE, laptop.id, DAVE, Role::Member, None).await.unwrap();
    assert_eq!(
        uri(h.iam.respond_invite(BOB, invite.id, true).await),
        INVITATION_NOT_FOUND
    );
    assert_eq!(uri(h.iam.cancel_invite(DAVE, invite.id).await), USER_NOT_AUTHORIZED);
    assert_eq!(h.iam.respond_invite(DAVE, invite.id, false).await.unwrap(), None);
    assert_eq!(
        h.iam.role(&laptop, &h.iam.account(DAVE).await.unwrap()).await.unwrap(),
        None
    );

    let invite = h.iam.invite(ALICE, laptop.id, DAVE, Role::Member, None).await.unwrap();
    h.iam.cancel_invite(ALICE, invite.id).await.unwrap();
    assert_eq!(
        uri(h.iam.respond_invite(DAVE, invite.id, true).await),
        INVITATION_NOT_FOUND
    );
}

#[tokio::test]
async fn an_invite_ends_with_its_inviters_admin_role() {
    let h = Harness::new();
    let laptop = laptop(&h).await;
    verified(&h, DAVE).await;
    h.iam.set_access(ALICE, laptop.id, BOB, Role::Admin).await.unwrap();
    let invite = h.iam.invite(BOB, laptop.id, DAVE, Role::Member, None).await.unwrap();
    h.iam.set_access(ALICE, laptop.id, BOB, Role::Member).await.unwrap();
    assert!(h.iam.invites_sent(BOB).await.unwrap().is_empty());
    assert_eq!(
        uri(h.iam.respond_invite(DAVE, invite.id, true).await),
        INVITATION_NOT_FOUND
    );
}

#[tokio::test]
async fn an_invite_that_cannot_be_emailed_is_not_kept() {
    let h = Harness::new();
    let laptop = laptop(&h).await;
    h.outbox.failing.store(true, Ordering::SeqCst);
    assert_eq!(
        uri(h.iam.invite(ALICE, laptop.id, DAVE, Role::Member, None).await),
        NOTIFICATION_FAILED
    );
    h.outbox.failing.store(false, Ordering::SeqCst);
    assert!(h.iam.invites_sent(ALICE).await.unwrap().is_empty());
    h.iam.invite(ALICE, laptop.id, DAVE, Role::Member, None).await.unwrap();
}

#[tokio::test]
async fn an_invite_never_changes_existing_access() {
    let h = Harness::new();
    let laptop = laptop(&h).await;
    verified(&h, DAVE).await;
    let invite = h.iam.invite(ALICE, laptop.id, DAVE, Role::Member, None).await.unwrap();
    h.iam.set_access(ALICE, laptop.id, DAVE, Role::Admin).await.unwrap();
    h.iam.revoke_access(ALICE, laptop.id, DAVE).await.unwrap();
    assert_eq!(
        uri(h.iam.respond_invite(DAVE, invite.id, true).await),
        INVITATION_NOT_FOUND
    );

    let invite = h.iam.invite(ALICE, laptop.id, BOB, Role::Member, None).await.unwrap();
    h.iam.set_access(ALICE, laptop.id, BOB, Role::Admin).await.unwrap();
    assert_eq!(
        uri(h.iam.respond_invite(BOB, invite.id, true).await),
        INVITATION_NOT_FOUND
    );
    let bob = h.iam.account(BOB).await.unwrap();
    assert_eq!(h.iam.role(&laptop, &bob).await.unwrap(), Some(Role::Admin));
}
