mod support;

use std::sync::atomic::Ordering;
use support::{Harness, PASSWORD};
use xconn::wampproto::authenticators::wampcra::derive_wamp_cra_key;
use xconn_iam::error;

const EMAIL: &str = "alice@example.com";

#[tokio::test]
async fn sign_up_and_verify() {
    let h = Harness::new();
    let account = h
        .iam
        .create_account(" Alice@Example.com ", "Alice", Some(PASSWORD.into()))
        .await
        .unwrap();
    assert_eq!(account.email, EMAIL);
    assert!(!account.is_verified());

    let password = account.password.unwrap();
    let derived = derive_wamp_cra_key(PASSWORD, &password.salt, password.iterations, 32).unwrap();
    assert_eq!(derived, password.hash);

    let (verified, _) = h.iam.verify_account(EMAIL, &h.outbox.code(EMAIL), None).await.unwrap();
    assert!(verified.is_verified());

    let error = h.iam.verify_account(EMAIL, "000000", None).await.unwrap_err();
    assert_eq!(error.uri, error::USER_ALREADY_VERIFIED);
}

#[tokio::test]
async fn emails_are_unique_ignoring_case() {
    let h = Harness::new();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    let error = h.iam.create_account("ALICE@example.com", "A", None).await.unwrap_err();
    assert_eq!(error.uri, error::USER_EXISTS);
}

#[tokio::test]
async fn weak_passwords_and_bad_input_are_rejected() {
    let h = Harness::new();
    for password in ["Short-1", "nocapital-1", "NoSymbol123"] {
        let error = h
            .iam
            .create_account(EMAIL, "Alice", Some(password.into()))
            .await
            .unwrap_err();
        assert_eq!(error.uri, error::INVALID_ARGUMENT, "{password}");
    }
    for email in ["", "alice", "@example.com", "a@b@c", "a b@c.d"] {
        assert!(h.iam.create_account(email, "Alice", None).await.is_err(), "{email}");
    }
    assert!(h.iam.create_account(EMAIL, "  ", None).await.is_err());
}

#[tokio::test]
async fn sends_are_limited_by_cooldown_and_window() {
    let h = Harness::new();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();

    let error = h.iam.resend_verification(EMAIL).await.unwrap_err();
    assert_eq!(error.uri, error::OTP_COOLDOWN);

    h.advance_secs(60);
    h.iam.resend_verification(EMAIL).await.unwrap();
    h.advance_secs(60);
    h.iam.resend_verification(EMAIL).await.unwrap();
    h.advance_secs(60);
    let error = h.iam.resend_verification(EMAIL).await.unwrap_err();
    assert_eq!(error.uri, error::OTP_LIMIT_EXCEEDED);
    assert_eq!(h.outbox.len(), 3);

    h.advance_secs(60 * 60);
    h.iam.resend_verification(EMAIL).await.unwrap();
}

#[tokio::test]
async fn wrong_guesses_lock_the_code() {
    let h = Harness::new();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    let code = h.outbox.code(EMAIL);
    let wrong = if code == "000000" { "111111" } else { "000000" };

    for _ in 0..5 {
        let error = h.iam.verify_account(EMAIL, wrong, None).await.unwrap_err();
        assert_eq!(error.uri, error::OTP_INVALID);
    }
    let error = h.iam.verify_account(EMAIL, &code, None).await.unwrap_err();
    assert_eq!(error.uri, error::OTP_TOO_MANY_ATTEMPTS);

    h.advance_secs(60);
    h.iam.resend_verification(EMAIL).await.unwrap();
    h.iam.verify_account(EMAIL, &h.outbox.code(EMAIL), None).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_wrong_guesses_are_all_counted() {
    let h = Harness::new();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    let wrong = if h.outbox.code(EMAIL) == "000000" {
        "111111"
    } else {
        "000000"
    };

    let guesses = (0..20).map(|_| {
        let iam = h.iam.clone();
        tokio::spawn(async move { iam.verify_account(EMAIL, wrong, None).await.unwrap_err().uri })
    });
    let mut invalid = 0;
    for guess in guesses {
        if guess.await.unwrap() == error::OTP_INVALID {
            invalid += 1;
        }
    }
    assert_eq!(invalid, 5);
}

#[tokio::test]
async fn codes_expire_and_are_single_use_per_purpose() {
    let h = Harness::new();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    let code = h.outbox.code(EMAIL);

    let error = h.iam.reset_password(EMAIL, &code, PASSWORD.into()).await.unwrap_err();
    assert_eq!(
        error.uri,
        error::OTP_INVALID,
        "a verification code can't reset the password"
    );

    h.advance_secs(5 * 60 + 1);
    let error = h.iam.verify_account(EMAIL, &code, None).await.unwrap_err();
    assert_eq!(error.uri, error::OTP_INVALID);
}

#[tokio::test]
async fn password_reset_sets_the_password_and_verifies() {
    let h = Harness::new();
    h.iam.forgot_password("nobody@example.com").await.unwrap();
    assert_eq!(h.outbox.len(), 0);

    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    h.advance_secs(60);
    h.iam.forgot_password(EMAIL).await.unwrap();
    let code = h.outbox.code(EMAIL);

    let account = h.iam.reset_password(EMAIL, &code, "New-pass12".into()).await.unwrap();
    assert!(account.is_verified());
    let password = account.password.unwrap();
    let derived = derive_wamp_cra_key("New-pass12", &password.salt, password.iterations, 32).unwrap();
    assert_eq!(derived, password.hash);

    let error = h
        .iam
        .reset_password(EMAIL, &code, "Other-pass1".into())
        .await
        .unwrap_err();
    assert_eq!(error.uri, error::OTP_INVALID, "a used code is consumed");
}

#[tokio::test]
async fn update_and_delete() {
    let h = Harness::new();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();

    let error = h.iam.update_account(EMAIL, None, None).await.unwrap_err();
    assert_eq!(error.uri, error::INVALID_ARGUMENT);

    let account = h.iam.update_account(EMAIL, Some("Alice B"), None).await.unwrap();
    assert_eq!(account.name, "Alice B");
    assert_eq!(h.iam.account(EMAIL).await.unwrap(), account);

    h.iam.delete_account(EMAIL).await.unwrap();
    let error = h.iam.account(EMAIL).await.unwrap_err();
    assert_eq!(error.uri, error::USER_NOT_FOUND);
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
}

#[tokio::test]
async fn a_reset_request_leaves_the_verification_code_alone() {
    let h = Harness::new();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    let verification = h.outbox.code(EMAIL);

    h.iam.forgot_password(EMAIL).await.unwrap();
    for _ in 0..2 {
        h.advance_secs(60);
        h.iam.forgot_password(EMAIL).await.unwrap();
    }
    h.advance_secs(60);
    let error = h.iam.forgot_password(EMAIL).await.unwrap_err();
    assert_eq!(error.uri, error::OTP_LIMIT_EXCEEDED);

    h.iam.verify_account(EMAIL, &verification, None).await.unwrap();
}

#[tokio::test]
async fn a_used_code_does_not_reset_the_send_limit() {
    let h = Harness::new();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    for _ in 0..3 {
        h.advance_secs(60);
        h.iam.forgot_password(EMAIL).await.unwrap();
        let code = h.outbox.code(EMAIL);
        h.iam.reset_password(EMAIL, &code, PASSWORD.into()).await.unwrap();
    }
    h.advance_secs(60);
    let error = h.iam.forgot_password(EMAIL).await.unwrap_err();
    assert_eq!(error.uri, error::OTP_LIMIT_EXCEEDED);
}

#[tokio::test]
async fn sign_up_is_undone_when_the_code_cannot_be_sent() {
    let h = Harness::new();
    h.outbox.failing.store(true, Ordering::SeqCst);
    let error = h.iam.create_account(EMAIL, "Alice", None).await.unwrap_err();
    assert_eq!(error.uri, error::NOTIFICATION_FAILED);

    h.outbox.failing.store(false, Ordering::SeqCst);
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
}

#[tokio::test]
async fn fixed_codes_are_not_sent_and_only_limit_guesses() {
    let mut h = Harness::new();
    let iam = std::sync::Arc::get_mut(&mut h.iam).unwrap();
    assert_eq!(
        iam.set_fixed_code("invalid", "407887"),
        Err("Invalid review email address")
    );
    assert_eq!(iam.set_fixed_code(EMAIL, "12345a"), Err("Invalid review code"));
    assert_eq!(iam.set_fixed_code(EMAIL, "12345"), Err("Invalid review code"));
    iam.set_fixed_code(" Alice@Example.com ", "407887").unwrap();
    let key = "a".repeat(64);

    h.iam
        .create_account(EMAIL, "Alice", Some(PASSWORD.into()))
        .await
        .unwrap();
    let error = h.iam.verify_account(EMAIL, "000000", None).await.unwrap_err();
    assert_eq!(error.uri, error::OTP_INVALID);
    h.iam.verify_account(EMAIL, "407887", None).await.unwrap();

    for _ in 0..5 {
        h.iam.request_login(EMAIL).await.unwrap();
    }
    h.iam.verify_login(EMAIL, "407887", &key).await.unwrap();

    // New requests don't buy more guesses until the window ends.
    let key = "b".repeat(64);
    for _ in 0..5 {
        h.iam.request_login(EMAIL).await.unwrap();
        let error = h.iam.verify_login(EMAIL, "000000", &key).await.unwrap_err();
        assert_eq!(error.uri, error::OTP_INVALID);
    }
    let error = h.iam.request_login(EMAIL).await.unwrap_err();
    assert_eq!(error.uri, error::OTP_LIMIT_EXCEEDED);
    let error = h.iam.verify_login(EMAIL, "407887", &key).await.unwrap_err();
    assert_eq!(error.uri, error::OTP_TOO_MANY_ATTEMPTS);
    h.advance_secs(60 * 60);
    h.iam.request_login(EMAIL).await.unwrap();
    h.iam.verify_login(EMAIL, "407887", &key).await.unwrap();
    assert_eq!(h.outbox.len(), 0);

    h.iam.create_account("bob@example.com", "Bob", None).await.unwrap();
    assert_ne!(h.outbox.code("bob@example.com"), "");
}

#[tokio::test]
async fn expired_and_used_codes_do_not_count_as_wrong_guesses() {
    let mut h = Harness::new();
    let iam = std::sync::Arc::get_mut(&mut h.iam).unwrap();
    iam.set_fixed_code(EMAIL, "407887").unwrap();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();

    h.advance_secs(5 * 60 + 1);
    for _ in 0..6 {
        let error = h.iam.verify_account(EMAIL, "407887", None).await.unwrap_err();
        assert_eq!(error.uri, error::OTP_INVALID, "expired");
    }
    h.iam.resend_verification(EMAIL).await.unwrap();
    h.iam.verify_account(EMAIL, "407887", None).await.unwrap();

    let key = "a".repeat(64);
    h.iam.request_login(EMAIL).await.unwrap();
    h.iam.verify_login(EMAIL, "407887", &key).await.unwrap();
    let key = "b".repeat(64);
    for _ in 0..6 {
        let error = h.iam.verify_login(EMAIL, "407887", &key).await.unwrap_err();
        assert_eq!(error.uri, error::OTP_INVALID, "used");
    }
    h.iam.request_login(EMAIL).await.unwrap();
    h.iam.verify_login(EMAIL, "407887", &key).await.unwrap();
}

#[tokio::test]
async fn fixed_codes_do_not_use_up_the_normal_send_limits() {
    let mut h = Harness::new();
    let iam = std::sync::Arc::get_mut(&mut h.iam).unwrap();
    iam.set_fixed_code(EMAIL, "407887").unwrap();
    h.iam.create_account(EMAIL, "Alice", None).await.unwrap();
    for _ in 0..3 {
        h.iam.resend_verification(EMAIL).await.unwrap();
    }

    // Back to normal delivery for this account.
    let iam = std::sync::Arc::get_mut(&mut h.iam).unwrap();
    iam.set_fixed_code("other@example.com", "407887").unwrap();
    h.iam.resend_verification(EMAIL).await.unwrap();
    h.iam.verify_account(EMAIL, &h.outbox.code(EMAIL), None).await.unwrap();
}
