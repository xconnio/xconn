# xconn-iam

Accounts, credentials and resource access, served as WAMP procedures.

```rust
let iam = Arc::new(Iam::new(Arc::new(MemoryStore::new()), sender, Config::default()));
let service = IamService::start(session, iam, None).await?;
```

Procedures are registered under `io.xconn.iam`; pass another root only to run
more than one service on a realm.

The hosting realm must disclose callers. Realm permissions decide who may call what.

## Account procedures

Under `<root>.account`:

| Suffix | Arguments | Result |
| --- | --- | --- |
| `.create` | `email`, `name`, `password`? | account |
| `.verify` | `email`, `code` | account |
| `.otp.resend` | `email` | |
| `.password.forget` | `email` | |
| `.password.reset` | `email`, `password`, `code` | |
| `.get` | caller's account | account |
| `.update` | `name`?, `password`? | account |
| `.delete` | caller's account | |

Arguments are positional in the order shown, or keywords. An account is
`{id, email, name, verified}`. Emails ignore case.

## Storage

Implement `store::AccountStore` to use your own storage. Updates are
compare-and-set on `version`; the service retries ones that lose a race.
`MemoryStore` (feature `memory`, on by default) keeps everything in process.

## Codes

`Sender` delivers verification and reset codes. `OtpPolicy` sets the code
length, lifetime, resend cooldown, sends per window and wrong guesses allowed.
