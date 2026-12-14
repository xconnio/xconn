# xconn-iam

Manage accounts, credentials and access to resources through WAMP procedures.

```rust
let iam = Arc::new(Iam::new(Arc::new(MemoryStore::new()), sender, Config::default()));
let roles = Roles {
    account: "user".into(),
    password: Some("password".into()),
    service: None,
    key_roles: Vec::new(),
    resource_key_roles: Vec::new(),
};

let service = IamService::start(session, iam, None, Some(roles)).await?;
```

Procedures are registered under `io.xconn.iam`; pass another root only to run
more than one service on a realm.

Enable caller disclosure on the hosting realm. Realm permissions control which
procedures each caller can use. Configure `roles` to require the account role
for account operations. A matching email address alone grants no access.

The password role permits only `account.login` and `account.login.verify`.
After signing in with a password, the caller must enter an emailed code to
obtain a key. Only the service role can call `principal.grant` to issue a key
without a code after independently verifying the account.

## Procedures

Arguments are positional in the order shown, or keywords. "Caller" means the
account whose email is the caller's authid.

| Procedure | Arguments | Result |
| --- | --- | --- |
| `account.create` | `email`, `name`, `password`? | account |
| `account.verify` | `email`, `code`, `public_key`? | `{account, principal?}` |
| `account.otp.resend` | `email` | |
| `account.password.forget` | `email` | |
| `account.password.reset` | `email`, `password`, `code` | |
| `account.login` | `email` (the caller) | |
| `account.login.verify` | `email` (the caller), `code`, `public_key` | principal |
| `account.get` | `email`? | caller's account |
| `account.update` | `name`?, `password`? | caller's account |
| `account.delete` | | |
| `principal.add` | `code`, `public_key`, `device_id`?, `name`? | principal |
| `principal.list` | `email`? | caller's principals |
| `principal.rotate` | `old_public_key`, `new_public_key` | principal |
| `principal.delete` | `public_key` or `device_id` | |
| `principal.grant` | `email`, `public_key`, `name`?, `role`? | principal (service) |
| `principal.lookup` | `public_key` | principal, with `account` (service) |
| `resource.create` | `name`, `authid`, `public_key` | resource |
| `resource.list` | `email`? | caller's resources, with `role` |
| `resource.update` | `id`, `name`?, `public_key`? | resource (owner) |
| `resource.delete` | `id` | (owner) |
| `resource.lookup` | `id` or `authid` | resource (service) |
| `resource.access.get` | `resource_id`, `email`? | caller's access |
| `resource.access.list` | `resource_id` | access, with `email` (owner, admin) |
| `resource.access.set` | `resource_id`, `email`, `role` | access (owner) |
| `resource.access.revoke` | `resource_id`, `email` | (owner, or the account itself) |
| `resource.invite.create` | `resource_id`, `email`, `role`, `expires_in_hours`? | invite (owner, admin) |
| `resource.invite.received` | | invites to the caller |
| `resource.invite.sent` | | invites from the caller |
| `resource.invite.cancel` | `id` | (inviter) |
| `resource.invite.respond` | `id`, `accept` | access, if accepted |

- (service): only the `Roles::service` role may call it. With `email`, a
  service reads that account instead of its own; other callers can't.
- An account is `{id, email, name, verified}`. Emails ignore case.
- A principal is `{id, public_key, device_id, name, role, created_at,
  issued_at, expires_at}`, times in Unix milliseconds. A device is a principal
  with a `device_id`.
- A key granted with a `role` (one of `Roles::key_roles`) signs in with that
  role instead of the account's, for a site that needs only part of the
  account. It may read who it is (`account.get`), and rotate and remove itself,
  but not list the account's keys (`principal.list`) or read its access
  (`resource.access.get`), nor change anything. Only one of
  `Roles::resource_key_roles`, let into resources, may list them
  (`resource.list`); the realm's permissions for the role say which of those, and what
  else, it may call. It stops signing in if its role leaves
  `key_roles`. `Iam::access_keys` leaves it out unless its role is one the
  caller lets into resources.
- Keys from `verify` and `login.verify` expire after `IssuedKeys::ttl` (30
  days). Rotation renews them up to `IssuedKeys::max_lifetime` (90 days) from
  first issue; after that, or once expired, the device signs in with a code.
- Keys from `principal.add` never expire, so it needs a login code from
  `account.login`.
- A password reset removes all of the account's keys.
- A cryptosign authenticator must accept only what `Iam::principal_for_login`
  returns: an unexpired key of a verified account.
- Only a session signed in with a key can rotate it: cryptosign callers'
  keys are disclosed to the service as `caller_pubkey`. Rotating keeps the
  device ID and name.
- Public keys are unique; device IDs are unique within an account. An expired
  key is removed when its public key is issued again.
- A resource is something accounts get access to, such as a machine:
  `{id, name, authid, public_key, realm, owner_id, created_at}`. The resource
  itself connects with `authid` and `public_key`; `realm` is a new UUID.
- Access is a role on a resource: `owner` (its creator), `admin` or `member`.
  Admins see who has access; only the owner changes it. A resource the caller
  has no access to is reported as not found.
- An invite offers admin or member to an email, which needn't have an account
  yet: `{id, resource_id, email, role, created_at, expires_at}`, plus
  `resource_name` and the inviter's `inviter_email` and `inviter_name` when
  listed. Admins invite members; only the owner invites admins. It expires
  after 72 hours by default (at most 168), and stops working if the inviter can
  no longer give that role or the email's account already has access.

## Events

`Iam::with_events` reports changes to an `Events` implementation.
`EventPublisher` publishes them:

| Topic | Arguments |
| --- | --- |
| `<root>.principal.on_add` | email, principal |
| `<root>.principal.on_remove` | email, principal |
| `<root>.account.on_delete` | account, principals |
| `<root>.resource.on_delete` | `{id, authid}` |

A service that keeps its own records about accounts or resources removes them
on these events.

## Storage

| Store | Feature | |
| --- | --- | --- |
| `MemoryStore` | `memory` (default) | in process, lost on exit |
| `SqliteStore::connect("sqlite:///var/lib/xconn/iam.db")` | `sqlite` | |
| `PgStore::connect(url, None)` | `postgres` | tables in schema `iam` |

The SQL stores create their tables and apply new migrations when they connect.
To use your own storage, implement `store::AccountStore`,
`store::PrincipalStore`, `store::ResourceStore` and `store::InviteStore`. Updates are compare-and-set on `version`, and the
service retries ones that lose a race. `tests/stores.rs` checks the rules
every store must follow.

## Codes

`Sender` delivers verification, login and reset codes, and invites;
`ProcedureSender` calls a WAMP procedure with `[to, code, purpose]`, or
`[to, null, "invite"]` with keywords `inviter`, `resource` and `role`. `OtpPolicy` sets the
code length, lifetime, resend cooldown, sends per window and wrong guesses
allowed.
