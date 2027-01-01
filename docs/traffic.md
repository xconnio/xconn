# Measure traffic

Count how many bytes each user and realm moves through a router, for example to
see who uses a shared router the most before you set [transfer quotas](router-settings.md#transfer-quotas).

Accounting is off by default and available in the Rust API. Turn it on when you
create the router, and take a snapshot whenever you need the numbers:

```rust
use xconn::router::{RealmConfig, Router};

let router = Router::new().with_traffic_accounting();
router.add_realm("realm1", RealmConfig::default())?;

// Later, while the router is running:
if let Some(traffic) = router.traffic() {
    println!("router: {:?}", traffic.total.charged);
    for (user, traffic) in &traffic.users {
        println!("{user:?}: {:?}", traffic.charged);
    }
}
```

`received` is what clients sent to the router, and `sent` is what the router
sent to them. Both are in bytes and grow until the router stops. A snapshot also
has the traffic of each realm, in `realms`.

## What counts

The size of a message is its length in the client's own
[serializer](serializers.md). WebSocket, TLS and other transport overhead is
not included. [Byte streams](byte-streams.md) count with the length of their
data. All traffic is one of four kinds:

| Kind | Traffic |
| --- | --- |
| `charged` | Calls, their replies and their byte streams on the caller's connection, publications, and each event on its subscriber's connection. |
| `backend` | The same calls, replies and streams on the callee's connection. |
| `signaling` | Like `charged`, for procedures and topics that start with `io.xconn.peer.`. They set up [direct connections](direct-edge-connections.md). Streams of such calls are `charged`. |
| `control` | Everything else, such as subscriptions, registrations, acknowledgements and messages the router could not read. |

So a user is charged for what crosses their own connection. If Alice calls a
procedure with a 1 MB argument and gets 2 MB back, Alice is charged 1 MB received
and 2 MB sent. The callee's connection carries the same data, which counts as
`backend` for the callee. If Alice publishes 1 KB to ten subscribers, Alice is
charged for one publication and each subscriber for one event.

A message counts as received even if the router refuses it. It counts as sent
once it has been written to the connection. If a write fails, none of the
messages written together with it count.

A byte stream is charged to the caller in both directions, whether it was passed
as an argument or returned as a result. If Alice uploads 10 MB to a machine
through the router, Alice is charged 10 MB received, and the machine's
connection counts 10 MB sent as `backend`. The router counts a stream while it is
running, so a stream that is cut off counts for what had passed by then.

These are not counted:

- messages exchanged while a client logs in
- direct connections, which do not pass through the router
- sessions in the router's own process
- links between [cluster](cluster.md) routers, where each router counts only its
  own clients

## Who is charged

| User in the snapshot | Sessions |
| --- | --- |
| `Account` | Sessions whose authenticator named an account, added up across all realms. |
| `Authid` | Other sessions, by realm and `authid`. The same `authid` in two realms is two users. |
| `Anonymous` | All anonymous sessions of a realm together. |

Name the account in your authenticator. Use an ID that never changes or passes
to another person, rather than an email address:

```rust
let mut response = AuthResponse::new("alice", "user");
response.account = Some("3f0c9a52".into());
```

Clients neither see the account nor can set it themselves.

## Limitations

- Numbers are kept in memory and start at zero when the router restarts.
- The router tracks up to 65,536 users and 65,536 realms, and never forgets one.
  Later ones are added up in `other_users` and `other_realms`.
- There is no YAML setting or management procedure for this yet.
