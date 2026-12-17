# Authentication

A client logs in when it connects to a realm. The router checks who it is, then gives it a
role, and the role decides what it may do.

## Choose a method

| Method | The client has | The router stores | Use it for |
| --- | --- | --- | --- |
| [Ticket](ticket.md) | A secret, which it sends to the router | The same secret | Simple setups, over TLS only |
| [Challenge Response](wampcra.md) | A secret, which it never sends | The same secret | Passwords |
| [Cryptosign](cryptosign.md) | A private key, which it never sends | Only the public key | Services and devices |

If you aren't sure, use cryptosign. A copy of the router's config doesn't let anyone log in,
because it holds no secrets.

Use TLS (`wss://`) on any network you don't control, whichever method you choose. Without it,
others can read your messages.

## Anonymous login

The config that `xconn init` creates also lets clients in without credentials. The other
examples in these docs rely on that. This line turns it on:

```yaml
realms:
  realm1:
    anonymous_role: anonymous
```

Remove `anonymous_role` to refuse anonymous clients. The configs on the next pages leave it
out.

## Roles and users

Each user in the router config has an `authid`, which is its user name, and a `role`. A role
lists what its users may do. This one can call procedures and subscribe to topics that start
with `com.example.`, but can't register or publish:

```yaml
roles:
  reader:
    - uri: com.example.
      allow: [call, subscribe]
```

In these examples, `uri: ''` matches everything.
