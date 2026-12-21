# Core concepts

Imagine a thermostat and a dashboard. The dashboard can ask the thermostat to
change its target temperature. The thermostat can also tell every open dashboard
when the room temperature changes.

## Connections and realms

Both programs are **clients**. Each connects to a **router**, which forwards
calls and events. XConn uses the Web Application Messaging Protocol (WAMP)
to exchange these messages.

A client joins a **realm**, a namespace for procedures and topics. The connection
to that realm is a **session**. The thermostat and dashboard must join the same
realm to reach each other. The [quickstart](router.md) uses `realm1`.

A [transport](transports/README.md) carries messages between client and router.
A [serializer](serializers.md) encodes each message. Start with WebSocket and
the default MessagePack serializer. Clients can use different languages,
transports and serializers in the same realm.

## Call a procedure

A **procedure** is a function that another client can call by name. The thermostat
**registers** `home.set_target` with the router. The dashboard calls it with a
temperature. The thermostat returns the accepted setting or an error.

```mermaid
sequenceDiagram
    participant Dashboard
    participant Router
    participant Thermostat
    Dashboard->>Router: Call home.set_target(21)
    Router->>Thermostat: Set target to 21 °C
    Thermostat-->>Router: Accepted 21 °C
    Router-->>Dashboard: Return 21 °C
```

Use a [remote procedure call (RPC)](rpc.md) when you need a reply.

## Publish an event

A **topic** is a name for a stream of events. Each dashboard **subscribes** to
`home.temperature`. When the thermostat **publishes** a reading, the router
forwards it to the subscribers.

```mermaid
flowchart LR
    T[Thermostat] -->|Publish 20 °C| R[Router]
    R -->|20 °C| A[Dashboard A]
    R -->|20 °C| B[Dashboard B]
```

Use [Pub/Sub](pubsub.md) for notifications. To let a dashboard retrieve readings
it missed while offline, configure [event history](event-history.md).
