import { check, rejects } from "./helpers.mjs";

/** `xconn://` URLs in Node, which has no WebTransport, and with stand-ins for it. */
export async function exerciseXConnURL(api, uri) {
    const address = new URL(uri).host;
    const transportPool = new api.TransportPool();
    const plain = await Promise.all([1, 2].map(() => api.connect(uri, "realm", { transportPool })));
    check(
        plain.every((s) => s.transport === "websocket") && plain[0].details.sessionID !== plain[1].details.sessionID,
        "plain WebSocket reused",
    );
    await transportPool.close();
    await Promise.all(plain.map((s) => s.close()));
    const roundTrip = async (session, procedure) => {
        check(session.transport === "websocket", "expected WebSocket fallback");
        await session.register(procedure, (inv) => new api.Result(inv.args)).send();
        check((await session.call(procedure).arg(1).send()).args[0] === 1, `${procedure} round trip failed`);
    };

    let session = await api.connect(`xconn://${address}`, "realm");
    await roundTrip(session, "xconn.url.websocket");
    await rejects(
        () => session.offerStream(),
        (error) => error.message.includes("need WebTransport, Yamux or WebRTC"),
        "a WebSocket session offered an RPC stream",
    );
    await session.close();

    session = await api.connect(address, "realm");
    await roundTrip(session, "xconn.url.bare");
    await session.close();
    await rejects(
        () => api.connect("::1:8080", "realm"),
        (error) => error.message.includes("in brackets"),
        "an IPv6 address without brackets was accepted",
    );

    const original = globalThis.WebTransport;
    const originalFetch = globalThis.fetch;
    // A loopback client fetches the certificate hash first. Node's fetch keeps the connection
    // alive and its WebSocket can reuse it, which a router that serves one request per
    // connection never answers. The stubs below ignore the hash anyway.
    globalThis.fetch = async () => {
        throw new TypeError("fetch is stubbed");
    };
    try {
        // A WebTransport that never answers, as on a network that drops UDP.
        let closed = 0;
        globalThis.WebTransport = class {
            ready = new Promise(() => {});
            closed = new Promise(() => {});
            close() {
                closed++;
            }
        };
        let started = Date.now();
        session = await api.connect(`xconn://${address}`, "realm");
        const elapsed = Date.now() - started;
        check(elapsed >= 250 && elapsed < 2000, `WebSocket did not start after the fallback delay: ${elapsed} ms`);
        check(closed === 1, "the WebTransport attempt was not closed");
        await roundTrip(session, "xconn.url.fallback");
        await session.close();

        // A WebTransport that fails at once does not delay WebSocket.
        globalThis.WebTransport = class {
            constructor() {
                throw new TypeError("refused");
            }
        };
        started = Date.now();
        session = await api.connect(`xconn://${address}`, "realm");
        check(Date.now() - started < 250, "a failed WebTransport delayed WebSocket");
        await session.close();
    } finally {
        globalThis.WebTransport = original;
        globalThis.fetch = originalFetch;
    }

    await rejects(
        () => api.connect(`xconn://${address}/ws`, "realm"),
        (error) => error.message.includes("has no path"),
        "an xconn:// URL with a path was accepted",
    );
    return "ok";
}
