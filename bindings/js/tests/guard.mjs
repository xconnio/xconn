import { check, deferred, rejects } from "./helpers.mjs";

const DENIED = "wamp.error.not_authorized";

/** Exercise subscription guards against the xconn CLI. */
export async function exerciseGuards(api, uri) {
    await exerciseMalformedRequests(api);
    if (!uri) return undefined;
    const sessions = [];
    const connect = async (authid) => {
        const session = await api.connectTicket(uri, "guarded", authid, `${authid}-ticket`);
        sessions.push(session);
        return session;
    };
    const denied = (operation, error = DENIED) =>
        rejects(
            async () => operation(),
            (reason) => reason instanceof api.ApplicationError && reason.message === error,
            error,
        );
    try {
        await exerciseDecisions(connect, denied);
        await exercisePatterns(connect, denied);
        await exerciseFailures(connect, denied);
        await exerciseDisconnect(connect, denied);
    } finally {
        await Promise.all(sessions.map((session) => session.close()));
    }
    return true;
}

const ignore = () => {};

async function exerciseDecisions(connect, denied) {
    const [backend, alice, bob] = await Promise.all(["backend", "alice", "bob"].map(connect));
    await denied(() => alice.subscribe("orders.42", ignore));

    const requests = [];
    const guard = await backend
        .guardSubscription("orders.", async (request) => {
            requests.push(request);
            return request.authid === "alice";
        })
        .prefix();
    const received = [];
    let event = deferred();
    await alice.subscribe("orders.42", () => {
        received.push("alice");
        event.resolve();
    });
    await denied(() => bob.subscribe("orders.42", () => received.push("bob")));
    const expected = [alice, bob].map((session) => ({
        topic: "orders.42",
        sessionID: session.details.sessionID,
        authid: session.details.authid,
        authrole: "customer",
    }));
    check(JSON.stringify(requests) === JSON.stringify(expected), `guard got ${JSON.stringify(requests)}`);

    // Removing the guard denies new subscriptions and keeps approved ones.
    await guard.remove();
    await denied(() => alice.subscribe("orders.43", ignore));
    check(requests.length === 2, "a removed guard was asked");
    for (let i = 0; i < 2; i++) {
        await backend.publish("orders.42").acknowledge();
        await event.promise;
        event = deferred();
    }
    check(received.join() === "alice,alice", `events went to ${received}`);
    await backend.close();
}

async function exercisePatterns(connect, denied) {
    const [backend, alice] = await Promise.all(["backend", "alice"].map(connect));
    await backend.guardSubscription("orders.1", () => true);
    await backend.guardSubscription("orders..status", () => true).wildcard();
    await alice.subscribe("orders.1", ignore);
    await alice.subscribe("orders.2.status", ignore);
    await denied(() => alice.subscribe("orders.1.total", ignore));
    await denied(() => alice.subscribe("orders.2", ignore));

    await denied(() => backend.guardSubscription("orders.", () => true).prefix(), "io.xconn.error.guard_overlap");
    await denied(() => alice.guardSubscription("orders.3", () => true));
    await denied(() => backend.guardSubscription("news", () => true));
    await rejects(
        async () => backend.guardSubscription("orders.3"),
        (error) => error instanceof TypeError,
        "missing guard handler",
    );
    await backend.close();
}

async function exerciseFailures(connect, denied) {
    const [backend, alice] = await Promise.all(["backend", "alice"].map(connect));
    const decisions = {
        throws: () => {
            throw new Error("lookup failed");
        },
        rejects: () => Promise.reject(new Error("lookup failed")),
        hangs: () => new Promise(ignore),
        false: () => false,
        one: () => 1,
        text: () => "yes",
        nothing: ignore,
        true: () => true,
    };
    await backend.guardSubscription("orders.", ({ topic }) => decisions[topic.slice("orders.".length)]()).prefix();
    const { true: _, ...refused } = decisions;
    await Promise.all(Object.keys(refused).map((name) => denied(() => alice.subscribe(`orders.${name}`, ignore))));
    await alice.subscribe("orders.true", ignore);
    await backend.close();
}

async function exerciseDisconnect(connect, denied) {
    const [backend, alice] = await Promise.all(["backend", "alice"].map(connect));
    const deciding = deferred();
    await backend
        .guardSubscription("orders.", ({ topic }) => {
            if (topic !== "orders.slow") return true;
            deciding.resolve();
            return new Promise(ignore);
        })
        .prefix();
    const event = deferred();
    await alice.subscribe("orders.1", event.resolve);
    const pending = denied(() => alice.subscribe("orders.slow", ignore));
    await deciding.promise;
    await backend.close();
    await pending;
    await denied(() => alice.subscribe("orders.2", ignore));

    const replacement = await connect("backend");
    await replacement.publish("orders.1").acknowledge();
    await event.promise;
    await replacement.guardSubscription("orders.", () => true).prefix();
    await alice.subscribe("orders.2", ignore);
}

/** Answer the guard requests of a peer in place of the router, which sends only valid ones. */
async function exerciseMalformedRequests({ BaseSession, JSONSerializer, Session }) {
    const valid = { topic: "orders.1", session: 1, authid: "alice", authrole: "customer" };
    const { topic, authid, authrole } = valid;
    const requests = [
        valid,
        ...Object.entries({
            session: [true, false, "1", [1], 1.5, null, 0, -1, 2 ** 53 + 2],
            topic: [1, true, null, ["orders.1"]],
            authid: [1, true, null, ["alice"]],
            authrole: [1, true, null, ["customer"]],
        }).flatMap(([key, values]) => values.map((value) => ({ ...valid, [key]: value }))),
        { topic, authid, authrole },
        {},
        { ...valid, session: 2 ** 53 },
    ];
    const serializer = new JSONSerializer();
    const messages = [];
    const replies = new Map();
    const answered = deferred();
    let waiting;
    class Base extends BaseSession {
        serializer = () => serializer;
        isConnected = () => true;
        onDisconnect() {}
        async close() {}
        send(payload) {
            const message = JSON.parse(payload);
            if (message[0] === 64) {
                messages.push([65, message[1], 1], ...requests.map((request, id) => [68, id + 1, 1, {}, [], request]));
            } else if (message[0] === 6) {
                messages.push([6, {}, "wamp.close.goodbye_and_out"]);
            } else {
                replies.set(message[0] === 70 ? message[1] : message[2], message);
                if (replies.size === requests.length) answered.resolve();
            }
            waiting?.();
        }
        async receive() {
            if (!messages.length) await new Promise((resolve) => (waiting = resolve));
            return JSON.stringify(messages.shift());
        }
    }
    const session = new Session(new Base());
    const asked = [];
    try {
        await session.guardSubscription("orders.", (request) => asked.push(request) > 0).prefix();
        await answered.promise;
    } finally {
        await session.close();
        serializer.free();
    }
    check(
        JSON.stringify(asked) ===
            JSON.stringify([1, 2 ** 53].map((sessionID) => ({ topic, sessionID, authid, authrole }))),
        `guard was asked about ${JSON.stringify(asked)}`,
    );
    requests.forEach((request, index) => {
        const [code, , , args] = replies.get(index + 1);
        const approved = code === 70 && args?.[0] === true;
        check(
            approved === (index === 0 || index === requests.length - 1),
            `wrong decision for ${JSON.stringify(request)}`,
        );
    });
}
