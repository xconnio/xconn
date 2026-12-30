import { check, rejects } from "./helpers.mjs";

async function until(condition, message) {
    const deadline = Date.now() + 10000;
    while (!condition()) {
        check(Date.now() < deadline, message);
        await new Promise((resolve) => setTimeout(resolve, 10));
    }
}

// Records the procedures a session calls from here on.
function recordCalls(session) {
    const calls = [];
    const call = session.call.bind(session);
    session.call = (procedure) => {
        calls.push(procedure);
        return call(procedure);
    };
    return calls;
}

const path = async (peer) => (await peer.sessionFor("app.path").call("app.path").send()).args[0];

async function exerciseUnadvertised(api, server) {
    const hub = await api.connect(server.ws, "realm");
    const calls = recordCalls(hub);
    const peer = new api.ManagedPeer(hub, { iceServers: [], retryInterval: 10, maxRetryInterval: 20 });
    try {
        await until(() => calls.length > 3, "a realm without an edge was not tried again");
        check(peer.directError, "a realm without an edge reported no error");
        check(
            calls.shift() === "io.xconn.peer.edge.offer" && calls.every((p) => p === "io.xconn.peer.edge.resolve"),
            "a missing edge was offered another connection",
        );
        check(peer.path === "routed", "a realm without an edge is not routed");
        check((await peer.sessionFor("echo").call("echo").arg(1).send()).args[0] === 1, "routed call failed");
    } finally {
        await peer.close();
        check(hub.isConnected(), "closing the peer closed the borrowed hub session");
        await hub.close();
    }
}

async function exerciseFallback(api, server) {
    const hub = await api.connect(server.ws, "edge");
    const observer = await api.connect(server.ws, "edge");
    let attempts = 0;
    const peer = new api.ManagedPeer(hub, {
        iceServers: [],
        retryInterval: 50,
        authenticator: () => {
            attempts++;
            return new api.AnonymousAuthenticator();
        },
        serializer: () => new api.CBORSerializer(),
    });
    const paths = [];
    peer.onPathChange((value) => paths.push(value));
    try {
        check((await path(peer)) === "routed", "calls waited for negotiation");
        const events = [];
        await hub.subscribe("app.event", (event) => void events.push(event.args[0])).send();
        await until(() => peer.path === "direct", "direct session was not established");
        check(peer.directError === undefined, "a connected peer kept an earlier error");
        check((await path(peer)) === "direct", "new calls did not prefer the direct session");
        for (const procedure of [
            "wamp.session.count",
            "io.xconn.peer.edge.resolve",
            "io.xconn.probe",
            "io.xconn.history",
        ]) {
            check(peer.sessionFor(procedure) === hub, `${procedure} left the hub session`);
        }

        // Both paths can answer app.slow; only the one the call was started on may see it.
        const first = peer.direct;
        let replayed = 0;
        let started = 0;
        await observer.register("app.slow", () => void replayed++).send();
        await first
            .register("app.slow", () => {
                started++;
                return new Promise(() => {});
            })
            .send();
        const interrupted = peer.sessionFor("app.slow").call("app.slow").send();
        void interrupted.catch(() => undefined);
        await until(() => started === 1, "the direct call did not start");

        // ICE reports a stalled path before the session ends, and "connecting" while it restarts:
        // new calls must not wait on it.
        for (const value of ["disconnected", "connecting"]) {
            Object.defineProperty(first.connection.peer, "connectionState", { value, configurable: true });
            check(peer.path === "routed" && (await path(peer)) === "routed", `a ${value} path took new calls`);
        }

        delete first.connection.peer.connectionState;
        check(peer.direct === first, "a recovered path was not used again");

        await first.connection.close();
        check((await path(peer)) === "routed", "calls did not fall back to the hub");
        await rejects(
            () => interrupted,
            () => true,
            "a call outlived its direct session",
        );
        check(replayed === 0, "an interrupted call was replayed on the hub");
        check(hub.isConnected(), "losing the direct session closed the hub session");
        await observer.publish("app.event").arg("after").acknowledge().send();
        await until(() => events.length === 1, "the hub subscription did not survive the fallback");

        await until(() => peer.direct && peer.direct !== first, "direct was not negotiated again");
        check(attempts === 2, "credentials were not requested for each attempt");
        check((await path(peer)) === "direct", "calls did not return to the direct session");
        check(paths.join() === "direct,routed,direct", `unexpected path changes: ${paths}`);

        await hub.close();
        check((await path(peer)) === "direct", "the direct session did not outlive the hub session");
        await peer.direct.connection.close();
        await until(() => paths.at(-1) === "closed", "the peer outlived both sessions");
        await rejects(
            () => path(peer),
            (error) => error instanceof api.ProtocolError,
            "a closed peer selected a session",
        );
    } finally {
        await peer.close();
        await hub.close();
        await observer.close();
    }
}

async function exerciseClose(api, server) {
    const hub = await api.connect(server.ws, "edge");
    const negotiating = new api.ManagedPeer(hub, { iceServers: [] });
    await negotiating.close();
    const peer = new api.ManagedPeer(hub, { iceServers: [] });
    await until(() => peer.direct, "direct session was not established");
    const { direct } = peer;
    const closing = peer.close();
    check(peer.path === "closed" && peer.direct === undefined, "a closing peer still offered sessions");
    await closing;
    check(!direct.isConnected(), "closing the peer left its direct session open");
    check((await hub.call("app.path").send()).args[0] === "routed", "closing the peer closed the hub session");
    await hub.close();
}

async function exerciseSignaling(api, server) {
    const hub = await api.connect(server.ws, "edge");
    const calls = recordCalls(hub);
    const peer = new api.ManagedPeer(hub, { iceServers: [] });
    try {
        await until(() => peer.direct, "direct session was not established");
        check(calls.join() === "io.xconn.peer.edge.offer", `a first attempt took more than an offer: ${calls}`);
    } finally {
        await peer.close();
        await hub.close();
    }

    // An own edge is refused, and from then on only looked up.
    const own = await api.connect(server.ws, "realm");
    const { sessionID } = own.details;
    let offers = 0;
    await own
        .register("io.xconn.peer.edge.offer", (inv) => {
            offers++;
            check(inv.args[1] === sessionID, "the offer did not name its session");
            return new api.Result([null, "webrtc", sessionID, "realm"]);
        })
        .send();
    await own.register("io.xconn.peer.edge.resolve", () => new api.Result(["webrtc", sessionID, "realm"])).send();
    const lookups = recordCalls(own);
    const self = new api.ManagedPeer(own, { iceServers: [], retryInterval: 10, maxRetryInterval: 20 });
    try {
        await until(() => lookups.length > 3, "an own edge was not tried again");
        check(offers === 1, "an own edge was offered another connection");
        check(/belongs to this session/.test(self.directError?.message), `wrong error: ${self.directError}`);
    } finally {
        await self.close();
        await own.close();
    }
}

async function closesPromptly(peer, message) {
    const started = Date.now();
    await peer.close();
    check(Date.now() - started < 5000, message);
}

async function exerciseStalledClose(api, server) {
    const hub = await api.connect(server.ws, "edge");
    let late;
    let attempts = 0;
    const stuck = new api.ManagedPeer(hub, {
        iceServers: [],
        connectTimeout: 50,
        retryInterval: 10,
        authenticator: () => {
            attempts++;
            return new Promise((resolve) => (late ??= resolve));
        },
    });
    await until(() => attempts > 1, "a stuck authenticator prevented another attempt");
    await closesPromptly(stuck, "a stuck authenticator blocked close");
    let freed = false;
    late({ free: () => (freed = true) });
    await until(() => freed, "an authenticator that arrived late was not freed");

    // Nothing answers on a dead path, whether ICE has noticed or not.
    for (const state of ["disconnected", "connected"]) {
        const peer = new api.ManagedPeer(hub, { iceServers: [] });
        await until(() => peer.direct, "direct session was not established");
        const { direct } = peer;
        direct.send = () => undefined;
        Object.defineProperty(direct.connection.peer, "connectionState", { value: state });
        await closesPromptly(peer, `a dead path reported ${state} delayed close`);
        check(!direct.isConnected(), "closing the peer left its dead direct session open");
    }

    const peer = new api.ManagedPeer(hub, { iceServers: [] });
    await until(() => peer.direct, "direct session was not established");
    hub.unsubscribe = () => new Promise(() => {});
    await closesPromptly(peer, "an unanswered unsubscribe blocked close");
    await hub.close();
}

async function exerciseListenerOrder(api, server) {
    const hub = await api.connect(server.ws, "edge");
    const peer = new api.ManagedPeer(hub, { iceServers: [] });
    const paths = [];
    peer.onPathChange((value) => {
        if (value === "routed") {
            void peer.close();
        }
    });
    peer.onPathChange((value) => paths.push(value));
    await until(() => peer.direct, "direct session was not established");
    await peer.direct.connection.close();
    await until(() => paths.includes("closed"), "closing from a listener was not reported");
    await peer.close();
    check(paths.join() === "direct,closed", `a listener was left on a stale path: ${paths}`);
    await hub.close();
}

export async function exerciseManagedPeer(api, server) {
    await exerciseUnadvertised(api, server);
    await exerciseFallback(api, server);
    await exerciseSignaling(api, server);
    await exerciseClose(api, server);
    await exerciseStalledClose(api, server);
    await exerciseListenerOrder(api, server);
    return { routedFirst: true, fallback: true, reconnect: true, noReplay: true };
}
