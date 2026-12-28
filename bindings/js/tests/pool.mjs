import { check, deferred, rejectsWithMessage } from "./helpers.mjs";
import { exerciseRPCStreams } from "./rpc-streams.mjs";

export async function exercisePool(api, url, variant, options = {}) {
    const transportPool = new api.TransportPool(options);
    const sockets = [];
    const config = {
        transportPool,
        webSocketFactory(address, protocols) {
            const socket = new WebSocket(address, protocols);
            sockets.push(socket);
            return socket;
        },
    };
    const client = new api.Client(config);
    const join = () => client.connect(url, "realm");
    await rejectsWithMessage(
        () => api.connect(url, "realm", { ...config, serverCertificateHashes: [] }),
        "serverCertificateHashes",
    );
    const serializer = variant === "json" ? new api.JSONSerializer() : new api.CBORSerializer();
    const [first, second] = await Promise.all([
        api.connect(url, "realm", { ...config, closeTimeout: 0 }),
        api.connect(url, "realm", { ...config, serializer }),
    ]);
    check(first.details.sessionID !== second.details.sessionID, "sessions shared an ID");
    await Promise.all([exerciseRPCStreams(first), exerciseRPCStreams(second)]);
    const authenticator = new api.TicketAuthenticator("nobody", "wrong");
    await rejectsWithMessage(() => api.connect(url, "realm", { ...config, authenticator }), "authentication_failed");
    authenticator.free();
    await second.close();
    serializer.free();
    const retained = [];
    if (first.transport === "yamux") {
        for (let i = 0; i < 70; i++) {
            const session = await join();
            await session.close();
            retained.push(session);
        }
        check(sockets.length === 1, "Yamux redialed");
    }
    const other = await client.connect(url, "edge");
    await transportPool.close();
    await rejectsWithMessage(join, "pool closed");
    await other.close();
    check((await first.call("echo").arg(42).send()).args[0] === 42, "pool close broke session");
    const listener = await api.connect(url, "realm", options);
    const received = deferred();
    await listener.subscribe("pool.sent", (event) => received.resolve(event.args[0])).send();
    const message = "x".repeat(300000);
    await first.publish("pool.sent").args(message).send();
    await first.close();
    check((await received.promise) === message, "lost publication on close");
    await listener.close();
    if (sockets.length)
        check(sockets.length === 1 && sockets[0].readyState >= WebSocket.CLOSING, "last session retained socket");
}

export async function exerciseDial(api, url, abortDial) {
    const transportPool = new api.TransportPool();
    const started = deferred();
    const sockets = [];
    const config = {
        transportPool,
        connectTimeout: 1000,
        webSocketFactory(address, protocols) {
            if (!sockets.length) {
                const socket = Object.assign(new EventTarget(), {
                    readyState: 0,
                    close() {
                        this.readyState = 3;
                    },
                });
                sockets.push(socket);
                started.resolve();
                return socket;
            }
            const socket = new WebSocket(address, protocols);
            sockets.push(socket);
            return socket;
        },
    };
    const join = (extra) => api.connect(url, "realm", { ...config, ...extra });
    const dialer = new AbortController();
    const stalled = rejectsWithMessage(
        () => join({ signal: dialer.signal }),
        abortDial ? "dial cancelled" : "timed out",
    );
    await started.promise;
    const controller = new AbortController();
    const cancelled = rejectsWithMessage(() => join({ signal: controller.signal }), "cancelled");
    const waiting = Promise.all([join(), join(), join()]);
    setTimeout(() => controller.abort(new Error("cancelled")), 20);
    await cancelled;
    if (abortDial) dialer.abort(new Error("dial cancelled"));
    const sessions = await waiting;
    await stalled;
    sessions.push(await join());
    check(sockets.length === 2, "stalled dial replacement was not shared");
    const disconnected = deferred();
    sessions[0].onDisconnect(disconnected.resolve);
    sockets[1].close();
    await disconnected.promise;
    check(transportPool.entries.size === 0, "disconnected Yamux transport still in pool");
    const next = await join();
    check(sockets.length === 3, "disconnect did not redial");
    await next.close();
    await (await join()).close();
    check(sockets.length === 3 && sockets[2].readyState === WebSocket.OPEN, "idle connection was discarded");
    await transportPool.close();
    check(sockets[2].readyState >= WebSocket.CLOSING, "pool retained idle socket");
}

export async function exerciseInterruptedJoin(api, url) {
    for (const abort of [true, false]) {
        const transportPool = new api.TransportPool();
        const sockets = [];
        let paused = false;
        const config = {
            transportPool,
            webSocketFactory(address, protocols) {
                const socket = new WebSocket(address, protocols);
                socket.addEventListener("message", hold);
                sockets.push(socket);
                return socket;
            },
        };
        const join = (extra) => api.connect(url, "realm", { ...config, ...extra });
        const controller = new AbortController();
        // Hold the router's reply until this join has been cancelled.
        const held = [];
        const hold = (event) => {
            if (!paused) return;
            event.stopImmediatePropagation();
            held.push(event.data);
            if (abort) controller.abort(new Error("cancelled"));
        };
        const first = await join();
        paused = true;
        await rejectsWithMessage(
            () => join({ signal: controller.signal, connectTimeout: abort ? 2000 : 100 }),
            abort ? "cancelled" : "timed out",
        );
        paused = false;
        for (const data of held) sockets[0].dispatchEvent(new MessageEvent("message", { data }));
        const second = await join();
        check(sockets.length === 2, "interrupted join reused the connection");
        check((await first.call("echo").arg(42).send()).args[0] === 42, "interrupted join broke sibling");
        await first.close();
        const third = await join();
        check(sockets.length === 2, "old connection evicted its replacement");
        await transportPool.close();
        await Promise.all([second.close(), third.close()]);
    }
}

// A WAMP rejection leaves an idle transport available for the next join.
export async function exercisePoolFailure(api, failure) {
    const original = globalThis.WebTransport;
    const transportPool = new api.TransportPool();
    const connections = [];
    const blocked = deferred();
    let lateStreamClosed = false;
    globalThis.WebTransport = class {
        ready = Promise.resolve();
        incomingBidirectionalStreams = new ReadableStream();
        closed = new Promise((resolve) => (this.close = resolve));
        constructor() {
            connections.push(this);
        }
        async createBidirectionalStream({ waitUntilAvailable = false } = {}) {
            const reused = this.used;
            this.used = true;
            if (reused && failure === "open") throw new Error("open failed");
            const late = reused && failure === "limit" && !this.waited;
            if (late) {
                if (!waitUntilAvailable) throw new Error("no stream available");
                this.waited = true;
                await blocked.promise;
            }
            let writes = 0;
            let reader;
            return {
                readable: new ReadableStream({
                    start(controller) {
                        reader = controller;
                    },
                }),
                writable: new WritableStream({
                    abort() {
                        if (late) lateStreamClosed = true;
                    },
                    write() {
                        writes++;
                        if (reused && failure !== "limit") {
                            if (failure === "reset") throw new Error("stream reset");
                            if (writes === (failure === "hello" ? 2 : 1)) return blocked.promise;
                        }
                        if (writes === 2) {
                            const response =
                                reused && failure === "limit"
                                    ? '[2,42,{"roles":{"dealer":{}}}]'
                                    : '[3,{},"wamp.error.authentication_failed"]';
                            const bytes = new TextEncoder().encode(response);
                            reader.enqueue(Uint8Array.of(0, 0, 0, bytes.length, ...bytes));
                        } else if (writes === 3) {
                            reader.close();
                        }
                    },
                }),
            };
        }
    };
    const serializer = new api.JSONSerializer();
    const join = (connectTimeout = 500) =>
        api.connect("https://router.test", "realm", { transportPool, connectTimeout, serializer });
    try {
        await rejectsWithMessage(join, "authentication_failed");
        if (failure === "disconnect") {
            connections[0].close();
            await new Promise((resolve) => setTimeout(resolve, 0));
            check(transportPool.entries.size === 0, "disconnected transport still in pool");
        } else if (failure === "limit") {
            const start = Date.now();
            await rejectsWithMessage(() => join(2500), "WebTransport connection stream limit reached");
            const elapsed = Date.now() - start;
            check(elapsed >= 900 && elapsed < 2000, "wrong stream wait duration");
            blocked.resolve();
            await new Promise((resolve) => setTimeout(resolve, 0));
            check(lateStreamClosed, "abandoned WebTransport stream was not closed");
        } else if (failure === "open") {
            await rejectsWithMessage(join, "open failed");
        } else if (failure === "reset") {
            await rejectsWithMessage(join, "stream reset");
        } else {
            let expired = false;
            const timer = setTimeout(() => {
                expired = true;
                blocked.resolve();
            }, 300);
            try {
                await rejectsWithMessage(() => join(30), "timed out");
                check(!expired, "connect waited for blocked write");
            } finally {
                clearTimeout(timer);
            }
        }
        if (failure === "limit") {
            const session = await join();
            await session.close();
            check(connections.length === 1, "stream limit retired a healthy connection");
        } else {
            await rejectsWithMessage(join, "authentication_failed");
            check(connections.length === 2, "failed transport reused");
        }
    } finally {
        blocked.resolve();
        serializer.free();
        await transportPool.close();
        globalThis.WebTransport = original;
    }
}

// Advance just the pool's five-second timers. No caller has a connect deadline.
export async function exercisePoolWaiters(api, mode) {
    const transportPool = new api.TransportPool();
    const controller = new AbortController();
    const sockets = [];
    const timers = [];
    const original = globalThis.setTimeout;
    const tick = () => new Promise((resolve) => setImmediate(resolve));
    const join = () =>
        api.connect("ws://router.test", "realm", {
            transportPool,
            connectTimeout: 0,
            signal: controller.signal,
            webSocketFactory(_, protocols) {
                const socket = Object.assign(new EventTarget(), {
                    readyState: WebSocket.CONNECTING,
                    protocol: protocols[1],
                    send() {},
                    close() {
                        this.readyState = WebSocket.CLOSED;
                    },
                });
                sockets.push(socket);
                return socket;
            },
        });
    globalThis.setTimeout = (callback, delay, ...args) => {
        if (delay !== 5000) return original(callback, delay, ...args);
        timers.push(callback);
    };
    const pending = Promise.allSettled([join(), join(), join(), join()]);
    try {
        await tick();
        check(sockets.length === 1, "initial dial was not shared");
        if (mode === "plain") {
            sockets[0].readyState = WebSocket.OPEN;
            sockets[0].dispatchEvent(new Event("open"));
            await tick();
            check(sockets.length === 4, "plain WebSocket waiters dialed serially");
        } else {
            for (const timeout of timers.splice(0)) timeout();
            await tick();
            check(sockets.length === 2, "expected a single replacement dial");
            for (const timeout of timers.splice(0)) timeout();
            await tick();
            check(sockets.length === 2, "waiters replaced a slow dial twice");
        }
    } finally {
        globalThis.setTimeout = original;
        controller.abort();
        await pending;
        await transportPool.close();
    }
}
