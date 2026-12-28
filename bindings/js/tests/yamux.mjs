import { exercisePool, exerciseDial, exerciseInterruptedJoin } from "./pool.mjs";
import { check, rejectsWithMessage } from "./helpers.mjs";
import { exerciseRPCStreams } from "./rpc-streams.mjs";

export async function exerciseYamux(api, peer, variant) {
    await exercisePool(api, "xconn://" + new URL(peer.ws).host, variant, { serverCertificateHashes: [] });
    await exerciseDial(api, peer.ws, false);
    await exerciseDial(api, peer.ws, true);
    await exerciseInterruptedJoin(api, peer.ws);
    const serializers =
        variant === "json" ? [api.JSONSerializer] : [api.JSONSerializer, api.MsgPackSerializer, api.CBORSerializer];
    for (const Serializer of serializers) {
        const serializer = new Serializer();
        let socket;
        const session = await api.connect(peer.ws, "realm", {
            serializer,
            webSocketFactory(address, protocols) {
                check(protocols[0] === "io.xconn.1" && protocols[1].startsWith("wamp.2."), "wrong protocol order");
                return (socket = new WebSocket(address, protocols));
            },
        });
        try {
            check(socket.protocol === "io.xconn.1" && session.transport === "yamux", "expected yamux");
            const large = "x".repeat(600000);
            await Promise.all([
                exerciseRPCStreams(session),
                exerciseRPCStreams(session),
                session
                    .call("echo")
                    .arg(large)
                    .send()
                    .then((reply) => check(reply.args[0] === large, "large echo failed")),
            ]);
        } finally {
            await session.close();
            serializer.free();
        }
    }

    const fallback = await api.connect("xconn://" + new URL(peer.ws).host, "realm", { serverCertificateHashes: [] });
    try {
        check(fallback.transport === "yamux", "expected multiplexed WebSocket fallback");
        await exerciseRPCStreams(fallback);
        // Keep the handles alive past the 64-stream limit to check that close,
        // rather than garbage collection, releases each logical stream.
        const completed = [];
        for (let i = 0; i < 70; i++) {
            const stream = await (await fallback.call("rpc.stream").send()).argStream(1);
            await stream.writeEof();
            check((await stream.read()) === undefined, "expected stream EOF");
            await stream.close();
            completed.push(stream);
        }
    } finally {
        await fallback.close();
    }
    const transportPool = new api.TransportPool();
    const join = () => api.connect(peer.ws, "realm", { transportPool });
    const limited = await join();
    const offers = [];
    try {
        // The WAMP session occupies one of the 64 slots.
        for (let i = 0; i < 63; i++) offers.push(await limited.offerStream());
        await rejectsWithMessage(() => limited.offerStream(), "maximum number of streams reached");
        await rejectsWithMessage(join, "maximum number of streams reached");
        // A redial would succeed. The next join must still see the same full connection.
        await rejectsWithMessage(join, "maximum number of streams reached");
        const reply = await limited.call("echo").arg("alive").send();
        check(reply.args[0] === "alive", "stream limit disconnected the session");
        await offers.pop().stream.close();
        offers.push(await limited.offerStream());
    } finally {
        await Promise.all(offers.map(({ stream }) => stream.close()));
        await limited.close();
        await transportPool.close();
    }

    let socket;
    const interrupted = await api.connect(peer.ws, "realm", {
        webSocketFactory: (url, protocols) => (socket = new WebSocket(url, protocols)),
    });
    const disconnected = new Promise((resolve) => interrupted.onDisconnect(resolve));
    const stream = await (await interrupted.call("rpc.stream").send()).argStream(1);
    const pending = rejectsWithMessage(() => stream.read(), "Yamux connection closed");
    socket.close();
    await Promise.all([pending, disconnected]);
    await stream.close();
    return { codecs: serializers.length, fallback: true, rpcStreams: true };
}
