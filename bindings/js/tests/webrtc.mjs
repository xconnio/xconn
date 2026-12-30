import { check, rejects } from "./helpers.mjs";
import { exerciseRPCStreams } from "./rpc-streams.mjs";

function same(a, b) {
    return a.length === b.length && a.every((value, index) => value === b[index]);
}

/** A native channel whose queued data never drains by itself. */
class Channel extends EventTarget {
    label = "backpressure";
    protocol = "";
    readyState = "open";
    bufferedAmount = 1000;
    bufferedAmountLowThreshold = 0;
    close() {
        this.readyState = "closed";
        this.dispatchEvent(new Event("close"));
    }
}

/** A native channel that sends every packet back to itself. */
class Loopback extends Channel {
    ordered = true;
    maxRetransmits = null;
    maxPacketLifeTime = null;
    bufferedAmount = 0;
    send(data) {
        this.dispatchEvent(new MessageEvent("message", { data: typeof data === "string" ? data : data.buffer }));
    }
}

async function exerciseConstructorLimit(api) {
    const limited = new api.DataChannel(new Loopback(), 5);
    await limited.writeMessage(new Uint8Array(5));
    check((await limited.readMessage()).length === 5, "a message at the constructor's limit was refused");
    await limited.writeMessage(new Uint8Array(6));
    await rejects(
        () => limited.readMessage(),
        (error) => String(error).includes("limit"),
        "message above the constructor's limit",
    );

    const channel = new api.DataChannel(new Loopback());
    await channel.writeMessage(new Uint8Array(6));
    check((await channel.readMessage()).length === 6, "a channel without a limit refused a message");
    await channel.close({ timeout: 1000 });
}

async function exerciseFailedWrite(api) {
    const native = new Loopback();
    const channel = new api.DataChannel(native);
    const failures = [channel.send("test"), channel.close({ timeout: 1000 }), channel.close()].map((operation) =>
        rejects(
            () => operation,
            (error) => error instanceof api.ProtocolError && error.message === "Data channel closed",
            "write on a lost channel",
        ),
    );
    native.close(); // Before the queued write runs.
    const [sent, ...closed] = await Promise.all(failures);
    check(
        closed.every((error) => error === sent),
        "close did not return the failure of the write",
    );
}

async function exerciseCloseTimeout(api) {
    for (const timeout of [0, 50]) {
        const native = new Channel();
        const channel = new api.DataChannel(native);
        const reading = rejects(
            () => channel.receive(),
            (error) => error instanceof api.ProtocolError,
            "read on a closed channel",
        );
        const started = performance.now();
        for (let i = 0; i < 2; i++) {
            await rejects(
                () => channel.close({ timeout }),
                (error) => error.message === "Data channel closed before its queued data was sent",
                "close with queued data",
            );
        }
        check(performance.now() - started < 1000, "close ignored its timeout");
        check(native.readyState === "closed" && !channel.isConnected(), "a close timeout left the channel open");
        await reading;
    }

    // Data that drains in time is not an error.
    const native = new Channel();
    const draining = new api.DataChannel(native).close({ timeout: 5000 });
    setTimeout(() => {
        native.bufferedAmount = 0;
        native.dispatchEvent(new Event("bufferedamountlow"));
    }, 20);
    await draining;

    const channel = new api.DataChannel(new Channel());
    for (const timeout of [-1, NaN, Infinity]) {
        await rejects(
            async () => channel.close({ timeout }),
            (error) => error instanceof RangeError,
            "invalid close timeout",
        );
    }
    check(channel.isConnected(), "an invalid timeout closed the channel");
    // Without a timeout, close waits two seconds and does not report what is left.
    const started = performance.now();
    await channel.close();
    check(performance.now() - started > 1900, "the default close did not wait");
}

async function exerciseReceiveLimit(connection) {
    const limit = 100_000; // Several packets.
    const channel = await connection.openChannel("limited", { receiveLimit: limit });
    check(!("receiveLimit" in channel), "a channel exposes its receive limit");
    const sibling = await connection.openChannel("sibling");
    const message = new Uint8Array(limit + 1).fill(7);
    await channel.writeMessage(message.subarray(0, limit));
    check((await channel.readMessage()).length === limit, "a message at the receive limit was refused");
    await channel.writeMessage(message);
    await rejects(
        () => channel.readMessage(),
        (error) => String(error).includes("limit"),
        "message above the receive limit",
    );
    check(!channel.isConnected(), "an oversized message left the channel open");
    await channel.close({ timeout: 1000 });
    await sibling.writeMessage(message);
    check((await sibling.readMessage()).length === limit + 1, "a receive limit changed a sibling channel");

    // The peer opens this one and sends "server first".
    const trigger = await connection.openChannel("trigger-remote");
    const accepted = await connection.acceptChannel({ receiveLimit: 5 });
    await rejects(
        () => accepted.readMessage(),
        (error) => String(error).includes("limit"),
        "message above the limit of an accepted channel",
    );
    for (const receiveLimit of [0, -1, 1.5, 16 * 1024 * 1024 + 1]) {
        for (const open of [
            () => connection.openChannel("invalid", { receiveLimit }),
            () => connection.acceptChannel({ receiveLimit }),
        ]) {
            await rejects(open, (error) => error instanceof RangeError, "invalid receive limit");
        }
    }
    await trigger.close({ timeout: 1000 });
    await sibling.close({ timeout: 1000 });
}

async function exerciseRemoteAddress(connection) {
    const address = await connection.selectedRemoteAddress();
    check(typeof address === "string" && address.length > 0, `no remote address: ${address}`);
    const peer = connection["peer"];
    const stats = (...reports) => {
        peer.getStats = async () => new Map(reports.map((report) => [report.id, report]));
    };
    try {
        const transport = { id: "t", type: "transport", selectedCandidatePairId: "p" };
        const pair = { id: "p", type: "candidate-pair", remoteCandidateId: "r" };
        for (const [reports, expected] of [
            [[transport, pair, { id: "r", address: "192.0.2.1" }], "192.0.2.1"],
            [
                [
                    { ...pair, selected: true },
                    { id: "r", address: "192.0.2.1" },
                ],
                "192.0.2.1",
            ],
            [[transport, pair, { id: "r", address: null }], undefined],
            [[transport, pair, { id: "r" }], undefined],
            [[pair, { id: "r", address: "192.0.2.1" }], undefined],
            [[], undefined],
        ]) {
            stats(...reports);
            check((await connection.selectedRemoteAddress()) === expected, "a missing address was guessed");
        }
    } finally {
        delete peer.getStats;
    }
}

async function exerciseConcurrentBackpressure(api) {
    const native = new Channel();
    const channel = new api.DataChannel(native);
    try {
        const drained = channel.waitBufferedBelow(0);
        const writable = channel.waitBufferedBelow(100);
        await Promise.resolve();
        check(native.bufferedAmountLowThreshold === 0, "concurrent buffer waits overwrote the lower threshold");
        native.bufferedAmount = 0;
        native.dispatchEvent(new Event("bufferedamountlow"));
        await Promise.all([drained, writable]);
    } finally {
        await channel.close();
    }
}

function iceUfrag(description) {
    return /^a=ice-ufrag:(.+)$/m.exec(description?.sdp ?? "")?.[1];
}

// Force an ICE restart without changing networks.
async function exerciseICERestart(api, server) {
    const signaling = await api.connect(server.ws, "realm");
    const observer = await api.connect(server.ws, "realm");
    const published = [];
    const monitor = await observer.subscribe("to-provider", (event) => published.push(event.args)).send();
    let session;
    let replacement;
    try {
        session = await api.WebRTCConnection.connect(signaling, "realm", {
            offerProcedure: "offer",
            remoteCandidatesTopic: "to-client",
            localCandidatesTopic: "to-provider",
            connectTimeout: 10000,
        });
        const connection = session.connection;
        const peer = connection["peer"];
        check(typeof connection["restartToken"] === "string", "provider did not authorize ICE restarts");
        const packets = await connection.openChannel("packets");
        const before = { local: iceUfrag(peer.localDescription), remote: iceUfrag(peer.remoteDescription) };
        const publishedBefore = published.length;

        check(await connection["restart"](), "ICE restart was not answered");
        check(await connection["waitConnected"](10000), "ICE restart did not reconnect");
        check(iceUfrag(peer.localDescription) !== before.local, "ICE restart kept the local credentials");
        check(iceUfrag(peer.remoteDescription) !== before.remote, "ICE restart kept the remote credentials");
        check(peer.signalingState === "stable", "ICE restart left negotiation open");
        check(
            (await session.call("echo").arg("after restart").send()).args[0] === "after restart",
            "session failed after ICE restart",
        );
        await packets.send("same channel");
        check((await packets.receive()) === "same channel", "data channel failed after ICE restart");
        const fresh = published.slice(publishedBefore);
        check(fresh.length > 0, "ICE restart did not trickle new candidates");
        check(
            fresh.every(([id]) => id === published[0][0]),
            "ICE restart candidates were published under another request ID",
        );

        const token = connection["restartToken"];
        const ufrag = iceUfrag(peer.localDescription);
        connection["restartToken"] = "wrong";
        check(!(await connection["restart"]()), "ICE restart with a wrong token was accepted");
        check(peer.signalingState === "stable", "refused ICE restart was not rolled back");
        check(iceUfrag(peer.localDescription) === ufrag, "refused ICE restart changed the credentials");
        check(
            (await session.call("echo").arg("after refusal").send()).args[0] === "after refusal",
            "refused ICE restart broke the session",
        );

        // A network change closes the signaling session too: the restart goes through its replacement.
        connection["restartToken"] = token;
        replacement = await api.connect(server.ws, "realm");
        const handedOver = published.length;
        await connection.replaceSignaling(replacement);
        await signaling.close();
        await connection["recovery"];
        check(peer.connectionState === "connected", "ICE restart through replaced signaling did not reconnect");
        check(iceUfrag(peer.localDescription) !== ufrag, "replaced signaling did not restart ICE");
        for (let i = 0; i < 40 && published.length === handedOver; i++) {
            await new Promise((resolve) => setTimeout(resolve, 50));
        }
        check(published.length > handedOver, "replaced signaling did not trickle candidates");
        check(
            (await session.call("echo").arg("after handover").send()).args[0] === "after handover",
            "session failed after the signaling handover",
        );
        await packets.send("after handover");
        check((await packets.receive()) === "after handover", "data channel failed after the signaling handover");
        return { restart: true, refused: true, handover: true };
    } finally {
        await session?.connection.close();
        await replacement?.close();
        await monitor.unsubscribe();
        await observer.close();
        await signaling.close();
    }
}

export async function exerciseWebRTC(api, server, variant) {
    await Promise.all([
        exerciseConcurrentBackpressure(api),
        exerciseConstructorLimit(api),
        exerciseFailedWrite(api),
        exerciseCloseTimeout(api),
    ]);
    const iceRestart = await exerciseICERestart(api, server);
    const signaling = await api.connect(server.ws, "realm");
    const observer = await api.connect(server.ws, "realm");
    const options = {
        offerProcedure: "offer",
        remoteCandidatesTopic: "to-client",
        localCandidatesTopic: "to-provider",
        connectTimeout: 10000,
        openTimeout: 5000,
    };
    const localCandidates = [];
    const monitor = await observer
        .subscribe("to-provider", (event) => {
            localCandidates.push(event.args);
        })
        .send();
    let peer;
    const sessions = [];
    const channels = [];
    try {
        const aborted = new AbortController();
        aborted.abort();
        let rejected = false;
        try {
            await api.WebRTCConnection.connect(signaling, "realm", { ...options, signal: aborted.signal });
        } catch {
            rejected = true;
        }
        check(rejected, "pre-aborted WebRTC setup succeeded");
        let failed = false;
        try {
            await api.WebRTCConnection.connect(signaling, "realm", { ...options, offerProcedure: "missing.offer" });
        } catch {
            failed = true;
        }
        check(failed && signaling.isConnected(), "failed WebRTC setup damaged borrowed signaling");
        peer = await api.WebRTCConnection.connect(signaling, "realm", {
            ...options,
            serializer: new api.JSONSerializer(),
        });
        sessions.push(peer);
        check(
            (await peer.call("echo").arg("browser RTC").send()).args[0] === "browser RTC",
            "initial RTC WAMP call failed",
        );
        const serializers =
            variant === "json"
                ? [new api.JSONSerializer()]
                : [new api.JSONSerializer(), new api.CBORSerializer(), new api.MsgPackSerializer()];
        for (const serializer of serializers) {
            const session = await peer.connection.openSession("realm", { serializer });
            sessions.push(session);
            await exerciseRPCStreams(session);
            const large = "rtc".repeat(50000);
            check((await session.call("echo").arg(large).send()).args[0] === large, "chunked WAMP RPC failed");
        }
        await exerciseRPCStreams(peer);
        const largeResult = await peer.call("large_result").send();
        check(largeResult.args[0] === "rtc".repeat(700000), "multi-megabyte WebRTC response changed");
        check(
            (await peer.call("echo").arg("after large response").send()).args[0] === "after large response",
            "large WebRTC response disconnected the session",
        );
        check(localCandidates.length > 0, "browser did not trickle ICE candidates through WAMP");
        for (const args of localCandidates) {
            check(
                args.length === 2 && typeof args[0] === "string" && typeof args[1] === "string",
                "ICE events must contain separate request ID and candidate JSON arguments",
            );
            check(typeof JSON.parse(args[1]).candidate === "string", "ICE event contains invalid candidate JSON");
        }
        const second = sessions[1];
        const registration = await second
            .register("browser.rtc.echo", (inv) => new api.Result(inv.args, inv.kwargs))
            .send();
        check((await peer.call("browser.rtc.echo").arg("callee").send()).args[0] === "callee", "RTC callee failed");
        await registration.unregister();
        const progressive = await second
            .register("browser.rtc.progress", async (inv) => {
                await inv.sendProgress(["partial"]);
                return new api.Result(["final"]);
            })
            .send();
        const call = await peer.call("browser.rtc.progress").stream();
        const results = [];
        for await (const result of call.results()) results.push(result);
        check(results.length === 2 && results[0].progress && !results[1].progress, "RTC progressive results failed");
        await progressive.unregister();
        await exerciseReceiveLimit(peer.connection);
        await exerciseRemoteAddress(peer.connection);
        const packets = await peer.connection.openChannel("packets");
        channels.push(packets);
        let invalidThreshold = false;
        try {
            await packets.waitBufferedBelow(-1);
        } catch (error) {
            invalidThreshold = error instanceof RangeError;
        }
        check(invalidThreshold, "negative buffer threshold was accepted");
        await packets.send("text packet");
        await packets.waitBufferedBelow(0);
        check(packets.bufferedAmount === 0, "RTC writes did not drain");
        check((await packets.receive()) === "text packet", "RTC text packet lost its type");
        await packets.send(new Uint8Array([0, 255]));
        check(same(await packets.receive(), new Uint8Array([0, 255])), "RTC binary packet mismatch");
        const data = await peer.connection.openChannel("files");
        channels.push(data);
        const first = Uint8Array.from({ length: 400000 }, (_, i) => i % 256);
        const last = Uint8Array.from({ length: 200000 }, (_, i) => (i + 1) % 256);
        await Promise.all([data.writeMessage(first), data.writeMessage(last)]);
        check(same(await data.readMessage(), first), "RTC concurrent chunks interleaved");
        check(same(await data.readMessage(), last), "RTC second chunked message mismatch");
        await data.writeMessage(new Uint8Array());
        check((await data.readMessage()).length === 0, "empty RTC message lost");
        const cancel = new AbortController();
        const pending = data.readMessage(cancel.signal);
        cancel.abort();
        try {
            await pending;
            throw new Error("cancelled RTC receive succeeded");
        } catch (error) {
            check(cancel.signal.reason === error, "wrong RTC cancellation error");
        }
        await data.writeMessage(new Uint8Array([9]));
        check((await data.readMessage())[0] === 9, "cancelled RTC read consumed later data");
        const trigger = await peer.connection.openChannel("trigger-remote");
        channels.push(trigger);
        const incoming = await peer.connection.acceptChannel();
        channels.push(incoming);
        check(
            new TextDecoder().decode(await incoming.readMessage()) === "server first",
            "server-initiated channel lost its first message",
        );
        await peer.close();
        check(
            (await second.call("echo").arg("sibling").send()).args[0] === "sibling",
            "closing RTC session closed siblings",
        );
        await data.writeMessage(new Uint8Array([42]));
        check((await data.readMessage())[0] === 42, "WAMP close closed raw channel");
        await peer.connection.close();
        check(!second.isConnected(), "connection close left WAMP session connected");
        check((await peer.connection.selectedRemoteAddress()) === undefined, "a closed connection has an address");
        check(
            (await signaling.call("echo").arg("signaling alive").send()).args[0] === "signaling alive",
            "RTC close closed signaling session",
        );
        return {
            codecs: serializers.length,
            trickleICE: true,
            rawPackets: true,
            chunking: true,
            remoteChannels: true,
            cancellation: true,
            cleanup: true,
            iceRestart,
        };
    } finally {
        await Promise.allSettled(channels.map((channel) => channel.close()));
        await Promise.allSettled(sessions.map((session) => session.close()));
        await peer?.connection.close();
        await monitor.unsubscribe();
        await observer.close();
        await signaling.close();
    }
}
